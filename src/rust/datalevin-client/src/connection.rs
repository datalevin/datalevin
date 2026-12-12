//! One TCP connection: socket setup, serialized request exchange with
//! prepared-handle expansion, mirroring `client.transport` +
//! `client.connection` locking. Blocking only (plan section 3).

use crate::error::{Error, ErrorKind, Result};
use crate::frame::{self, Capabilities, WireOpts};
use crate::message::{Request, Response};
use datalevin_codec::nippy::Value as N;
use std::collections::VecDeque;
use std::net::TcpStream;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Per-connection prepared-handle registry (bounded LRU, 128 entries —
/// mirrors the JVM's LinkedHashMap cache bound). Handles are few, so a
/// linear ordered set is enough and eviction cannot renumber live ids
/// (the registry refuses nothing; it evicts least-recently-used first,
/// and a missing handle re-registers on next use).
pub struct PreparedHandles {
    order: VecDeque<i64>,
}

const PREPARED_CACHE_MAX: usize = 128;

impl PreparedHandles {
    pub fn new() -> Self {
        Self {
            order: VecDeque::new(),
        }
    }

    pub fn contains(&self, id: i64) -> bool {
        self.order.contains(&id)
    }

    pub fn remember(&mut self, id: i64) {
        // Refresh recency: drop any previous position, then append.
        self.order.retain(|&x| x != id);
        self.order.push_back(id);
        while self.order.len() > PREPARED_CACHE_MAX {
            self.order.pop_front();
        }
    }

    pub fn evict(&mut self, id: i64) {
        self.order.retain(|&x| x != id);
    }
}

impl Default for PreparedHandles {
    fn default() -> Self {
        Self::new()
    }
}

/// One live connection. All I/O is serialized by its mutex, mirroring
/// the JVM's per-connection reentrant lock.
pub struct Connection {
    stream: Mutex<TcpStream>,
    pub wire_opts: WireOpts,
    pub prepared: Mutex<PreparedHandles>,
    pub capabilities: Capabilities,
    pub client_id: Option<N>,
    closed: std::sync::atomic::AtomicBool,
}

impl Connection {
    /// Connect, authenticate on a temporary connection (when
    /// credentials are given), then register this connection with the
    /// resulting pool client-id — mirroring the JVM pool flow
    /// (`client.transport/authenticate` + `set-client-id`).
    pub fn connect(
        addr: &str,
        username: Option<&str>,
        password: Option<&str>,
        opts: WireOpts,
        timeout: Duration,
    ) -> Result<Self> {
        let client_id = match (username, password) {
            (Some(user), Some(pass)) => Some(Self::authenticate(addr, user, pass, timeout)?),
            _ => None,
        };
        Self::open(addr, opts, client_id, timeout)
    }

    /// Open one pooled connection and register it with the pool's
    /// client-id (no per-connection authentication; the pool
    /// authenticated once and the server session is shared).
    pub fn open(
        addr: &str,
        opts: WireOpts,
        client_id: Option<N>,
        timeout: Duration,
    ) -> Result<Self> {
        let stream = connect_with_timeout(addr, timeout)?;
        let mut conn = Self {
            stream: Mutex::new(stream),
            wire_opts: opts,
            prepared: Mutex::new(PreparedHandles::new()),
            capabilities: Capabilities::default(),
            client_id: client_id.clone(),
            closed: std::sync::atomic::AtomicBool::new(false),
        };
        conn.register_with_server()?;
        conn.client_id = client_id;
        Ok(conn)
    }

    /// Authenticate on a temporary connection; returns the server
    /// client-id for the pool session. Retries only on
    /// password-hashing-capacity busy replies, inside the deadline.
    pub fn authenticate(
        addr: &str,
        username: &str,
        password: &str,
        timeout: Duration,
    ) -> Result<N> {
        let deadline = Instant::now() + timeout;
        let mut delay_ms: u64 = 25;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::new(
                    ErrorKind::Timeout {
                        phase: "authentication",
                    },
                    "Authentication timed out",
                ));
            }
            let mut stream = connect_with_timeout(addr, timeout)?;
            let opts = WireOpts::default();
            let req = Request::new("authentication")
                .with("username", N::Text(username.to_string()))
                .with("password", N::Text(password.to_string()));
            let result = frame::write_frame(&mut stream, &req.to_nippy(), &opts).and_then(|()| {
                match frame::read_frame(&mut stream, &opts)? {
                    Some(frame) => Response::from_nippy(&frame.value),
                    None => Err(Error::new(
                        ErrorKind::Transport("connection closed by peer".into()),
                        "Socket channel is closed.",
                    )),
                }
            });
            match result? {
                Response::AuthenticationOk { client_id } => return Ok(client_id),
                Response::Error(ref e) if e.kind == ErrorKind::ServerBusy => {
                    std::thread::sleep(Duration::from_millis(delay_ms));
                    delay_ms = (delay_ms * 2).min(200);
                    continue;
                }
                Response::Error(e) => {
                    return Err(Error::new(
                        ErrorKind::Protocol(e.message.clone()),
                        format!("Authentication failure: {}", e.message),
                    ));
                }
                _ => {
                    return Err(Error::new(
                        ErrorKind::Protocol("unexpected auth response".into()),
                        "Authentication failure: unexpected response",
                    ));
                }
            }
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn close(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Ok(stream) = self.stream.lock() {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }

    /// `:set-client-id` registration: sends local wire capabilities,
    /// receives the peer's, and negotiates compression/limits —
    /// mirroring `client.clj set-client-id`. Must run before any
    /// authenticated command on this connection.
    fn register_with_server(&mut self) -> Result<()> {
        use crate::message::kw;
        let caps = frame::local_capabilities(&self.wire_opts);
        let req = Request::new("set-client-id")
            .with("client-id", self.client_id.clone().unwrap_or(N::Null))
            .with("wire-capabilities", caps);
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| Error::transport("connection mutex poisoned"))?;
        frame::write_frame(&mut *stream, &req.to_nippy(), &self.wire_opts)?;
        let frame = match frame::read_frame(&mut *stream, &self.wire_opts)? {
            Some(frame) => frame,
            None => {
                return Err(Error::new(
                    ErrorKind::Transport("connection closed by peer".into()),
                    "Socket channel is closed.",
                ));
            }
        };
        let ty = crate::message::field(&frame.value, "type").cloned();
        if ty != Some(kw("set-client-id-ok")) {
            let response = Response::from_nippy(&frame.value)?;
            return Err(match response {
                Response::Error(e) => e,
                _ => Error::new(
                    ErrorKind::Protocol("unexpected registration response".into()),
                    "Unexpected response to :set-client-id",
                ),
            });
        }
        if let Some(caps) = crate::message::field(&frame.value, "wire-capabilities") {
            let peer = Capabilities::parse(caps);
            let (negotiated, caps) = frame::negotiate(&peer, self.wire_opts);
            self.wire_opts = negotiated;
            self.capabilities = caps;
        }
        drop(stream);
        Ok(())
    }

    /// Send one request and read its response, with prepared-handle
    /// expansion and one re-register retry on `:prepared/missing`.
    pub fn exchange(&self, req: &Request) -> Result<Response> {
        if self.is_closed() {
            return Err(Error::new(ErrorKind::Closed, "Socket channel is closed."));
        }
        let prepared_id = req.prepared_id;
        let enabled = prepared_id.is_some() && self.prepared_enabled(req);
        let mut register = enabled
            && !self
                .prepared
                .lock()
                .map_err(|_| Error::transport("prepared registry poisoned"))?
                .contains(prepared_id.unwrap());
        loop {
            let wire_msg = if enabled {
                let id = prepared_id.unwrap();
                if register {
                    // Full form + :prepare-id; the binding :value field
                    // is local-only and stripped.
                    let mut entries = match req.to_nippy() {
                        N::Map(entries) => entries
                            .into_iter()
                            .filter(|(k, _)| {
                                !matches!(k, N::Keyword(name)
                                    if name.as_ref() == "value")
                            })
                            .collect::<Vec<_>>(),
                        other => vec![(crate::message::kw("type"), other)],
                    };
                    entries.push((N::Keyword("prepare-id".into()), N::Long(id)));
                    N::Map(entries)
                } else {
                    self.execute_prepared_msg(req, id)
                }
            } else {
                req.to_nippy()
            };
            let response = self.send_recv(&wire_msg)?;
            let missing = matches!(
                &response,
                Response::Error(e) if e.kind == ErrorKind::PreparedMissing
            );
            if enabled && !register && missing {
                self.prepared
                    .lock()
                    .map_err(|_| Error::transport("prepared registry poisoned"))?
                    .evict(prepared_id.unwrap());
                register = true;
                continue;
            }
            if enabled
                && register
                && matches!(response, Response::Complete(_) | Response::CopyOut(_))
            {
                self.prepared
                    .lock()
                    .map_err(|_| Error::transport("prepared registry poisoned"))?
                    .remember(prepared_id.unwrap());
            }
            return Ok(response);
        }
    }

    /// Execute-prepared shape, mirroring `client.transport`: handle,
    /// value (the request's `:value` field, else `args[2]`), and the
    /// writing flag; client-op/HA fields ride along for write kinds.
    fn execute_prepared_msg(&self, req: &Request, id: i64) -> N {
        use crate::message::kw;
        let value = req
            .fields
            .iter()
            .find(|(k, _)| k.as_ref() == "value")
            .map(|(_, v)| v.clone());
        let value = value.unwrap_or_else(|| match req.field("args") {
            Some(N::Vector(items)) => items.get(2).cloned().unwrap_or(N::Null),
            _ => N::Null,
        });
        let mut entries = vec![
            (kw("type"), kw("execute-prepared")),
            (kw("handle"), N::Long(id)),
            (kw("value"), value),
            (kw("writing?"), N::Bool(req.writing)),
        ];
        for (k, v) in &req.fields {
            if matches!(
                k.as_ref(),
                "client-op-id" | "client-op-hash" | "client-op-response-kind" | "ha-read-min-tx"
            ) {
                entries.push((N::Keyword(k.clone()), v.clone()));
            }
        }
        N::Map(entries)
    }

    fn prepared_enabled(&self, req: &Request) -> bool {
        // Mirrors `exchange-request!`: prepared-write stands alone;
        // everything else needs prepared-read plus its feature flag.
        match req.ty.as_ref() {
            "tx-data-prepared" => self.capabilities.prepared_write,
            "update-kv" => self.capabilities.prepared_read && self.capabilities.prepared_update,
            "q" => self.capabilities.prepared_read && self.capabilities.prepared_query,
            _ => self.capabilities.prepared_read,
        }
    }

    fn send_recv(&self, msg: &N) -> Result<Response> {
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| Error::transport("connection mutex poisoned"))?;
        frame::write_frame(&mut *stream, msg, &self.wire_opts)?;
        match frame::read_frame(&mut *stream, &self.wire_opts)? {
            Some(frame) => Response::from_nippy(&frame.value),
            None => Err(Error::new(
                ErrorKind::Transport("connection closed by peer".into()),
                "Socket channel is closed.",
            )),
        }
    }

    /// Raw stream access for the copy transfer path (R1b).
    pub fn with_stream<R>(&self, f: impl FnOnce(&mut TcpStream) -> R) -> R {
        let mut stream = self.stream.lock().expect("connection mutex");
        f(&mut stream)
    }
}

fn connect_with_timeout(addr: &str, timeout: Duration) -> Result<TcpStream> {
    use std::net::ToSocketAddrs;
    let mut last_err = None;
    for target in addr.to_socket_addrs().map_err(Error::from)? {
        // Blocking connect (OS timeout); per-operation SO timeouts are
        // set below. The JVM client's selector-based connect timeout
        // is an R1a refinement if connect-time enforcement matters.
        match TcpStream::connect(target) {
            Ok(stream) => {
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_nodelay(true);
                let _ = stream.set_read_timeout(Some(timeout));
                let _ = stream.set_write_timeout(Some(timeout));
                return Ok(stream);
            }
            Err(e) => last_err = Some(e),
        }
    }
    Err(Error::new(
        ErrorKind::Transport(
            last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "no address".into()),
        ),
        format!("Unable to connect to server: {addr}"),
    ))
}

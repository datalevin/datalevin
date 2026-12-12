//! One TCP connection: socket setup, serialized request exchange with
//! prepared-handle expansion, mirroring `client.transport` +
//! `client.connection` locking. Blocking only (plan section 3).

use crate::error::{Error, ErrorKind, Result};
use crate::frame::{self, WireOpts};
use crate::message::{Request, Response};
use datalevin_codec::nippy::Value as N;
use std::collections::VecDeque;
use std::net::TcpStream;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Per-connection prepared-handle registry (bounded LRU, 128 entries —
/// mirrors the JVM's LinkedHashMap cache bound).
pub struct PreparedHandles {
    present: std::collections::HashSet<i64>,
    order: VecDeque<i64>,
}

const PREPARED_CACHE_MAX: usize = 128;

impl PreparedHandles {
    pub fn new() -> Self {
        Self {
            present: std::collections::HashSet::new(),
            order: VecDeque::new(),
        }
    }

    pub fn contains(&self, id: i64) -> bool {
        self.present.contains(&id)
    }

    pub fn remember(&mut self, id: i64) {
        if self.present.insert(id) {
            self.order.push_back(id);
            while self.present.len() > PREPARED_CACHE_MAX {
                match self.order.pop_front() {
                    Some(oldest) => {
                        self.present.remove(&oldest);
                    }
                    None => break,
                }
            }
        }
    }

    pub fn evict(&mut self, id: i64) {
        self.present.remove(&id);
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
    pub capabilities: crate::frame::Capabilities,
    pub client_id: Option<N>,
    closed: std::sync::atomic::AtomicBool,
}

impl Connection {
    pub fn connect(
        addr: &str,
        username: Option<&str>,
        password: Option<&str>,
        opts: WireOpts,
        timeout: Duration,
    ) -> Result<Self> {
        let deadline = Instant::now() + timeout;
        let stream = connect_with_timeout(addr, timeout)?;
        let mut conn = Self {
            stream: Mutex::new(stream),
            wire_opts: opts,
            prepared: Mutex::new(PreparedHandles::new()),
            capabilities: crate::frame::Capabilities::default(),
            client_id: None,
            closed: std::sync::atomic::AtomicBool::new(false),
        };
        if let (Some(user), Some(pass)) = (username, password) {
            conn.authenticate(user, pass, deadline)?;
        }
        Ok(conn)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn close(&self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Ok(stream) = self.stream.lock() {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }

    fn authenticate(
        &mut self,
        username: &str,
        password: &str,
        deadline: Instant,
    ) -> Result<()> {
        // Retries only on password-hashing-capacity busy replies.
        let mut delay_ms: u64 = 25;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::new(
                    ErrorKind::Timeout { phase: "authentication" },
                    "Authentication timed out",
                ));
            }
            let req = Request::new("authentication")
                .with("username", N::Text(username.to_string()))
                .with("password", N::Text(password.to_string()));
            match self.exchange(&req)? {
                Response::AuthenticationOk { client_id } => {
                    self.client_id = Some(client_id);
                    return Ok(());
                }
                Response::Error(ref e) if e.kind == ErrorKind::ServerBusy => {
                    std::thread::sleep(Duration::from_millis(delay_ms));
                    delay_ms = (delay_ms * 2).min(200);
                    continue;
                }
                Response::Error(e) => {
                    return Err(Error::new(
                        ErrorKind::Protocol(e.message.clone()),
                        format!("Authentication failure: {}", e.message),
                    ))
                }
                _ => {
                    return Err(Error::new(
                        ErrorKind::Protocol("unexpected auth response".into()),
                        "Authentication failure: unexpected response",
                    ))
                }
            }
        }
    }

    /// Send one request and read its response, with prepared-handle
    /// expansion and one re-register retry on `:prepared/missing`.
    pub fn exchange(&self, req: &Request) -> Result<Response> {
        if self.is_closed() {
            return Err(Error::new(ErrorKind::Closed, "Socket channel is closed."));
        }
        let prepared_id = req.prepared_id;
        let enabled = prepared_id.is_some()
            && self.prepared_enabled(req);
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
                    let mut r = req.to_nippy();
                    if let N::Map(entries) = &mut r {
                        entries.push((crate::message::kw("prepare-id"), N::Long(id)));
                    }
                    r
                } else {
                    // Execute-prepared shape: handle + value (args[2]).
                    let value = req
                        .fields
                        .iter()
                        .find(|(k, _)| k.as_ref() == "value")
                        .map(|(_, v)| v.clone())
                        .unwrap_or(N::Null);
                    let mut entries = vec![
                        (crate::message::kw("type"), crate::message::kw("execute-prepared")),
                        (crate::message::kw("handle"), N::Long(id)),
                        (crate::message::kw("value"), value),
                    ];
                    if req.writing {
                        entries.push((crate::message::kw("writing?"), N::Bool(true)));
                    }
                    for (k, v) in &req.fields {
                        if matches!(k.as_ref(), "client-op-id" | "client-op-hash" | "client-op-response-kind" | "ha-read-min-tx") {
                            entries.push((N::Keyword(k.clone()), v.clone()));
                        }
                    }
                    N::Map(entries)
                }
            } else {
                req.to_nippy()
            };
            let response = self.send_recv(&wire_msg)?;
            let missing = matches!(&response, Response::Error(e) if e.kind == ErrorKind::PreparedMissing);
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

    fn prepared_enabled(&self, req: &Request) -> bool {
        match req.ty.as_ref() {
            "q" => self.capabilities.prepared_query,
            "update-kv" => self.capabilities.prepared_update,
            "tx-data-prepared" => self.capabilities.prepared_write,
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

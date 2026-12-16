//! One TCP connection: socket setup, serialized request exchange with
//! prepared-handle expansion, mirroring `client.transport` +
//! `client.connection` locking. Blocking only (plan section 3).

use crate::error::{Error, ErrorKind, Result};
use crate::frame::{self, Capabilities, WireOpts};
use crate::message::{Request, Response};
use datalevin_codec::nippy::Value as N;
use std::collections::VecDeque;
use std::io::ErrorKind::WouldBlock;
use std::net::TcpStream;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Per-connection prepared-handle registry (bounded LRU, 128 entries —
/// mirrors the JVM's LinkedHashMap cache bound). Handles are few, so a
/// linear ordered set is enough and eviction cannot renumber live ids
/// (the registry refuses nothing; it evicts least-recently-used first,
/// and a missing handle re-registers on next use).
///
/// Each id maps to a fingerprint of the (operation, database, query)
/// it was registered for. The server's execute-prepared replaces only
/// `args[2]` in the REGISTERED entry, so an id reused for a different
/// database/query would silently answer from the wrong binding; a
/// fingerprint mismatch forces full re-registration instead.
pub struct PreparedHandles {
    fingerprints: std::collections::HashMap<i64, u64>,
    order: VecDeque<i64>,
}

const PREPARED_CACHE_MAX: usize = 128;

impl PreparedHandles {
    pub fn new() -> Self {
        Self {
            fingerprints: std::collections::HashMap::new(),
            order: VecDeque::new(),
        }
    }

    pub fn fingerprint(&self, id: i64) -> Option<u64> {
        self.fingerprints.get(&id).copied()
    }

    pub fn remember(&mut self, id: i64, fingerprint: u64) {
        self.fingerprints.insert(id, fingerprint);
        // Refresh recency: drop any previous position, then append.
        self.order.retain(|&x| x != id);
        self.order.push_back(id);
        while self.fingerprints.len() > PREPARED_CACHE_MAX {
            match self.order.pop_front() {
                Some(oldest) => {
                    self.fingerprints.remove(&oldest);
                }
                None => break,
            }
        }
    }

    pub fn evict(&mut self, id: i64) {
        self.fingerprints.remove(&id);
        self.order.retain(|&x| x != id);
    }
}

impl Default for PreparedHandles {
    fn default() -> Self {
        Self::new()
    }
}

/// Bound for best-effort `:disconnect` notification on close.
pub(crate) const DISCONNECT_NOTIFY_GRACE: Duration = Duration::from_secs(2);

/// Disconnect a session on a temporary registered connection
/// (best-effort; used when an owned connection failed mid-open).
fn disconnect_session(addr: &str, opts: WireOpts, client_id: Option<N>) {
    let deadline = Instant::now() + DISCONNECT_NOTIFY_GRACE;
    if let Ok(conn) = Connection::open(addr, opts, client_id, deadline) {
        let _ = conn.notify_disconnect(deadline);
        conn.close();
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Standalone-owned sessions disconnect on drop as well as on
        // explicit close; pooled connections just shut down (the
        // pool owns their session lifecycle).
        self.close();
    }
}

/// Deadline-aware mutual exclusion for prepared exchanges on one
/// connection. A plain `Mutex::lock` would let a short-deadline
/// caller block unboundedly behind another exchange (and then run
/// after its deadline); acquisition here waits on a condvar with
/// the caller's remaining budget and fails with a timeout instead.
struct PreparedExchange {
    in_use: Mutex<bool>,
    condvar: std::sync::Condvar,
}

struct PreparedExchangeGuard<'a> {
    exchange: &'a PreparedExchange,
}

impl PreparedExchange {
    fn new() -> Self {
        Self {
            in_use: Mutex::new(false),
            condvar: std::sync::Condvar::new(),
        }
    }

    fn acquire(&self, deadline: Instant) -> Result<PreparedExchangeGuard<'_>> {
        let mut in_use = self
            .in_use
            .lock()
            .map_err(|_| Error::transport("prepared exchange lock poisoned"))?;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::new(
                    ErrorKind::Timeout {
                        phase: "prepared-exchange",
                    },
                    "Timeout waiting for prepared exchange",
                ));
            }
            if !*in_use {
                *in_use = true;
                return Ok(PreparedExchangeGuard { exchange: self });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::new(
                    ErrorKind::Timeout {
                        phase: "prepared-exchange",
                    },
                    "Timeout waiting for prepared exchange",
                ));
            }
            let (guard, _) = self
                .condvar
                .wait_timeout(in_use, remaining)
                .map_err(|_| Error::transport("prepared exchange lock poisoned"))?;
            in_use = guard;
        }
    }
}

impl Drop for PreparedExchangeGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut in_use) = self.exchange.in_use.lock() {
            *in_use = false;
        }
        self.exchange.condvar.notify_all();
    }
}

/// One live connection. All I/O is serialized by its mutex, mirroring
/// the JVM's per-connection reentrant lock.
pub struct Connection {
    stream: Mutex<TcpStream>,
    pub wire_opts: WireOpts,
    pub prepared: Mutex<PreparedHandles>,
    /// Serializes complete prepared exchanges (handle lookup,
    /// registration decision, socket I/O, cache update) per
    /// connection. Without it, two concurrent callers reusing one
    /// handle id on different databases can interleave between the
    /// fingerprint decision and the socket exchange, so an
    /// execute-prepared lands on the other caller's registration.
    prepared_exchange: PreparedExchange,
    pub capabilities: Capabilities,
    pub client_id: Option<N>,
    closed: std::sync::atomic::AtomicBool,
    /// Pool session generation this connection registered with.
    /// Connections from superseded generations are discarded, never
    /// pooled (session renewal replaces the whole session).
    generation: std::sync::atomic::AtomicU64,
    /// True only for connections from `connect()` (which authenticated
    /// independently): this connection owns its server session, so
    /// `close()` must send `:disconnect` before shutting down.
    /// Pooled connections register under the pool's shared session
    /// and never own it — their lifecycle is the pool's.
    owned_session: bool,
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
        // One shared deadline bounds authentication and registration.
        let deadline = Instant::now() + timeout;
        // The JVM always authenticates, even with nil credentials
        // (the server then rejects fast with "Failed to authenticate"
        // instead of leaving an unauthenticated connection that only
        // ever draws :reconnect replies).
        let client_id = Some(Self::authenticate(addr, username, password, deadline)?);
        match Self::open(addr, opts, client_id.clone(), deadline) {
            Ok(mut conn) => {
                conn.owned_session = true;
                Ok(conn)
            }
            Err(e) => {
                // Registration failed after authentication created a
                // session: disconnect it rather than leaking it.
                disconnect_session(addr, opts, client_id);
                Err(e)
            }
        }
    }

    /// Open one pooled connection and register it with the pool's
    /// client-id (no per-connection authentication; the pool
    /// authenticated once and the server session is shared).
    pub fn open(
        addr: &str,
        opts: WireOpts,
        client_id: Option<N>,
        deadline: Instant,
    ) -> Result<Self> {
        let stream = connect_with_timeout(addr, remaining(deadline)?)?;
        let mut conn = Self {
            stream: Mutex::new(stream),
            wire_opts: opts,
            prepared: Mutex::new(PreparedHandles::new()),
            prepared_exchange: PreparedExchange::new(),
            capabilities: Capabilities::default(),
            client_id: client_id.clone(),
            closed: std::sync::atomic::AtomicBool::new(false),
            generation: std::sync::atomic::AtomicU64::new(0),
            owned_session: false,
        };
        conn.register_with_server(deadline)?;
        conn.client_id = client_id;
        Ok(conn)
    }

    /// Authenticate on a temporary connection; returns the server
    /// client-id for the pool session. Retries only on
    /// password-hashing-capacity busy replies, inside the deadline.
    pub fn authenticate(
        addr: &str,
        username: Option<&str>,
        password: Option<&str>,
        deadline: Instant,
    ) -> Result<N> {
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
            let stream = connect_with_timeout(
                addr,
                remaining(deadline).map_err(|_| {
                    Error::new(
                        ErrorKind::Timeout {
                            phase: "authentication",
                        },
                        "Authentication timed out",
                    )
                })?,
            )?;
            let opts = WireOpts::default();
            let text_or_null = |s: Option<&str>| match s {
                Some(s) => N::Text(s.to_string()),
                None => N::Null,
            };
            let req = Request::new("authentication")
                .with("username", text_or_null(username))
                .with("password", text_or_null(password));
            let result = frame::write_frame(
                &mut DeadlineWriter::new(&stream, deadline, "authentication"),
                &req.to_nippy(),
                &opts,
            )
            .and_then(|()| {
                match frame::read_frame(
                    &mut DeadlineReader::new(&stream, deadline, "authentication"),
                    &opts,
                )? {
                    Some(frame) => Response::from_nippy(&frame.value),
                    None => Err(Error::new(
                        ErrorKind::Transport("connection closed by peer".into()),
                        "Socket channel is closed.",
                    )),
                }
            });
            match result? {
                Response::AuthenticationOk { client_id } => return Ok(client_id),
                Response::Error(ref e)
                    if e.kind == ErrorKind::ServerBusy
                        && e.data.iter().any(|(k, v)| {
                            k.as_ref() == "reason"
                                && *v
                                    == datalevin_codec::value::Value::Keyword(
                                        datalevin_codec::value::Keyword::from(
                                            "password-hashing-capacity",
                                        ),
                                    )
                        }) =>
                {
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

    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn set_generation(&self, generation: u64) {
        self.generation
            .store(generation, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Probe an exclusively checked-out idle socket before sending a command.
    /// Any readable bytes or EOF make the socket unsuitable for reuse.
    pub(crate) fn idle_socket_ready(&self) -> bool {
        let Ok(stream) = self.stream.lock() else {
            return false;
        };
        if stream.set_nonblocking(true).is_err() {
            return false;
        }
        let result = stream.peek(&mut [0u8; 1]);
        let ready = matches!(result, Err(e) if e.kind() == WouldBlock);
        stream.set_nonblocking(false).is_ok() && ready
    }

    pub fn close(&self) {
        if self.closed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        // Independently owned sessions (from `connect()`) must send
        // `:disconnect` before the socket closes, or the server
        // session leaks until its idle timeout. Pooled connections
        // never do this — the pool owns (and disconnects) the
        // shared session.
        if self.owned_session {
            let _ = self.notify_disconnect(Instant::now() + DISCONNECT_NOTIFY_GRACE);
        }
        if let Ok(stream) = self.stream.lock() {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }

    /// `:set-client-id` registration: sends local wire capabilities,
    /// receives the peer's, and negotiates compression/limits —
    /// mirroring `client.clj set-client-id`. Must run before any
    /// authenticated command on this connection.
    fn register_with_server(&mut self, deadline: Instant) -> Result<()> {
        use crate::message::kw;
        let caps = frame::local_capabilities(&self.wire_opts);
        let req = Request::new("set-client-id")
            .with("client-id", self.client_id.clone().unwrap_or(N::Null))
            .with("wire-capabilities", caps);
        // Registration itself is NEVER compressed: compression is
        // only enabled after the peer's capabilities arrive and
        // negotiate() applies them to self.wire_opts. With a zero
        // threshold the configured opts would compress even this
        // first frame, and the server (still on default wire opts)
        // rightly rejects it. The reply is likewise sent by the
        // server before negotiation takes effect, so read it plain.
        let plain = WireOpts {
            compression: false,
            ..self.wire_opts
        };
        let stream = self
            .stream
            .lock()
            .map_err(|_| Error::transport("connection mutex poisoned"))?;
        frame::write_frame(
            &mut DeadlineWriter::new(&stream, deadline, "registration"),
            &req.to_nippy(),
            &plain,
        )?;
        let frame = match frame::read_frame(
            &mut DeadlineReader::new(&stream, deadline, "registration"),
            &plain,
        )? {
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
        // Missing :wire-capabilities means the peer advertised
        // nothing: negotiate against empty capabilities (compression
        // and prepared/storage features default OFF) rather than
        // retaining the locally requested settings.
        let peer = match crate::message::field(&frame.value, "wire-capabilities") {
            Some(caps) => Capabilities::parse(caps),
            None => Capabilities::default(),
        };
        let (negotiated, caps) = frame::negotiate(&peer, self.wire_opts);
        self.wire_opts = negotiated;
        self.capabilities = caps;
        drop(stream);
        Ok(())
    }

    /// Send one request and read its response, with prepared-handle
    /// expansion and one re-register retry on `:prepared/missing`.
    pub fn exchange(&self, req: &Request, deadline: Instant) -> Result<Response> {
        if self.is_closed() {
            return Err(Error::new(ErrorKind::Closed, "Socket channel is closed."));
        }
        let prepared_id = req.prepared_id;
        // Serialize the WHOLE prepared exchange on this connection:
        // fingerprint lookup/decision, eviction, socket I/O, and
        // cache updates must be atomic w.r.t. other prepared
        // callers sharing this connection. The guard lives until
        // this call returns (including :prepared/missing retries).
        let _prepared_guard = match prepared_id {
            Some(_) => Some(self.prepared_exchange.acquire(deadline)?),
            None => None,
        };
        // Normalize the prepared binding ONCE: registration sends
        // the full form (binding = args[2]) while execute-prepared
        // historically preferred a separate :value field — if both
        // are present and differ, first and repeat executions would
        // silently run different operations. Fold :value into
        // args[2] (dropping the field) or reject the conflict.
        let normalized_req;
        let req = match normalize_prepared_binding(req)? {
            Some(normalized) => {
                normalized_req = normalized;
                &normalized_req
            }
            None => req,
        };
        let enabled = prepared_id.is_some() && self.prepared_enabled(req);
        // Fingerprint (clone + Nippy-freeze of the fixed args) is
        // only needed for prepared execution; ordinary requests —
        // including large transactions — must not pay a second
        // serialization of their payload.
        let fingerprint = if enabled {
            prepared_fingerprint(req)
        } else {
            0
        };
        let mut register = enabled
            && self
                .prepared
                .lock()
                .map_err(|_| Error::transport("prepared registry poisoned"))?
                .fingerprint(prepared_id.unwrap())
                != Some(fingerprint);
        if register {
            // Invalidate the previous cached registration BEFORE
            // attempting replacement. The server registers the new
            // binding before executing the query, so a failed
            // attempt (e.g. invalid inputs) leaves the server cache
            // replaced while a stale local fingerprint would make
            // the next execute-prepared silently run against the
            // wrong database/query. Evicting first forces the next
            // attempt to re-register the full form.
            self.prepared
                .lock()
                .map_err(|_| Error::transport("prepared registry poisoned"))?
                .evict(prepared_id.unwrap());
        }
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
            let response = self.send_recv(req, &wire_msg, deadline)?;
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
                    .remember(prepared_id.unwrap(), fingerprint);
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
        prepared_command_enabled(req.ty.as_ref(), &self.capabilities)
    }

    fn send_recv(&self, req: &Request, msg: &N, deadline: Instant) -> Result<Response> {
        let stream = self
            .stream
            .lock()
            .map_err(|_| Error::transport("connection mutex poisoned"))?;
        // Bounds are the *remaining* request budget, refreshed
        // before every operation — never the full configured
        // timeout restarted per socket call.
        frame::write_frame(
            &mut DeadlineWriter::new(&stream, deadline, "request"),
            msg,
            &self.wire_opts,
        )?;
        // Copy-out assembly may poison the connection (mark closed
        // without taking the stream lock again); the pool drops
        // closed connections instead of reusing a desynced stream.
        let closed = &self.closed;
        let mut poison = move || {
            closed.store(true, std::sync::atomic::Ordering::SeqCst);
        };
        // Per-syscall enforcement lives in DeadlineReader (the
        // guarded stream is the reader); before_read additionally
        // fails fast between frames once the deadline has passed.
        let mut before_read = || {
            remaining(deadline)?;
            Ok(())
        };
        let mut reader = DeadlineReader::new(&stream, deadline, "request");
        if let Some(batches) = &req.copy_in {
            let first =
                match next_value(&mut reader, &self.wire_opts, &mut before_read, &mut poison)? {
                    Some(first) => first,
                    None => {
                        return Err(Error::new(
                            ErrorKind::Transport("connection closed by peer".into()),
                            "Socket channel is closed.",
                        ));
                    }
                };
            if type_name(&first).as_deref() != Some("copy-in-response") {
                // Refused, or to be sent again after a reopen or
                // reconnect: the server took none of the payload.
                return Response::from_nippy(&first);
            }
            // A failed write leaves a partial frame; the pool discards
            // the connection on the transport error.
            let mut writer = DeadlineWriter::new(&stream, deadline, "copy-in");
            for batch in batches.iter() {
                frame::write_frame(&mut writer, batch, &self.wire_opts)
                    .inspect_err(|_| poison())?;
            }
            frame::write_frame(
                &mut writer,
                &Request::new("copy-done").to_nippy(),
                &self.wire_opts,
            )
            .inspect_err(|_| poison())?;
        }
        read_response(
            &mut reader,
            &self.wire_opts,
            is_tx_op(req.ty.as_ref()),
            &mut poison,
            &mut before_read,
        )
    }

    /// Best-effort fire-and-forget `:disconnect` notification (the
    /// JVM client's `notify-disconnect!`): the server removes this
    /// connection's whole session on receipt. No reply is read.
    pub fn notify_disconnect(&self, deadline: Instant) -> Result<()> {
        let stream = self
            .stream
            .lock()
            .map_err(|_| Error::transport("connection mutex poisoned"))?;
        let req = Request::new("disconnect");
        frame::write_frame(
            &mut DeadlineWriter::new(&stream, deadline, "disconnect"),
            &req.to_nippy(),
            &self.wire_opts,
        )
    }

    /// Raw stream access for the copy transfer path (R1b).
    pub fn with_stream<R>(&self, f: impl FnOnce(&mut TcpStream) -> R) -> R {
        let mut stream = self.stream.lock().expect("connection mutex");
        f(&mut stream)
    }
}

/// Time left until `deadline`; zero is a timeout.
fn remaining(deadline: Instant) -> Result<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(Error::new(
            ErrorKind::Timeout { phase: "request" },
            "Request deadline exceeded",
        ));
    }
    Ok(left)
}

/// Set both socket timeouts to the remaining budget and fail if the
/// deadline has already passed. Called before every socket
/// operation so one shared deadline bounds the whole request.
fn refresh_timeouts(stream: &TcpStream, deadline: Instant, phase: &'static str) -> Result<()> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(Error::new(
            ErrorKind::Timeout { phase },
            "Request deadline exceeded",
        ));
    }
    let _ = stream.set_read_timeout(Some(left));
    let _ = stream.set_write_timeout(Some(left));
    Ok(())
}

/// Reader that re-derives the socket timeout from the remaining
/// deadline before EVERY underlying read syscall. A frame arrives
/// as several reads (header byte, rest of header, payload chunks
/// via `read_exact`); refreshing only per frame would let each
/// fragment wait a full budget, so a progressively delivered frame
/// could overrun the deadline by multiples. Here the total wait
/// across fragments is bounded by the deadline itself.
struct DeadlineReader<'a> {
    stream: &'a TcpStream,
    deadline: Instant,
    phase: &'static str,
}

impl<'a> DeadlineReader<'a> {
    fn new(stream: &'a TcpStream, deadline: Instant, phase: &'static str) -> Self {
        Self {
            stream,
            deadline,
            phase,
        }
    }
}

impl std::io::Read for DeadlineReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        refresh_timeouts(self.stream, self.deadline, self.phase).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "request deadline exceeded")
        })?;
        self.stream.read(buf)
    }
}

/// Writer counterpart of [`DeadlineReader`]: the remaining budget
/// is re-applied before every underlying write syscall (a large
/// frame written in partial chunks cannot overrun either).
struct DeadlineWriter<'a> {
    stream: &'a TcpStream,
    deadline: Instant,
    phase: &'static str,
}

impl<'a> DeadlineWriter<'a> {
    fn new(stream: &'a TcpStream, deadline: Instant, phase: &'static str) -> Self {
        Self {
            stream,
            deadline,
            phase,
        }
    }
}

impl std::io::Write for DeadlineWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        refresh_timeouts(self.stream, self.deadline, self.phase).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "request deadline exceeded")
        })?;
        self.stream.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        refresh_timeouts(self.stream, self.deadline, self.phase).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "request deadline exceeded")
        })?;
        self.stream.flush()
    }
}

/// Whether prepared execution may be used for this command.
/// Mirrors the JVM: the server only REGISTERS specific commands
/// (`server.prepared/reader!` for `:get-value`/`:pull`/`:q`,
/// `update-function!` for `:update-kv`, write templates for
/// `:tx-data-prepared`). For any other command the server ignores
/// `:prepare-id` and executes the full form — so the client must
/// never cache a response as a registration nor send
/// execute-prepared for it (doing so would run whatever previous
/// binding the handle id has server-side).
fn prepared_command_enabled(ty: &str, caps: &Capabilities) -> bool {
    match ty {
        "tx-data-prepared" => caps.prepared_write,
        "update-kv" => caps.prepared_read && caps.prepared_update,
        "q" => caps.prepared_read && caps.prepared_query,
        "get-value" | "pull" => caps.prepared_read,
        _ => false,
    }
}

/// Normalize a prepared request's dynamic binding to a single
/// source of truth. Registration executes the full form (binding =
/// `args[2]`); execute-prepared substitutes the `:value`. If a
/// request carries both and they differ, the two executions would
/// run different operations. Fold `:value` into `args[2]` (it is
/// authoritative, mirroring the JVM) and drop the field, so
/// registration and execution cannot diverge. Returns `None`
/// when no normalization is needed (binding already solely in
/// `args[2]`, or no vector args to normalize into).
fn normalize_prepared_binding(req: &Request) -> Result<Option<Request>> {
    let Some(value) = req.field("value").cloned() else {
        return Ok(None);
    };
    let items = match req.field("args") {
        Some(N::Vector(items)) | Some(N::List(items)) => items.clone(),
        _ => return Ok(None),
    };
    // :value is authoritative (mirroring the JVM, where the prepared
    // request's bound value replaces args[2]): fold it into args[2]
    // unconditionally so registration and execution cannot diverge,
    // whatever placeholder or stale value sat in args[2].
    let mut normalized = req.clone();
    let mut new_items = items;
    while new_items.len() < 3 {
        new_items.push(N::Null);
    }
    new_items[2] = value;
    for (k, v) in &mut normalized.fields {
        if k.as_ref() == "args" {
            *v = N::Vector(new_items.clone());
        }
    }
    normalized.fields.retain(|(k, _)| k.as_ref() != "value");
    Ok(Some(normalized))
}

/// Fingerprint of the binding a prepared handle registers: operation
/// type plus the first two request args (database name and
/// query/pattern/DBI — everything execute-prepared would otherwise
/// silently inherit from the registered entry).
fn prepared_fingerprint(req: &Request) -> u64 {
    use std::hash::{Hash, Hasher};
    // The server's execute-prepared replaces exactly args[2] (the
    // dynamically bound value) in the registered entry; every other
    // argument is fixed for the life of the handle — database,
    // query/pattern/DBI, and trailing fixed args such as pull opts
    // or KV key type, value type, and `ignore-key?`. Fingerprint
    // all of them: omitting a trailing fixed arg lets a stale
    // registration silently answer with the old binding's shape.
    let mut parts = vec![N::Keyword(req.ty.clone())];
    match req.field("args") {
        Some(N::Vector(items)) => {
            parts.extend(
                items
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| *i != 2)
                    .map(|(_, v)| v.clone()),
            );
        }
        Some(other) => parts.push(other.clone()),
        None => {}
    }
    let frozen = datalevin_codec::nippy::fast_freeze(&N::Vector(parts)).unwrap_or_default();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    frozen.hash(&mut hasher);
    hasher.finish()
}

/// Transaction ops whose copy-out result needs tx reconstruction
/// (`client.response/decode-tx-response`): leading datoms are the
/// `:tx-data`, the remaining flattened entries the `:tempids` map.
fn is_tx_op(ty: &str) -> bool {
    matches!(
        ty,
        "tx-data" | "tx-data+db-info" | "tx-data-ack" | "tx-data-prepared"
    )
}

fn next_value<R: std::io::Read>(
    reader: &mut R,
    opts: &WireOpts,
    before_read: &mut dyn FnMut() -> Result<()>,
    poison: &mut dyn FnMut(),
) -> Result<Option<N>> {
    before_read()?;
    let (result, aligned) = frame::read_frame_aligned(reader, opts);
    if !aligned {
        // Unread/misaligned bytes remain on the wire: this
        // connection must be discarded, never pooled.
        poison();
    }
    Ok(result?.map(|f| f.value))
}

fn type_name(value: &N) -> Option<String> {
    match crate::message::field(value, "type") {
        Some(N::Keyword(k)) => Some(k.to_string()),
        _ => None,
    }
}

fn keyword_field(value: &N, key: &str) -> Option<String> {
    match crate::message::field(value, key) {
        Some(N::Keyword(k)) => Some(k.to_string()),
        _ => None,
    }
}

/// Items of one copy batch frame (vector/list/seq of items).
fn batch_items(value: &N) -> Option<Vec<N>> {
    match value {
        N::Vector(items) | N::List(items) | N::Seq(items) => Some(items.clone()),
        _ => None,
    }
}

/// One map/tempid entry as a key/value pair (map-entry or 2-seq).
fn pair_of(item: &N) -> Option<(N, N)> {
    match item {
        N::MapEntry(pair) => Some((pair.0.clone(), pair.1.clone())),
        N::Vector(items) | N::List(items) | N::Seq(items) if items.len() == 2 => {
            Some((items[0].clone(), items[1].clone()))
        }
        _ => None,
    }
}

/// Response-meta entries of a copy header/done map (everything but
/// `:type`, and optionally `:copy-result-type`).
fn meta_entries(value: &N, skip_result_type: bool) -> Vec<(N, N)> {
    match value {
        N::Map(entries) => entries
            .iter()
            .filter(|(k, _)| match k {
                N::Keyword(name) => {
                    name.as_ref() != "type"
                        && !(skip_result_type && name.as_ref() == "copy-result-type")
                }
                _ => true,
            })
            .cloned()
            .collect(),
        _ => Vec::new(),
    }
}

fn meta_lookup<'a>(meta: &'a [(N, N)], key: &str) -> Option<&'a N> {
    meta.iter().rev().find_map(|(k, v)| match k {
        N::Keyword(name) if name.as_ref() == key => Some(v),
        _ => None,
    })
}

/// Assemble a complete copy-out payload (mirrors
/// `client.copy/receive-result!`): items become a vector, set, or
/// map per `:copy-result-type`; transaction results additionally
/// split into `:tx-data`/`:tempids` plus `:db-info` /
/// `:new-attributes` meta (`client.response/decode-tx-response`).
fn assemble_result(
    items: Vec<N>,
    result_type: Option<&str>,
    meta: &[(N, N)],
    tx: bool,
) -> std::result::Result<N, String> {
    use crate::message::kw;
    if tx {
        let split = items
            .iter()
            .position(|i| !matches!(i, N::Datom { .. }))
            .unwrap_or(items.len());
        let (datoms, entries) = items.split_at(split);
        let mut pairs = Vec::with_capacity(entries.len());
        for entry in entries {
            pairs.push(
                pair_of(entry)
                    .ok_or_else(|| "malformed tempid entry in transaction copy-out".to_string())?,
            );
        }
        let mut result = vec![
            (kw("tx-data"), N::Vector(datoms.to_vec())),
            (kw("tempids"), N::Map(pairs)),
        ];
        for key in ["db-info", "new-attributes"] {
            if let Some(v) = meta_lookup(meta, key) {
                result.push((kw(key), v.clone()));
            }
        }
        return Ok(N::Map(result));
    }
    match result_type {
        Some("map") => {
            let mut pairs = Vec::with_capacity(items.len());
            for item in &items {
                pairs.push(
                    pair_of(item).ok_or_else(|| "malformed map entry in copy-out".to_string())?,
                );
            }
            Ok(N::Map(pairs))
        }
        Some("set") => Ok(N::Set(items)),
        _ => Ok(N::Vector(items)),
    }
}

/// Drain a binary-chunks copy-out (file copy) to `:copy-done` so the
/// connection stays aligned, then refuse it by name. Rust issues no
/// file-copy requests in R1a; this only bounds the damage if a peer
/// streams one anyway.
fn drain_copy_out<R: std::io::Read>(
    reader: &mut R,
    opts: &WireOpts,
    poison: &mut dyn FnMut(),
    before_read: &mut dyn FnMut() -> Result<()>,
) -> Result<Response> {
    loop {
        let value = match next_value(reader, opts, before_read, poison) {
            Ok(Some(v)) => v,
            Ok(None) => {
                poison();
                return Err(Error::new(
                    ErrorKind::Transport("connection closed during copy-out".into()),
                    "Socket channel is closed.",
                ));
            }
            Err(e) => {
                poison();
                return Err(e);
            }
        };
        match type_name(&value).as_deref() {
            Some("copy-done") => {
                return Err(Error::unsupported_feature(
                    "binary-chunks copy-out (file copy)",
                ));
            }
            Some("error-response") => return Response::from_nippy(&value),
            Some(other) => {
                poison();
                return Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected {other} during copy-out")),
                    "Unexpected message during copy-out",
                ));
            }
            None => {
                if batch_items(&value).is_none() {
                    poison();
                    return Err(Error::new(
                        ErrorKind::Protocol("non-batch frame during copy-out".into()),
                        "Unexpected frame during copy-out",
                    ));
                }
            }
        }
    }
}

/// Assemble a streamed `:copy-out-response` through `:copy-done`.
/// Any failure after the header leaves unread frames on the wire, so
/// the connection is poisoned (closed) rather than pooled.
fn assemble_copy_out<R: std::io::Read>(
    reader: &mut R,
    opts: &WireOpts,
    header: N,
    tx: bool,
    poison: &mut dyn FnMut(),
    before_read: &mut dyn FnMut() -> Result<()>,
) -> Result<Response> {
    if keyword_field(&header, "copy-format").is_some() {
        return drain_copy_out(reader, opts, poison, before_read);
    }
    let result_type = keyword_field(&header, "copy-result-type");
    let mut meta = meta_entries(&header, true);
    let mut items: Vec<N> = Vec::new();
    loop {
        let value = match next_value(reader, opts, before_read, poison) {
            Ok(Some(v)) => v,
            Ok(None) => {
                poison();
                return Err(Error::new(
                    ErrorKind::Transport("connection closed during copy-out".into()),
                    "Socket channel is closed.",
                ));
            }
            Err(e) => {
                poison();
                return Err(e);
            }
        };
        match type_name(&value).as_deref() {
            Some("copy-done") => {
                meta.extend(meta_entries(&value, false));
                break;
            }
            Some("error-response") => return Response::from_nippy(&value),
            Some(other) => {
                poison();
                return Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected {other} during copy-out")),
                    "Unexpected message during copy-out",
                ));
            }
            None => match batch_items(&value) {
                Some(mut batch) => items.append(&mut batch),
                None => {
                    poison();
                    return Err(Error::new(
                        ErrorKind::Protocol("non-batch frame during copy-out".into()),
                        "Unexpected frame during copy-out",
                    ));
                }
            },
        }
    }
    match assemble_result(items, result_type.as_deref(), &meta, tx) {
        Ok(result) => Ok(Response::Complete(result)),
        Err(reason) => {
            poison();
            Err(Error::new(ErrorKind::Protocol(reason.clone()), reason))
        }
    }
}

/// Read one complete response: a single frame normally, or a
/// `:copy-out-response` stream assembled through `:copy-done`.
/// `poison` marks the owning connection discarded when a stream is
/// left incomplete (unread frames would corrupt the next request).
fn read_response<R: std::io::Read>(
    reader: &mut R,
    opts: &WireOpts,
    tx: bool,
    poison: &mut dyn FnMut(),
    before_read: &mut dyn FnMut() -> Result<()>,
) -> Result<Response> {
    let first = match next_value(reader, opts, before_read, poison)? {
        Some(v) => v,
        None => {
            return Err(Error::new(
                ErrorKind::Transport("connection closed by peer".into()),
                "Socket channel is closed.",
            ));
        }
    };
    match type_name(&first).as_deref() {
        Some("copy-out-response") => {
            assemble_copy_out(reader, opts, first, tx, poison, before_read)
        }
        Some("copy-in-response") => {
            // We never send copy-in requests; the server is waiting
            // for batches we will not send. Discard the connection.
            poison();
            Err(Error::new(
                ErrorKind::Protocol("unexpected :copy-in-response".into()),
                "Server requested copy-in, which this client does                  not send",
            ))
        }
        _ => Response::from_nippy(&first),
    }
}

fn connect_with_timeout(addr: &str, timeout: Duration) -> Result<TcpStream> {
    use std::net::ToSocketAddrs;
    let mut last_err = None;
    for target in addr.to_socket_addrs().map_err(Error::from)? {
        // Bounded connect: the caller's remaining budget, not the
        // operating-system default. (DNS resolution itself is the
        // resolver's blocking call and cannot be bounded here.)
        match TcpStream::connect_timeout(&target, timeout) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::kw;
    use std::io::Cursor;

    fn frames(values: &[N]) -> Vec<u8> {
        let mut buf = Vec::new();
        for v in values {
            frame::write_frame(&mut buf, v, &WireOpts::default()).unwrap();
        }
        buf
    }

    fn read_all(values: &[N], tx: bool) -> (Result<Response>, bool, bool) {
        let mut cursor = Cursor::new(frames(values));
        let mut poisoned = false;
        let result = {
            let mut poison = || poisoned = true;
            let mut before_read = || Ok(());
            read_response(
                &mut cursor,
                &WireOpts::default(),
                tx,
                &mut poison,
                &mut before_read,
            )
        };
        let exhausted = next_value(
            &mut cursor,
            &WireOpts::default(),
            &mut || Ok(()),
            &mut || {},
        )
        .unwrap()
        .is_none();
        (result, poisoned, exhausted)
    }

    fn header(extra: Vec<(N, N)>) -> N {
        let mut entries = vec![(kw("type"), kw("copy-out-response"))];
        entries.extend(extra);
        N::Map(entries)
    }

    fn done() -> N {
        N::Map(vec![(kw("type"), kw("copy-done"))])
    }

    #[test]
    fn copy_out_vector_batches_assemble_through_done() {
        let (result, poisoned, exhausted) = read_all(
            &[
                header(vec![]),
                N::Vector(vec![N::Long(1), N::Long(2)]),
                N::Vector(vec![N::Long(3)]),
                done(),
            ],
            false,
        );
        assert!(!poisoned);
        assert!(exhausted, "stream must be fully consumed");
        assert_eq!(
            result.unwrap(),
            Response::Complete(N::Vector(vec![N::Long(1), N::Long(2), N::Long(3),]))
        );
    }

    #[test]
    fn copy_out_set_and_map_result_types() {
        let (result, _, _) = read_all(
            &[
                header(vec![(kw("copy-result-type"), kw("set"))]),
                N::List(vec![N::Long(1)]),
                done(),
            ],
            false,
        );
        assert_eq!(
            result.unwrap(),
            Response::Complete(N::Set(vec![N::Long(1)]))
        );

        let (result, _, _) = read_all(
            &[
                header(vec![(kw("copy-result-type"), kw("map"))]),
                N::Vector(vec![N::MapEntry(Box::new((kw("a"), N::Long(1))))]),
                done(),
            ],
            false,
        );
        assert_eq!(
            result.unwrap(),
            Response::Complete(N::Map(vec![(kw("a"), N::Long(1))]))
        );
    }

    #[test]
    fn copy_out_tx_response_reconstructs_datoms_and_tempids() {
        let datom = N::Datom {
            entity: 1,
            attribute: Box::new(kw("user/name")),
            value: Box::new(N::Text("alice".into())),
            tx: Box::new(N::Long(2)),
        };
        let (result, poisoned, exhausted) = read_all(
            &[
                header(vec![
                    (kw("db-info"), N::Map(vec![(kw("max-tx"), N::Long(2))])),
                    (kw("copy-meta"), kw("ignored")),
                ]),
                N::Vector(vec![
                    datom.clone(),
                    N::MapEntry(Box::new((N::Long(-1), N::Long(1)))),
                ]),
                N::Map(vec![(kw("type"), kw("copy-done"))]),
            ],
            true,
        );
        assert!(!poisoned && exhausted);
        assert_eq!(
            result.unwrap(),
            Response::Complete(N::Map(vec![
                (kw("tx-data"), N::Vector(vec![datom])),
                (kw("tempids"), N::Map(vec![(N::Long(-1), N::Long(1))])),
                (kw("db-info"), N::Map(vec![(kw("max-tx"), N::Long(2))])),
            ]))
        );
    }

    #[test]
    fn copy_out_error_midstream_returns_error_and_stays_aligned() {
        let err = N::Map(vec![
            (kw("type"), kw("error-response")),
            (kw("message"), N::Text("boom".into())),
            (
                kw("err-data"),
                N::Map(vec![(kw("error"), kw("some/error"))]),
            ),
        ]);
        let (result, poisoned, exhausted) =
            read_all(&[header(vec![]), N::Vector(vec![N::Long(1)]), err], false);
        assert!(!poisoned);
        assert!(exhausted);
        match result {
            Ok(Response::Error(e)) => assert_eq!(e.message, "boom"),
            other => panic!("expected error response, got {other:?}"),
        }
    }

    #[test]
    fn copy_out_binary_chunks_drained_then_refused_by_name() {
        let (result, poisoned, exhausted) = read_all(
            &[
                header(vec![(kw("copy-format"), kw("binary-chunks"))]),
                N::Vector(vec![N::Bytes(vec![1, 2, 3])]),
                N::Map(vec![
                    (kw("type"), kw("copy-done")),
                    (kw("checksum"), N::Text("deadbeef".into())),
                ]),
            ],
            false,
        );
        assert!(!poisoned, "drained stream stays aligned");
        assert!(exhausted);
        match result {
            Err(Error {
                kind: ErrorKind::UnsupportedFeature { feature },
                ..
            }) => assert!(feature.contains("binary"), "{feature}"),
            other => panic!("expected refusal, got {other:?}"),
        }
    }

    #[test]
    fn copy_out_eof_midstream_poisons_connection() {
        let (result, poisoned, _) = read_all(&[header(vec![]), N::Vector(vec![N::Long(1)])], false);
        assert!(poisoned, "incomplete stream must discard connection");
        assert!(result.is_err());
    }

    #[test]
    fn unexpected_copy_in_first_frame_poisons_connection() {
        let (result, poisoned, _) =
            read_all(&[N::Map(vec![(kw("type"), kw("copy-in-response"))])], true);
        assert!(poisoned);
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod prepared_binding_tests {
    use super::PreparedHandles;

    #[test]
    fn registry_binds_ids_to_fingerprints() {
        let mut handles = PreparedHandles::new();
        assert_eq!(handles.fingerprint(7), None);
        handles.remember(7, 111);
        assert_eq!(handles.fingerprint(7), Some(111));
        // Re-registering the same id for a different binding
        // replaces the fingerprint (exchange() then re-registers
        // the full form instead of executing the stale handle).
        handles.remember(7, 222);
        assert_eq!(handles.fingerprint(7), Some(222));
        handles.evict(7);
        assert_eq!(handles.fingerprint(7), None);
    }
}

#[cfg(test)]
mod alignment_tests {
    use super::*;
    use crate::frame::{FORMAT_TRANSIT, HEADER_SIZE};
    use std::io::Cursor;

    #[test]
    fn transit_response_does_not_poison_but_oversized_does() {
        // Transit first frame (bounded payload drained), then a good
        // frame: error surfaces, connection stays usable.
        let mut bytes = vec![FORMAT_TRANSIT];
        bytes.extend_from_slice(&((HEADER_SIZE + 4) as u32).to_be_bytes());
        bytes.extend_from_slice(b"junk");
        frame::write_frame(&mut bytes, &N::Long(7), &WireOpts::default()).unwrap();
        let mut cursor = Cursor::new(bytes);
        let mut poisoned = false;
        let result = {
            let mut poison = || poisoned = true;
            read_response(
                &mut cursor,
                &WireOpts::default(),
                false,
                &mut poison,
                &mut || Ok(()),
            )
        };
        assert!(result.is_err());
        assert!(!poisoned, "drained transit payload keeps alignment");
        let next = next_value(
            &mut cursor,
            &WireOpts::default(),
            &mut || Ok(()),
            &mut || {},
        )
        .unwrap();
        assert_eq!(next, Some(N::Long(7)));

        // Oversized frame: payload never consumed -> poison.
        let opts = WireOpts {
            max_message_size: 16,
            ..WireOpts::default()
        };
        let mut bytes = vec![crate::frame::FORMAT_NIPPY];
        bytes.extend_from_slice(&1005u32.to_be_bytes());
        bytes.extend_from_slice(&vec![0u8; 1000]);
        let mut cursor = Cursor::new(bytes);
        let mut poisoned = false;
        let result = {
            let mut poison = || poisoned = true;
            read_response(&mut cursor, &opts, false, &mut poison, &mut || Ok(()))
        };
        assert!(result.is_err());
        assert!(poisoned, "misaligned stream must poison the connection");
    }
}

#[cfg(test)]
mod fingerprint_tests {
    use super::{Request, prepared_fingerprint};
    use datalevin_codec::nippy::Value as N;

    fn get_value_req(key: i64, k_type: &str, ignore: bool) -> Request {
        Request::new("get-value").with(
            "args",
            N::Vector(vec![
                N::Text("kvdb".into()),
                N::Text("data".into()),
                N::Long(key),
                N::Keyword(k_type.into()),
                N::Keyword("data".into()),
                N::Bool(ignore),
            ]),
        )
    }

    #[test]
    fn fingerprint_covers_every_fixed_argument() {
        // Trailing fixed args differ -> different binding.
        assert_ne!(
            prepared_fingerprint(&get_value_req(1, "data", true)),
            prepared_fingerprint(&get_value_req(1, "data", false))
        );
        assert_ne!(
            prepared_fingerprint(&get_value_req(1, "data", true)),
            prepared_fingerprint(&get_value_req(1, "long", true))
        );
        // Only the dynamic key (args[2]) differs -> same binding.
        assert_eq!(
            prepared_fingerprint(&get_value_req(1, "data", true)),
            prepared_fingerprint(&get_value_req(2, "data", true))
        );
        // Query inputs are dynamic; database is fixed.
        let q = |db: &str, inputs: Vec<N>| {
            Request::new("q").with(
                "args",
                N::Vector(vec![
                    N::Text(db.into()),
                    N::Vector(vec![N::Keyword("find".into())]),
                    N::Vector(inputs),
                ]),
            )
        };
        assert_eq!(
            prepared_fingerprint(&q("a", vec![N::Long(1)])),
            prepared_fingerprint(&q("a", vec![N::Long(2), N::Long(3)]))
        );
        assert_ne!(
            prepared_fingerprint(&q("a", vec![])),
            prepared_fingerprint(&q("b", vec![]))
        );
    }
}

#[cfg(test)]
mod prepared_allowlist_tests {
    use super::{Capabilities, prepared_command_enabled};

    #[test]
    fn only_registrable_commands_are_prepared_enabled() {
        let caps = Capabilities {
            prepared_read: true,
            prepared_update: true,
            prepared_write: true,
            prepared_query: true,
            ..Default::default()
        };
        for ty in ["get-value", "pull", "q", "update-kv", "tx-data-prepared"] {
            assert!(prepared_command_enabled(ty, &caps), "{ty}");
        }
        // Datom scans and everything else: never prepared — the
        // server does not register them, so caching a successful
        // response as a registration would retarget the handle.
        for ty in [
            "av-datoms",
            "e-datoms",
            "v-datoms",
            "fetch",
            "tx-data",
            "tx-data+db-info",
            "db-info",
            "explain",
        ] {
            assert!(!prepared_command_enabled(ty, &caps), "{ty}");
        }
        // Capability gates still apply within the allowlist.
        let no_query = Capabilities {
            prepared_query: false,
            ..caps.clone()
        };
        assert!(!prepared_command_enabled("q", &no_query));
        let no_read = Capabilities {
            prepared_read: false,
            ..caps.clone()
        };
        assert!(!prepared_command_enabled("pull", &no_read));
        assert!(!prepared_command_enabled("get-value", &no_read));
        assert!(prepared_command_enabled("tx-data-prepared", &no_read));
    }
}

#[cfg(test)]
mod binding_normalization_tests {
    use super::{Request, normalize_prepared_binding};
    use datalevin_codec::nippy::Value as N;

    fn get_value(args: Vec<N>, value: Option<N>) -> Request {
        let mut req = Request::new("get-value").with("args", N::Vector(args));
        if let Some(v) = value {
            req = req.with("value", v);
        }
        req.prepared(5)
    }

    fn base_args(key: N) -> Vec<N> {
        vec![
            N::Text("kvdb".into()),
            N::Text("data".into()),
            key,
            N::Keyword("data".into()),
            N::Keyword("data".into()),
            N::Bool(true),
        ]
    }

    #[test]
    fn value_field_wins_over_stale_args2() {
        // args[2]=1 would read "one" at registration; :value="bogus"
        // must win at BOTH registration and execution (folded into
        // args[2]), never one-then-something-else.
        let req = get_value(base_args(N::Long(1)), Some(N::Text("bogus".into())));
        let normalized = normalize_prepared_binding(&req)
            .expect("normalize")
            .expect("value folding produces a normalized request");
        match normalized.field("args") {
            Some(N::Vector(items)) => assert_eq!(items[2], N::Text("bogus".into())),
            other => panic!("expected vector args, got {other:?}"),
        }
        assert!(normalized.field("value").is_none(), ":value field dropped");
    }

    #[test]
    fn value_field_folds_into_args2_once() {
        // args[2] is a placeholder; :value carries the real binding.
        let req = get_value(base_args(N::Null), Some(N::Long(1)));
        let normalized = normalize_prepared_binding(&req)
            .expect("normalize")
            .expect("value folding produces a normalized request");
        match normalized.field("args") {
            Some(N::Vector(items)) => assert_eq!(items[2], N::Long(1)),
            other => panic!("expected vector args, got {other:?}"),
        }
        assert!(normalized.field("value").is_none(), ":value field dropped");
        assert_eq!(normalized.prepared_id, Some(5));
    }

    #[test]
    fn args_only_binding_needs_no_normalization() {
        let req = get_value(base_args(N::Long(1)), None);
        assert!(normalize_prepared_binding(&req).expect("ok").is_none());
        let equal = get_value(base_args(N::Long(1)), Some(N::Long(1)));
        let normalized = normalize_prepared_binding(&equal)
            .expect("ok")
            .expect("equal bindings still fold :value away");
        assert!(normalized.field("value").is_none());
    }
}

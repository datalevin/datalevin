//! Connection pool and request exchange with retry semantics mirroring
//! `client.session/request-bound!`: reads replay after transport
//! failure, writes without client-op metadata are indeterminate,
//! server-busy replies back off, `:reopen` reopens the named store
//! through the pool, and `:reconnect` renews the connection. Blocking.
//!
//! The pool authenticates once (on a temporary connection) and shares
//! the resulting server client-id across pooled connections, exactly
//! like the JVM pool; stores opened on the session are therefore
//! visible from every pooled connection.

use crate::connection::{Connection, DISCONNECT_NOTIFY_GRACE};
use crate::error::{Error, ErrorKind, Result};
use crate::frame::WireOpts;
use crate::message::{Request, Response};
use datalevin_codec::nippy::Value as N;
use datalevin_codec::value::Keyword;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// All mutable pool state under ONE mutex (idle queue, live count,
/// waiter count, closed flag, session generation/client-id), so
/// checkout/release/renewal observe a single consistent snapshot
/// and wakeups cannot be lost between separate locks. The condvar
/// guards on this same mutex. Renewal coordination is separate
/// coordination lock serializing the single-flight re-authentication
/// (it guards no state). Network I/O never runs while the state
/// lock is held: slots are reserved under the lock, opened outside
/// it, and re-validated under it.
struct PoolState {
    idle: VecDeque<Arc<Connection>>,
    live: usize,
    waiters: usize,
    closed: bool,
    client_id: Option<N>,
    generation: u64,
}

pub struct Pool {
    addr: String,
    username: Option<String>,
    password: Option<String>,
    opts: WireOpts,
    max_size: usize,
    state: Mutex<PoolState>,
    condvar: Condvar,
    renewal: Mutex<RenewalState>,
    renewal_condvar: Condvar,
    /// Options of the search engines and vector indexes opened through
    /// this pool, by store and kind, sent again when the server asks
    /// for a store to be reopened. The server refuses to open an engine
    /// with options that differ from those of the live one.
    /// Shared with the pools of the other members of an HA database,
    /// which reopen the same stores.
    index_opts: Arc<Mutex<HashMap<(String, &'static str), N>>>,
}

/// Single-flight renewal coordination (guards no pool state; the
/// generation itself lives in `PoolState` under the state mutex).
#[derive(Default)]
struct RenewalState {
    in_progress: bool,
}

impl Pool {
    pub fn new(
        addr: impl Into<String>,
        username: Option<String>,
        password: Option<String>,
        client_id: Option<N>,
        opts: WireOpts,
        max_size: usize,
    ) -> Self {
        Self {
            addr: addr.into(),
            username,
            password,
            opts,
            max_size: max_size.max(1),
            state: Mutex::new(PoolState {
                idle: VecDeque::new(),
                live: 0,
                waiters: 0,
                closed: false,
                client_id,
                generation: 0,
            }),
            condvar: Condvar::new(),
            renewal: Mutex::new(RenewalState::default()),
            renewal_condvar: Condvar::new(),
            index_opts: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Share the engine and index options `other` remembers, so this
    /// pool reopens those stores with them too.
    pub(crate) fn sharing_index_opts(mut self, other: &Pool) -> Self {
        self.index_opts = other.index_opts.clone();
        self
    }

    /// The server address this pool connects to.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Keep the options of an engine or index that `req` opened.
    fn remember_index_opts(&self, req: &Request) {
        let kind = match req.ty.as_ref() {
            "new-search-engine" | "search-re-index" => "engine",
            "new-vector-index" | "vec-re-index" => "index",
            _ => return,
        };
        let (Some(db_name), Some(N::Vector(args))) = (req.db_name(), req.field("args")) else {
            return;
        };
        let opts = match args.get(1) {
            None | Some(N::Null) => N::Map(Vec::new()),
            Some(opts) => opts.clone(),
        };
        self.index_opts
            .lock()
            .expect("index options lock")
            .insert((db_name, kind), opts);
    }

    fn index_opts(&self, db_name: &str, kind: &'static str) -> N {
        self.index_opts
            .lock()
            .expect("index options lock")
            .get(&(db_name.to_string(), kind))
            .cloned()
            .unwrap_or(N::Null)
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, PoolState> {
        self.state.lock().expect("pool state lock")
    }

    fn session_snapshot(&self) -> (Option<N>, u64) {
        let s = self.lock_state();
        (s.client_id.clone(), s.generation)
    }

    /// Current pool session client-id (changes on renewal).
    pub fn client_id(&self) -> Option<N> {
        self.lock_state().client_id.clone()
    }

    /// Current session generation (increments on every renewal).
    pub fn generation(&self) -> u64 {
        self.lock_state().generation
    }

    fn discard_locked(state: &mut PoolState, conn: &Connection) {
        conn.close();
        state.live = state.live.saturating_sub(1);
    }

    /// Coordinated single-flight session renewal, mirroring
    /// `client.session/renew!`: the first caller to observe the
    /// expired generation re-authenticates on a temporary
    /// connection, publishes the new client-id under a bumped
    /// generation, and retires every idle connection of the old
    /// session; concurrent callers wait and then reuse the new
    /// session. Borrowed old-generation connections are discarded
    /// on release. Returns the current generation.
    pub fn renew_session(&self, observed_generation: u64, deadline: Instant) -> Result<u64> {
        // Become the renewal owner, or wait for the in-flight
        // renewal — always bounded by this caller's deadline (the
        // previous plain-mutex handoff could block a short-deadline
        // caller for the owner's whole authentication, then return
        // success after its deadline).
        let mut renewal = self
            .renewal
            .lock()
            .map_err(|_| Error::transport("renewal lock poisoned"))?;
        loop {
            {
                let s = self.lock_state();
                // Closed wins over a changed generation: success
                // must never be reported for a closed pool.
                if s.closed {
                    return Err(Error::new(ErrorKind::Closed, "This client is closed"));
                }
                if s.generation != observed_generation {
                    let generation = s.generation;
                    drop(s);
                    drop(renewal);
                    return self.checked_generation(generation, deadline);
                }
            }
            if !renewal.in_progress {
                if Instant::now() >= deadline {
                    return Err(renewal_timeout());
                }
                renewal.in_progress = true;
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(renewal_timeout());
            }
            let (guard, _) = self
                .renewal_condvar
                .wait_timeout(renewal, remaining)
                .map_err(|_| Error::transport("renewal lock poisoned"))?;
            renewal = guard;
        }
        drop(renewal);

        // Owner: re-authenticate and publish. Any failure clears
        // in-progress and wakes waiters, one of which may retry as
        // the next owner within its own deadline.
        let result = (|| {
            if Instant::now() >= deadline {
                return Err(renewal_timeout());
            }
            let new_id = Connection::authenticate(
                &self.addr,
                self.username.as_deref(),
                self.password.as_deref(),
                deadline,
            )?;
            // Check closure and publish under ONE lock acquisition:
            // close() takes the same lock to set `closed`, so either
            // it lands first (we disconnect the just-authenticated
            // replacement session instead of publishing — publishing
            // would leak it, as close already ran its disconnect for
            // the old session) or publication lands first (close's
            // disconnect snapshot then sees the new id and removes
            // it). Two separate acquisitions would let close() run
            // in between and leak the replacement.
            let mut s = self.lock_state();
            if s.closed {
                drop(s);
                let grace = Instant::now() + DISCONNECT_NOTIFY_GRACE;
                if let Ok(conn) = Connection::open(&self.addr, self.opts, Some(new_id), grace) {
                    let _ = conn.notify_disconnect(grace);
                    conn.close();
                }
                return Err(Error::new(ErrorKind::Closed, "This client is closed"));
            }
            s.client_id = Some(new_id);
            s.generation += 1;
            let generation = s.generation;
            let drained: Vec<Arc<Connection>> = s.idle.drain(..).collect();
            s.live = s.live.saturating_sub(drained.len());
            // Publish before closing sockets so waiters observe the
            // new generation under the same lock acquisition.
            self.condvar.notify_all();
            drop(s);
            for conn in &drained {
                conn.close();
            }
            Ok(generation)
        })();
        {
            let mut renewal = self
                .renewal
                .lock()
                .map_err(|_| Error::transport("renewal lock poisoned"))?;
            renewal.in_progress = false;
        }
        self.renewal_condvar.notify_all();
        match result {
            Ok(generation) => self.checked_generation(generation, deadline),
            Err(e) => Err(e),
        }
    }

    /// Return a renewed generation only if the pool is still open
    /// and the caller's deadline has not passed.
    fn checked_generation(&self, generation: u64, deadline: Instant) -> Result<u64> {
        if self.lock_state().closed {
            return Err(Error::new(ErrorKind::Closed, "This client is closed"));
        }
        checked_generation(generation, deadline)
    }

    fn open_one(&self, deadline: Instant) -> Result<Arc<Connection>> {
        let (client_id, generation) = self.session_snapshot();
        let conn = Connection::open(&self.addr, self.opts, client_id, deadline)?;
        conn.set_generation(generation);
        Ok(Arc::new(conn))
    }

    /// Borrow a connection: prefer idle, else open under the cap,
    /// else wait — all bounded by `deadline`. A connection is never
    /// returned at or after the deadline: idle candidates are
    /// re-validated against it, freshly opened connections are
    /// re-checked after connect+registration, and waiters re-check
    /// on every wakeup.
    pub fn checkout(&self, deadline: Instant) -> Result<Arc<Connection>> {
        loop {
            enum Action {
                Open,
                Fail(Error),
            }
            let action = {
                let mut st = self.lock_state();
                if st.closed {
                    Action::Fail(Error::new(ErrorKind::Closed, "This client is closed"))
                } else if Instant::now() >= deadline {
                    Action::Fail(Error::new(
                        ErrorKind::Timeout { phase: "checkout" },
                        "Timeout in obtaining a connection",
                    ))
                } else if let Some(conn) = st.idle.pop_front() {
                    if !conn.is_closed() && conn.generation() == st.generation {
                        return Ok(conn);
                    }
                    Self::discard_locked(&mut st, &conn);
                    continue;
                } else if st.live < self.max_size {
                    st.live += 1;
                    Action::Open
                } else {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        Action::Fail(Error::new(
                            ErrorKind::Timeout { phase: "checkout" },
                            "Timeout in obtaining a connection",
                        ))
                    } else {
                        // Wait on the SAME lock acquisition: releasing
                        // and re-acquiring before waiting would lose
                        // wakeups signaled in between.
                        st.waiters += 1;
                        let (mut guard, _) = self
                            .condvar
                            .wait_timeout(st, remaining)
                            .expect("pool state lock");
                        guard.waiters = guard.waiters.saturating_sub(1);
                        drop(guard);
                        continue;
                    }
                }
            };
            match action {
                Action::Fail(e) => return Err(e),
                Action::Open => match self.open_one(deadline) {
                    Ok(conn) => {
                        let outcome = {
                            let mut st = self.lock_state();
                            if st.closed {
                                Self::discard_locked(&mut st, &conn);
                                CheckoutOutcome::Fail(Error::new(
                                    ErrorKind::Closed,
                                    "This client is closed",
                                ))
                            } else if Instant::now() >= deadline {
                                Self::discard_locked(&mut st, &conn);
                                CheckoutOutcome::Fail(Error::new(
                                    ErrorKind::Timeout { phase: "checkout" },
                                    "Timeout in obtaining a connection",
                                ))
                            } else if conn.generation() != st.generation {
                                // Renewed while opening: registered
                                // with the expired session.
                                Self::discard_locked(&mut st, &conn);
                                CheckoutOutcome::Retry
                            } else {
                                CheckoutOutcome::Hand(conn.clone())
                            }
                        };
                        self.condvar.notify_one();
                        match outcome {
                            CheckoutOutcome::Hand(c) => return Ok(c),
                            CheckoutOutcome::Retry => continue,
                            CheckoutOutcome::Fail(e) => return Err(e),
                        }
                    }
                    Err(e) => {
                        {
                            let mut st = self.lock_state();
                            st.live = st.live.saturating_sub(1);
                        }
                        self.condvar.notify_one();
                        return Err(e);
                    }
                },
            }
        }
    }

    pub fn release(&self, conn: Arc<Connection>) {
        let discard = {
            let mut st = self.lock_state();
            if conn.is_closed() || st.closed || conn.generation() != st.generation {
                st.live = st.live.saturating_sub(1);
                true
            } else {
                st.idle.push_back(conn.clone());
                false
            }
        };
        if discard {
            conn.close();
        }
        self.condvar.notify_one();
    }

    /// Close the pool, first notifying the server to drop this
    /// session (`:disconnect`, as the JVM client's
    /// `notify-disconnect!`): closing sockets alone leaves the
    /// server session alive until its idle timeout (48h by
    /// default). Best-effort and time-bounded; closing never fails.
    pub fn close(&self) {
        let drained: Vec<Arc<Connection>> = {
            let mut st = self.lock_state();
            if st.closed {
                return;
            }
            st.closed = true;
            let drained: Vec<Arc<Connection>> = st.idle.drain(..).collect();
            st.live = st.live.saturating_sub(drained.len());
            drained
        };
        self.condvar.notify_all();
        // Wake renewal waiters too: they recheck closed state at
        // the top of their loop and fail promptly instead of
        // blocking until the owner's authentication completes or
        // their own (possibly distant) deadline.
        self.renewal_condvar.notify_all();
        self.notify_disconnect(&drained);
        for conn in &drained {
            conn.close();
        }
    }

    fn notify_disconnect(&self, drained: &[Arc<Connection>]) {
        let deadline = Instant::now() + DISCONNECT_NOTIFY_GRACE;
        if let Some(conn) = drained.first()
            && conn.idle_socket_ready()
            && conn.notify_disconnect(deadline).is_ok()
        {
            return;
        }
        // If no idle connection could notify the server, register a
        // temporary socket under the pool session to carry the notification.
        let (client_id, _) = self.session_snapshot();
        if let Ok(conn) = Connection::open(&self.addr, self.opts, client_id, deadline) {
            let _ = conn.notify_disconnect(deadline);
            conn.close();
        }
    }

    /// Open (or reopen) one store on the pool session, mirroring
    /// `client.session/open-database!` shapes: `:open` for datalog
    /// (with `:opts {:db-name ...}`), `:open-kv` for KV, and the
    /// index/engine commands otherwise, with the options they were
    /// opened with. No schema is sent on reopen; the server opens the
    /// existing store.
    pub fn open_database(&self, db_name: &str, db_type: &str, deadline: Instant) -> Result<()> {
        self.open_database_with_replay(db_name, db_type, deadline, true)
    }

    fn open_database_with_replay(
        &self,
        db_name: &str,
        db_type: &str,
        deadline: Instant,
        retry_transport: bool,
    ) -> Result<()> {
        let req = match db_type {
            "kv" => Request::new("open-kv").with("db-name", N::Text(db_name.to_string())),
            "index" => Request::new("new-vector-index").with(
                "args",
                N::Vector(vec![
                    N::Text(db_name.to_string()),
                    self.index_opts(db_name, "index"),
                ]),
            ),
            "engine" => Request::new("new-search-engine").with(
                "args",
                N::Vector(vec![
                    N::Text(db_name.to_string()),
                    self.index_opts(db_name, "engine"),
                ]),
            ),
            _ => Request::new("open")
                .with("db-name", N::Text(db_name.to_string()))
                .with(
                    "opts",
                    N::Map(vec![(
                        N::Keyword("db-name".into()),
                        N::Text(db_name.to_string()),
                    )]),
                ),
        };
        loop {
            if Instant::now() >= deadline {
                return Err(Error::new(
                    ErrorKind::Timeout {
                        phase: "open-database",
                    },
                    "Timeout in opening database",
                ));
            }
            let conn = self.checkout(deadline)?;
            let observed = conn.generation();
            match conn.exchange(&req, deadline) {
                Ok(Response::Complete(_)) => {
                    self.release(conn);
                    return Ok(());
                }
                Ok(Response::Reconnect) => {
                    conn.close();
                    self.release(conn);
                    self.renew_session(observed, deadline)?;
                    continue;
                }
                Ok(Response::Error(e)) => {
                    self.release(conn);
                    return Err(Error::new(
                        ErrorKind::Protocol(e.message.clone()),
                        format!("Unable to open database: {db_name} {}", e.message),
                    ));
                }
                Ok(Response::Reopen { .. }) => {
                    self.release(conn);
                    return Err(Error::new(
                        ErrorKind::Protocol("open-database reopen loop".into()),
                        format!("Unable to open database: {db_name}"),
                    ));
                }
                Ok(other) => {
                    self.release(conn);
                    return Err(Error::new(
                        ErrorKind::Protocol(format!("unexpected open response {other:?}")),
                        format!("Unable to open database: {db_name}"),
                    ));
                }
                Err(e) if is_transport_failure(&e) => {
                    conn.close();
                    self.release(conn);
                    if !retry_transport {
                        return Err(e);
                    }
                    continue;
                }
                Err(e) => {
                    self.release(conn);
                    return Err(e);
                }
            }
        }
    }

    // 1.2.12 can acknowledge an engine/index open for an expired
    // session. If the same reopen immediately recurs, check database
    // visibility without opening a store. Only an explicit reconnect
    // warrants replacing the shared session.
    fn check_reopen_session(
        &self,
        conn: Arc<Connection>,
        db_name: &str,
        deadline: Instant,
    ) -> Result<()> {
        let status = Request::new("admin-status").with(
            "args",
            N::Vector(vec![
                N::Text(db_name.to_string()),
                N::Map(vec![(N::Keyword("runtime?".into()), N::Bool(false))]),
            ]),
        );
        let observed = conn.generation();
        let response = conn.exchange(&status, deadline);
        if !matches!(response, Ok(Response::Complete(_) | Response::Error(_))) {
            conn.close();
        }
        self.release(conn);
        match response? {
            Response::Reconnect => self.renew_session(observed, deadline).map(|_| ()),
            _ => Err(Error::new(
                ErrorKind::Protocol("repeated index reopen".into()),
                format!("Server requested another reopen for {db_name} after a successful open"),
            )),
        }
    }

    /// One request through the pool with the JVM retry contract:
    /// busy backoff, reopen/reconnect absorption, read replay after
    /// transport failure, write indeterminacy.
    ///
    /// Uncertainty follows the JVM request budget
    /// (`client.request/failure`): once a non-read-only request has
    /// been sent without a definitive response, any later failure —
    /// including a checkout/connect failure on a retry attempt that
    /// never sent — surfaces as `WriteIndeterminate` carrying the
    /// original request's client-op metadata, never as the raw
    /// transport error. A fresh invocation with a new operation id
    /// is not a safe retry; reuse the preserved id.
    pub fn request(&self, req: &Request, deadline: Instant) -> Result<Response> {
        self.request_with_replay(req, deadline, true)
    }

    /// The HA router can handle transport replay across members.
    pub(crate) fn request_with_replay(
        &self,
        req: &Request,
        deadline: Instant,
        retry_transport: bool,
    ) -> Result<Response> {
        let mut busy_delay = Duration::from_millis(25);
        let ty = req.ty.as_ref();
        let opens_tx = matches!(ty, "open-transact" | "open-transact-kv");
        let mut retry_transaction_open = opens_tx && retry_transport;
        let mut last_index_open = None;
        // Snapshot of the original request while its outcome is
        // unknown (sent, no definitive response yet).
        let mut uncertain: Option<Request> = None;
        loop {
            if Instant::now() >= deadline {
                if let Some(u) = &uncertain {
                    return Err(indeterminate_error(
                        u,
                        &self.addr,
                        "deadline-exceeded",
                        BUDGET_INDETERMINATE_MESSAGE,
                    ));
                }
                return Err(Error::new(
                    ErrorKind::Timeout { phase: "request" },
                    "Timeout in making request",
                ));
            }
            let conn = match self.checkout(deadline) {
                Ok(c) => c,
                Err(e) => {
                    if let Some(u) = &uncertain {
                        let reason = if matches!(e.kind, ErrorKind::Closed) {
                            "client-disconnected"
                        } else {
                            "recovery-failed"
                        };
                        return Err(indeterminate_error(
                            u,
                            &self.addr,
                            reason,
                            BUDGET_INDETERMINATE_MESSAGE,
                        ));
                    }
                    return Err(e);
                }
            };
            // A dedicated socket may have reached the server's idle timeout
            // since the previous transaction. Replace it before sending open.
            if opens_tx && !conn.idle_socket_ready() {
                conn.close();
                self.release(conn);
                continue;
            }
            let exchanged = conn.exchange(req, deadline);
            match exchanged {
                Ok(Response::Error(ref e)) if is_retryable_busy(e) => {
                    self.release(conn);
                    std::thread::sleep(
                        busy_delay.min(deadline.saturating_duration_since(Instant::now())),
                    );
                    busy_delay = (busy_delay * 2).min(Duration::from_millis(200));
                    continue;
                }
                Ok(Response::Reconnect) => {
                    // Session expired server-side: the request was
                    // not executed. Renew the session coordinately
                    // (re-authenticate, publish new client-id, retire
                    // old-session connections) and retry on the new
                    // session — never just reopen a socket with the
                    // same expired client-id.
                    let observed = conn.generation();
                    conn.close();
                    self.release(conn);
                    match self.renew_session(observed, deadline) {
                        Ok(_) => continue,
                        Err(e) => {
                            if let Some(u) = &uncertain {
                                let reason = if matches!(e.kind, ErrorKind::Closed) {
                                    "client-disconnected"
                                } else {
                                    "recovery-failed"
                                };
                                return Err(indeterminate_error(
                                    u,
                                    &self.addr,
                                    reason,
                                    BUDGET_INDETERMINATE_MESSAGE,
                                ));
                            }
                            return Err(e);
                        }
                    }
                }
                Ok(Response::Reopen { db_name, db_type }) => {
                    let key = (conn.generation(), db_name, db_type);
                    let (_, name, kind) = &key;
                    let recovery = if name.is_empty() {
                        self.release(conn);
                        Err(Error::new(
                            ErrorKind::Protocol("reopen without :db-name".into()),
                            "Server requested reopen without a database",
                        ))
                    } else if last_index_open.as_ref() == Some(&key) {
                        self.check_reopen_session(conn, name, deadline)
                    } else {
                        self.release(conn);
                        let opened =
                            self.open_database_with_replay(name, kind, deadline, retry_transport);
                        last_index_open =
                            matches!(kind.as_str(), "engine" | "index").then_some(key);
                        opened
                    };
                    match recovery {
                        Ok(()) => continue,
                        Err(e) => {
                            if let Some(u) = &uncertain {
                                return Err(indeterminate_error(
                                    u,
                                    &self.addr,
                                    "recovery-failed",
                                    BUDGET_INDETERMINATE_MESSAGE,
                                ));
                            }
                            return Err(e);
                        }
                    }
                }
                Ok(Response::CopyOut(_)) | Ok(Response::CopyIn) | Ok(Response::CopyDone) => {
                    // Defensive: exchange() assembles copy-out streams
                    // itself, so a raw copy frame here means unread
                    // frames remain. Discard the connection; never
                    // pool it with a desynced stream. A write may
                    // already have committed: preserve uncertainty.
                    conn.close();
                    self.release(conn);
                    if is_read_only_type(&req.ty) {
                        return Err(Error::new(
                            ErrorKind::Protocol("incomplete copy response".into()),
                            "Incomplete copy response; connection discarded",
                        ));
                    }
                    let u = uncertain.take().unwrap_or_else(|| req.clone());
                    return Err(indeterminate_error(
                        &u,
                        &self.addr,
                        "recovery-failed",
                        BUDGET_INDETERMINATE_MESSAGE,
                    ));
                }
                Ok(response) => {
                    // A command-complete definitively establishes the
                    // outcome. An error-response does NOT when an
                    // earlier attempt is uncertain: it may be an
                    // admission/auth/busy rejection on the retry,
                    // before the server could deduplicate against the
                    // original operation — which may already have
                    // committed. Preserve WriteIndeterminate (merging
                    // the server error's data, as the JVM budget
                    // `failure` does) until a definitive response.
                    if let Some(u) = &uncertain {
                        if let Response::Error(ref server_error) = response {
                            self.release(conn);
                            return Err(indeterminate_error_with_cause(
                                u,
                                &self.addr,
                                "recovery-failed",
                                BUDGET_INDETERMINATE_MESSAGE,
                                &server_error.data,
                            ));
                        }
                    }
                    if matches!(response, Response::Complete(_)) {
                        self.remember_index_opts(req);
                    }
                    self.release(conn);
                    return Ok(response);
                }
                Err(e) if !is_transport_failure(&e) => {
                    // Decode/protocol failures: never replay these. A
                    // write without a definitive response is
                    // outcome-unknown (the JVM budget wraps the
                    // failure the same way). Stream alignment was
                    // already handled in the connection layer: reads
                    // that left unread bytes poison the connection,
                    // and release() discards poisoned connections
                    // instead of pooling them.
                    self.release(conn);
                    if is_read_only_type(&req.ty) {
                        if let Some(u) = &uncertain {
                            return Err(indeterminate_error(
                                u,
                                &self.addr,
                                "recovery-failed",
                                BUDGET_INDETERMINATE_MESSAGE,
                            ));
                        }
                        return Err(e);
                    }
                    let u = uncertain.take().unwrap_or_else(|| req.clone());
                    return Err(indeterminate_error(
                        &u,
                        &self.addr,
                        "recovery-failed",
                        BUDGET_INDETERMINATE_MESSAGE,
                    ));
                }
                Err(e) => {
                    // Transport failure after (possibly) sending.
                    conn.close();
                    self.release(conn);
                    // A socket can expire between the probe and the exchange.
                    // An unacknowledged open has no transaction body, and
                    // closing the socket releases any writer it acquired.
                    if std::mem::take(&mut retry_transaction_open) {
                        continue;
                    }
                    if !is_read_only_type(&req.ty) && uncertain.is_none() {
                        uncertain = Some(req.clone());
                    }
                    let replay_safe = req.transport_replay_safe();
                    if retry_transport && replay_safe {
                        // Same request object: same client-op id.
                        continue;
                    }
                    if let Some(u) = &uncertain {
                        let message = if replay_safe {
                            BUDGET_INDETERMINATE_MESSAGE
                        } else {
                            UNSAFE_REPLAY_MESSAGE
                        };
                        return Err(indeterminate_error(
                            u,
                            &self.addr,
                            "transport-failure",
                            message,
                        ));
                    }
                    return Err(e);
                }
            }
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        // Dropping the last pool reference without an explicit
        // close still removes the server session (best-effort,
        // bounded by DISCONNECT_NOTIFY_GRACE). Already-closed
        // pools return immediately.
        self.close();
    }
}

fn renewal_timeout() -> Error {
    Error::new(
        ErrorKind::Timeout { phase: "renewal" },
        "Timeout in renewing session",
    )
}

/// A renewed generation is only a success if the caller's deadline
/// has not already passed — waiters must recheck before returning.
fn checked_generation(generation: u64, deadline: Instant) -> Result<u64> {
    if Instant::now() >= deadline {
        Err(renewal_timeout())
    } else {
        Ok(generation)
    }
}

enum CheckoutOutcome {
    Hand(Arc<Connection>),
    Retry,
    Fail(Error),
}

fn is_retryable_busy(error: &Error) -> bool {
    error.kind == ErrorKind::ServerBusy
        && error.data.iter().any(|(k, v)| {
            k.as_ref() == "retryable?" && *v == datalevin_codec::value::Value::Bool(true)
        })
}

fn is_transport_failure(error: &Error) -> bool {
    matches!(
        error.kind,
        ErrorKind::Transport(_) | ErrorKind::Timeout { .. } | ErrorKind::Closed
    )
}

fn is_read_only_type(ty: &datalevin_codec::value::Keyword) -> bool {
    crate::message::READ_ONLY_COMMANDS.contains(&ty.as_ref())
}

const BUDGET_INDETERMINATE_MESSAGE: &str =
    "Write outcome is unknown; a fresh invocation is not a safe retry";
const UNSAFE_REPLAY_MESSAGE: &str =
    "Write outcome is unknown after transport failure; request was not retried";

/// Build a `WriteIndeterminate` error preserving the original
/// request's operation metadata, mirroring `client.request/failure`
/// (budget) and `client.ha/reject-unsafe-transport-replay!`.
fn indeterminate_error(req: &Request, endpoint: &str, reason: &str, message: &str) -> Error {
    use datalevin_codec::value::Value;
    let kw = |s: &str| Keyword::from(s);
    let mut data: Vec<(Keyword, Value)> = vec![
        (kw("error"), Value::Keyword(kw("ha/write-indeterminate"))),
        (kw("indeterminate?"), Value::Bool(true)),
        (kw("outcome"), Value::Keyword(kw("unknown"))),
        (kw("retryable?"), Value::Bool(false)),
        (kw("reason"), Value::Keyword(kw(reason))),
        (kw("termination-reason"), Value::Keyword(kw(reason))),
        (kw("type"), Value::Keyword(req.ty.clone())),
        (kw("endpoint"), Value::String(endpoint.to_string())),
    ];
    if let Some(db) = req.db_name() {
        data.push((kw("db-name"), Value::String(db)));
    }
    for key in ["client-op-id", "client-op-hash", "client-op-response-kind"] {
        if let Some(v) = req.field(key) {
            if let Ok(v) = Value::try_from(v.clone()) {
                data.push((kw(key), v));
            }
        }
    }
    let mut error = Error::new(ErrorKind::WriteIndeterminate, message);
    error.data = data;
    error
}

/// Indeterminate error merging a server error's data underneath the
/// preserved operation metadata (JVM `client.request/failure`:
/// existing err-data first, then op keys and
/// `:error :ha/write-indeterminate` override). Cause entries whose
/// keys we set ourselves are dropped in favor of ours.
fn indeterminate_error_with_cause(
    req: &Request,
    endpoint: &str,
    reason: &str,
    message: &str,
    cause_data: &[(Keyword, datalevin_codec::value::Value)],
) -> Error {
    let mut error = indeterminate_error(req, endpoint, reason, message);
    let ours: Vec<&str> = error.data.iter().map(|(k, _)| k.as_ref()).collect();
    let mut merged: Vec<(Keyword, datalevin_codec::value::Value)> = cause_data
        .iter()
        .filter(|(k, _)| !ours.iter().any(|o| *o == k.as_ref()))
        .cloned()
        .collect();
    merged.extend(error.data);
    error.data = merged;
    error
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::kw;
    use datalevin_codec::value::Value;

    fn sample_tx_request() -> Request {
        Request::new("tx-data+db-info")
            .with(
                "args",
                N::Vector(vec![
                    N::Text("mydb".into()),
                    N::Vector(vec![]),
                    N::Bool(false),
                ]),
            )
            .with("client-op-id", N::Uuid([7u8; 16]))
            .with("client-op-hash", N::Text("abc123".into()))
            .with("client-op-response-kind", kw("tx-data+db-info"))
    }

    #[test]
    fn indeterminate_error_preserves_original_op_metadata() {
        let err = indeterminate_error(
            &sample_tx_request(),
            "127.0.0.1:8898",
            "recovery-failed",
            BUDGET_INDETERMINATE_MESSAGE,
        );
        assert_eq!(err.kind, ErrorKind::WriteIndeterminate);
        assert_eq!(err.client_op_id(), Some([7u8; 16]));
        let find = |k: &str| {
            err.data
                .iter()
                .find(|(ek, _)| ek.as_ref() == k)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(
            find("error"),
            Some(Value::Keyword(Keyword::from("ha/write-indeterminate")))
        );
        assert_eq!(find("indeterminate?"), Some(Value::Bool(true)));
        assert_eq!(
            find("outcome"),
            Some(Value::Keyword(Keyword::from("unknown")))
        );
        assert_eq!(find("retryable?"), Some(Value::Bool(false)));
        assert_eq!(find("db-name"), Some(Value::String("mydb".into())));
        assert_eq!(
            find("type"),
            Some(Value::Keyword(Keyword::from("tx-data+db-info")))
        );
        assert_eq!(find("client-op-hash"), Some(Value::String("abc123".into())));
        assert_eq!(
            find("client-op-response-kind"),
            Some(Value::Keyword(Keyword::from("tx-data+db-info")))
        );
        assert_eq!(
            find("termination-reason"),
            Some(Value::Keyword(Keyword::from("recovery-failed")))
        );
    }

    #[test]
    fn indeterminate_with_cause_merges_server_error_data_underneath() {
        let cause = vec![
            (
                Keyword::from("error"),
                Value::Keyword(Keyword::from("server/busy")),
            ),
            (Keyword::from("retryable?"), Value::Bool(false)),
            (Keyword::from("retry-after-ms"), Value::Long(250)),
        ];
        let err = indeterminate_error_with_cause(
            &sample_tx_request(),
            "127.0.0.1:8898",
            "recovery-failed",
            BUDGET_INDETERMINATE_MESSAGE,
            &cause,
        );
        assert_eq!(err.kind, ErrorKind::WriteIndeterminate);
        assert_eq!(err.client_op_id(), Some([7u8; 16]));
        // Ours wins on shared keys (exactly one :error entry).
        let errors: Vec<_> = err
            .data
            .iter()
            .filter(|(k, _)| k.as_ref() == "error")
            .collect();
        assert_eq!(errors.len(), 1);
        assert_eq!(
            errors[0].1,
            Value::Keyword(Keyword::from("ha/write-indeterminate"))
        );
        // Non-conflicting cause keys are preserved.
        assert!(
            err.data
                .iter()
                .any(|(k, v)| k.as_ref() == "retry-after-ms" && *v == Value::Long(250))
        );
    }
}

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

use crate::connection::Connection;
use crate::error::{Error, ErrorKind, Result};
use crate::frame::WireOpts;
use crate::message::{Request, Response};
use datalevin_codec::nippy::Value as N;
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub struct Pool {
    addr: String,
    client_id: Option<N>,
    opts: WireOpts,
    timeout: Duration,
    idle: Mutex<VecDeque<Arc<Connection>>>,
    waiters: Mutex<usize>,
    condvar: Condvar,
    closed: Mutex<bool>,
    max_size: usize,
    live: Mutex<usize>,
}

impl Pool {
    pub fn new(
        addr: impl Into<String>,
        client_id: Option<N>,
        opts: WireOpts,
        timeout: Duration,
        max_size: usize,
    ) -> Self {
        Self {
            addr: addr.into(),
            client_id,
            opts,
            timeout,
            idle: Mutex::new(VecDeque::new()),
            waiters: Mutex::new(0),
            condvar: Condvar::new(),
            closed: Mutex::new(false),
            max_size: max_size.max(1),
            live: Mutex::new(0),
        }
    }

    fn is_closed(&self) -> bool {
        *self.closed.lock().expect("pool lock")
    }

    fn open_one(&self) -> Result<Arc<Connection>> {
        // Callers account live++ before calling; do not recount here.
        let conn = Connection::open(&self.addr, self.opts, self.client_id.clone(), self.timeout)?;
        Ok(Arc::new(conn))
    }

    /// Borrow a connection: prefer idle, else open under the cap, else
    /// wait up to `timeout`.
    pub fn checkout(&self, deadline: Instant) -> Result<Arc<Connection>> {
        loop {
            if self.is_closed() {
                return Err(Error::new(ErrorKind::Closed, "This client is closed"));
            }
            if let Some(conn) = self.idle.lock().expect("pool lock").pop_front() {
                if !conn.is_closed() {
                    return Ok(conn);
                }
                *self.live.lock().expect("pool lock") -= 1;
                continue;
            }
            {
                let mut live = self.live.lock().expect("pool lock");
                if *live < self.max_size {
                    *live += 1;
                    drop(live);
                    match self.open_one() {
                        Ok(conn) => return Ok(conn),
                        Err(e) => {
                            *self.live.lock().expect("pool lock") -= 1;
                            return Err(e);
                        }
                    }
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::new(
                    ErrorKind::Timeout { phase: "checkout" },
                    "Timeout in obtaining a connection",
                ));
            }
            let mut waiters = self.waiters.lock().expect("pool lock");
            *waiters += 1;
            let (guard, _timeout) = self
                .condvar
                .wait_timeout(waiters, remaining)
                .expect("pool lock");
            let mut waiters = guard;
            *waiters -= 1;
        }
    }

    pub fn release(&self, conn: Arc<Connection>) {
        if conn.is_closed() || self.is_closed() {
            conn.close();
            if let Ok(mut live) = self.live.lock() {
                *live = live.saturating_sub(1);
            }
        } else if let Ok(mut idle) = self.idle.lock() {
            idle.push_back(conn);
        }
        self.condvar.notify_one();
    }

    pub fn close(&self) {
        let mut closed = self.closed.lock().expect("pool lock");
        if *closed {
            return;
        }
        *closed = true;
        drop(closed);
        self.condvar.notify_all();
        let drained: Vec<Arc<Connection>> =
            self.idle.lock().expect("pool lock").drain(..).collect();
        for conn in drained {
            conn.close();
        }
    }

    /// Open (or reopen) one store on the pool session, mirroring
    /// `client.session/open-database!` shapes: `:open` for datalog
    /// (with `:opts {:db-name ...}`), `:open-kv` for KV, and the
    /// index/engine commands otherwise. No schema is sent on reopen;
    /// the server opens the existing store.
    pub fn open_database(&self, db_name: &str, db_type: &str, deadline: Instant) -> Result<()> {
        let conn = self.checkout(deadline)?;
        let result = (|| {
            let req = match db_type {
                "kv" => Request::new("open-kv").with("db-name", N::Text(db_name.to_string())),
                "index" => Request::new("new-vector-index").with(
                    "args",
                    N::Vector(vec![N::Text(db_name.to_string()), N::Null]),
                ),
                "engine" => Request::new("new-search-engine").with(
                    "args",
                    N::Vector(vec![N::Text(db_name.to_string()), N::Null]),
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
            match conn.exchange(&req)? {
                Response::Complete(_) => Ok(()),
                Response::Error(e) => Err(Error::new(
                    ErrorKind::Protocol(e.message.clone()),
                    format!("Unable to open database: {db_name} {}", e.message),
                )),
                Response::Reopen { .. } | Response::Reconnect => Err(Error::new(
                    ErrorKind::Protocol("open-database reopen/reconnect loop".into()),
                    format!("Unable to open database: {db_name}"),
                )),
                other => Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected open response {other:?}")),
                    format!("Unable to open database: {db_name}"),
                )),
            }
        })();
        self.release(conn);
        result
    }

    /// One request through the pool with the JVM retry contract:
    /// busy backoff, reopen/reconnect absorption, read replay after
    /// transport failure, write indeterminacy.
    pub fn request(&self, req: &Request, deadline: Instant) -> Result<Response> {
        let mut busy_delay = Duration::from_millis(25);
        loop {
            if Instant::now() >= deadline {
                return Err(Error::new(
                    ErrorKind::Timeout { phase: "request" },
                    "Timeout in making request",
                ));
            }
            let conn = self.checkout(deadline)?;
            let exchanged = conn.exchange(req);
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
                    // Renew: drop this connection and retry on a fresh
                    // one (the request was not executed server-side).
                    conn.close();
                    self.release(conn);
                    continue;
                }
                Ok(Response::Reopen { db_name, db_type }) => {
                    self.release(conn);
                    if db_name.is_empty() {
                        return Err(Error::new(
                            ErrorKind::Protocol("reopen without :db-name".into()),
                            "Server requested reopen without a database",
                        ));
                    }
                    self.open_database(&db_name, &db_type, deadline)?;
                    continue;
                }
                Ok(response) => {
                    self.release(conn);
                    return Ok(response);
                }
                Err(e) if !is_transport_failure(&e) => {
                    // Decode/protocol failures: the frame was consumed
                    // (the stream stays aligned) or the peer violated
                    // the protocol. Never replay these.
                    self.release(conn);
                    return Err(e);
                }
                Err(e) => {
                    // Transport failure: reads may replay on a fresh
                    // connection; writes without client-op metadata are
                    // indeterminate and must not replay blindly.
                    conn.close();
                    self.release(conn);
                    if is_replay_safe(req) {
                        continue;
                    }
                    if req.is_write() && !req.has_client_op() {
                        return Err(Error::new(
                            ErrorKind::WriteIndeterminate,
                            "Write outcome is unknown; a fresh \
                             invocation is not a safe retry",
                        ));
                    }
                    return Err(e);
                }
            }
        }
    }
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

fn is_replay_safe(req: &Request) -> bool {
    req.read_only() || req.has_client_op()
}

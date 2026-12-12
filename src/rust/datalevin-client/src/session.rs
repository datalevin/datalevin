//! Connection pool and request exchange with retry semantics mirroring
//! `client.session/request-bound!`: reads replay after transport
//! failure, writes without client-op metadata are indeterminate, and
//! server-busy replies back off. Blocking.

use crate::connection::Connection;
use crate::error::{Error, ErrorKind, Result};
use crate::frame::WireOpts;
use crate::message::{Request, Response};
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub struct Pool {
    addr: String,
    username: Option<String>,
    password: Option<String>,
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
        username: Option<String>,
        password: Option<String>,
        opts: WireOpts,
        timeout: Duration,
        max_size: usize,
    ) -> Self {
        Self {
            addr: addr.into(),
            username,
            password,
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
        let conn = Connection::connect(
            &self.addr,
            self.username.as_deref(),
            self.password.as_deref(),
            self.opts,
            self.timeout,
        )?;
        *self.live.lock().expect("pool lock") += 1;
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
        let drained: Vec<Arc<Connection>> = self
            .idle
            .lock()
            .expect("pool lock")
            .drain(..)
            .collect();
        for conn in drained {
            conn.close();
        }
    }

    /// One request through the pool with the JVM retry contract:
    /// busy backoff, reopen/reconnect handling by the caller layer,
    /// read replay after transport failure, write indeterminacy.
    pub fn request(
        &self,
        req: &Request,
        deadline: Instant,
    ) -> Result<Response> {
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
                    std::thread::sleep(busy_delay.min(
                        deadline.saturating_duration_since(Instant::now()),
                    ));
                    busy_delay = (busy_delay * 2).min(Duration::from_millis(200));
                    continue;
                }
                Ok(response) => {
                    self.release(conn);
                    return Ok(response);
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
                            "Write outcome is unknown; a fresh invocation is not a safe retry",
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
        && error
            .data
            .iter()
            .any(|(k, v)| k.as_ref() == "retryable?" && *v == datalevin_codec::value::Value::Bool(true))
}

fn is_replay_safe(req: &Request) -> bool {
    req.read_only() || req.has_client_op()
}

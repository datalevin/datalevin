//! HA routing across the endpoints of one database, mirroring the JVM's
//! `client.routing` and `client.ha`.
//!
//! In HA mode only the leader admits reads and writes. Another member
//! rejects a request with `:ha/read-rejected` or `:ha/write-rejected`
//! and names the endpoints to try, the leader first. A rejected request
//! did not run, so the client sends it again, endpoint by endpoint, in
//! rounds until one admits it or the retry budget runs out. The endpoint
//! that admits it is preferred from then on: writes go there first, and
//! reads of the database too.
//!
//! A request that fails in transport is sent elsewhere only when it is
//! safe to send again: a read, or a write that carries a client
//! operation id, which the server deduplicates. Any other write whose
//! reply is lost is `WriteIndeterminate`, wherever it was sent.
//!
//! A client that opens an explicit transaction stays on the endpoint
//! that opened it until the transaction ends. The server ties the
//! transaction to that connection, so no request of it can go elsewhere.

use crate::Connection;
use crate::error::{Error, ErrorKind, Result};
use crate::frame::WireOpts;
use crate::message::{Request, Response};
use crate::session::Pool;
use datalevin_codec::nippy::Value as N;
use datalevin_codec::value::{Keyword, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The JVM's floor for the HA retry budget.
const MINIMUM_RETRY_TIMEOUT: Duration = Duration::from_millis(5000);

/// What a failover can take with the JVM's default HA settings: lease
/// timeout, demotion drain, and the base and rank promotion delays.
const FAILOVER_TIME: Duration = Duration::from_millis(15000 + 1000 + 300 + 700);

/// The JVM's default sleep between retry rounds.
pub const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// The JVM's default HA retry budget for a request timeout.
pub fn default_retry_timeout(timeout: Duration) -> Duration {
    MINIMUM_RETRY_TIMEOUT.max(FAILOVER_TIME).min(timeout)
}

/// How a request is routed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Route {
    Read,
    Write,
    Other,
}

impl Route {
    fn of(req: &Request) -> Self {
        if req.writing || req.ha_write() {
            Route::Write
        } else if req.read_only() {
            Route::Read
        } else {
            Route::Other
        }
    }
}

/// How the client reaches the members of an HA database: the pool of
/// each endpoint other than its own, and what it learned of them.
pub(crate) struct Router {
    /// The client's own endpoint.
    home: String,
    username: Option<String>,
    password: Option<String>,
    wire: WireOpts,
    pool_size: usize,
    retry_timeout: Duration,
    retry_delay: Duration,
    state: Mutex<RouterState>,
}

#[derive(Default)]
struct RouterState {
    pools: HashMap<String, Arc<Pool>>,
    /// Where writes to a database go first. Each database has its
    /// own: databases on one server can have leaders on different
    /// members.
    write_endpoints: HashMap<String, String>,
    /// Where reads of a database go first, before its write endpoint.
    read_endpoints: HashMap<String, String>,
    /// The members of each database, from its open or a rejection.
    members: HashMap<String, Vec<String>>,
    /// The endpoint of the open explicit transaction.
    pinned: Option<String>,
    closed: bool,
}

/// What one endpoint did with a request.
enum Attempt {
    Done(Response),
    /// The endpoint answered with an error.
    Refused(Error),
    /// The endpoint could not be reached, or the request was lost
    /// where sending it again is safe.
    Failed(Error),
}

/// What went wrong in a retry, for the error it ends with.
#[derive(Default)]
struct Outcome {
    /// The last refusal.
    refusal: Option<Error>,
    /// The last failure to reach an endpoint.
    failure: Option<Error>,
    /// The first write lost in transport. Once a write may have run,
    /// the retry can end only with its result or an unknown outcome.
    uncertain: Option<Error>,
    attempts: Vec<Value>,
    rounds: i64,
}

impl Outcome {
    fn refused(error: Error) -> Self {
        Self {
            refusal: Some(error),
            rounds: 1,
            ..Self::default()
        }
    }

    fn fail(&mut self, error: Error) {
        if error.is_indeterminate() {
            self.uncertain.get_or_insert(error);
        } else {
            self.failure = Some(error);
        }
    }

    fn record(&mut self, endpoint: &str, kind: &str, error: &Error) {
        self.attempts.push(attempt_record(endpoint, kind, error));
    }

    /// The error a retry ends with: an unknown outcome if a write may
    /// have run, else the last refusal, else the last failure.
    fn end(self, rounds: bool) -> Result<Response> {
        let rounds = rounds.then_some(self.rounds);
        let error = self.uncertain.or(self.refusal).or(self.failure);
        let Some(mut error) = error else {
            return Err(Error::new(
                ErrorKind::Protocol("HA retry without an error".into()),
                "HA retry ended without an error",
            ));
        };
        add_attempts(&mut error, self.attempts, rounds);
        if error.is_indeterminate() || is_transport_failure(&error) {
            Err(error)
        } else {
            Ok(Response::Error(error))
        }
    }
}

impl Router {
    pub(crate) fn new(
        home: String,
        username: Option<String>,
        password: Option<String>,
        wire: WireOpts,
        pool_size: usize,
        retry_timeout: Duration,
        retry_delay: Duration,
    ) -> Self {
        Self {
            home,
            username,
            password,
            wire,
            pool_size,
            retry_timeout,
            retry_delay,
            state: Mutex::new(RouterState::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RouterState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The endpoint writes to a database go to first, if not the
    /// client's own.
    pub(crate) fn write_endpoint(&self, db_name: &str) -> Option<String> {
        self.lock().write_endpoints.get(db_name).cloned()
    }

    /// The members the client knows of for a database.
    pub(crate) fn members(&self, db_name: &str) -> Vec<String> {
        self.lock()
            .members
            .get(db_name)
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn close(&self) {
        let pools: Vec<Arc<Pool>> = {
            let mut state = self.lock();
            state.closed = true;
            state.pools.drain().map(|(_, pool)| pool).collect()
        };
        for pool in pools {
            pool.close();
        }
    }

    /// Send a request through `home`, the client's own pool, or the
    /// endpoint the routing rules choose.
    pub(crate) fn request(
        &self,
        home: &Pool,
        req: &Request,
        deadline: Instant,
    ) -> Result<Response> {
        let pinned = self.lock().pinned.clone();
        if let Some(endpoint) = pinned {
            return self.pinned_request(home, &endpoint, req, deadline);
        }
        let route = Route::of(req);
        let db_name = req.db_name();
        let db_name = db_name.as_deref();
        let uncertain = match self.preferred(home, route, db_name, req, deadline)? {
            Ok(response) => return Ok(response),
            Err(uncertain) => uncertain,
        };
        let outcome = Outcome {
            uncertain,
            rounds: 1,
            ..Outcome::default()
        };
        // Keep local retries when there is no alternate to try.
        let retry_transport = self.retry_timeout.is_zero()
            || route == Route::Other
            || !req.transport_replay_safe()
            || !db_name.is_some_and(|db| {
                let state = self.lock();
                let Some(members) = state.members.get(db) else {
                    return false;
                };
                members.iter().any(|endpoint| endpoint != &self.home)
            });
        match home.request_with_replay(req, deadline, retry_transport) {
            Ok(Response::Error(error)) => self.after_refusal(home, req, error, outcome, deadline),
            Ok(response) => {
                self.after_success(&self.home, req, &response);
                Ok(response)
            }
            Err(error) => self.after_failure(home, req, error, outcome, deadline),
        }
    }

    /// The pool of an endpoint other than the client's own, created on
    /// first use. Each authenticates for its own server session.
    fn pool(&self, home: &Pool, endpoint: &str, deadline: Instant) -> Result<Arc<Pool>> {
        {
            let state = self.lock();
            if state.closed {
                return Err(Error::new(ErrorKind::Closed, "Client is closed"));
            }
            if let Some(pool) = state.pools.get(endpoint) {
                return Ok(pool.clone());
            }
        }
        let client_id = Connection::authenticate(
            endpoint,
            self.username.as_deref(),
            self.password.as_deref(),
            deadline,
        )?;
        let pool = Arc::new(
            Pool::new(
                endpoint,
                self.username.clone(),
                self.password.clone(),
                Some(client_id),
                self.wire,
                self.pool_size,
            )
            .sharing_index_opts(home),
        );
        let mut state = self.lock();
        if state.closed {
            drop(state);
            pool.close();
            return Err(Error::new(ErrorKind::Closed, "Client is closed"));
        }
        // Another thread may have made one meanwhile; keep the first.
        let kept = state
            .pools
            .entry(endpoint.to_string())
            .or_insert_with(|| pool.clone())
            .clone();
        drop(state);
        if !Arc::ptr_eq(&kept, &pool) {
            pool.close();
        }
        Ok(kept)
    }

    /// A late failure must not evict a replacement at the same address.
    fn evict(&self, failed: &Arc<Pool>) {
        let mut state = self.lock();
        let endpoint = failed.addr();
        if state
            .pools
            .get(endpoint)
            .is_some_and(|pool| Arc::ptr_eq(pool, failed))
        {
            state.pools.remove(endpoint);
            drop(state);
            failed.close();
        }
    }

    fn attempt(
        &self,
        home: &Pool,
        endpoint: &str,
        req: &Request,
        deadline: Instant,
    ) -> Result<Attempt> {
        let other = if endpoint == self.home {
            None
        } else {
            match self.pool(home, endpoint, deadline) {
                Ok(pool) => Some(pool),
                Err(error) if self.lock().closed => return Err(error),
                // Nothing was sent.
                Err(error) => return Ok(Attempt::Failed(error)),
            }
        };
        let pool = other.as_deref().unwrap_or(home);
        let replay_safe = req.transport_replay_safe();
        let retry_transport = self.retry_timeout.is_zero() || !replay_safe;
        match pool.request_with_replay(req, deadline, retry_transport) {
            Ok(Response::Error(error)) => Ok(Attempt::Refused(error)),
            Ok(response) => {
                self.after_success(endpoint, req, &response);
                Ok(Attempt::Done(response))
            }
            // A lost write can be retried when the server deduplicates it.
            Err(error)
                if is_transport_failure(&error)
                    || (lost_in_transport(&error) && resendable_write(req)) =>
            {
                if let Some(failed) = &other {
                    self.evict(failed);
                }
                Ok(Attempt::Failed(error))
            }
            // Another request evicted the pool meanwhile.
            Err(error) if matches!(error.kind, ErrorKind::Closed) && !self.lock().closed => {
                Ok(Attempt::Failed(error))
            }
            // An unknown write outcome, or a reply that could not be
            // read: sending it elsewhere could apply it twice.
            Err(error) => Err(error),
        }
    }

    /// The endpoint, other than home, a request goes to first: the one
    /// that last served its database. A read of a database without one
    /// goes where its writes go.
    fn preferred_endpoint(&self, route: Route, db_name: Option<&str>) -> Option<String> {
        let db = db_name?;
        let state = self.lock();
        let endpoint = match route {
            Route::Read => state
                .read_endpoints
                .get(db)
                .or(state.write_endpoints.get(db)),
            Route::Write => state.write_endpoints.get(db),
            Route::Other => None,
        };
        endpoint.filter(|endpoint| **endpoint != self.home).cloned()
    }

    /// Try the endpoint the client prefers for this request. `Err`
    /// sends the request on through the client's own pool, with the
    /// unknown outcome of a write the preferred endpoint lost.
    #[allow(clippy::type_complexity)]
    fn preferred(
        &self,
        home: &Pool,
        route: Route,
        db_name: Option<&str>,
        req: &Request,
        deadline: Instant,
    ) -> Result<std::result::Result<Response, Option<Error>>> {
        let Some(endpoint) = self.preferred_endpoint(route, db_name) else {
            return Ok(Err(None));
        };
        match self.attempt(home, &endpoint, req, deadline)? {
            Attempt::Done(response) => Ok(Ok(response)),
            Attempt::Refused(error)
                if route == Route::Write && is_retryable_write_reject(&error) =>
            {
                let mut error = error;
                append_endpoint(&mut error, &endpoint);
                let outcome = Outcome::refused(error.clone());
                let response = self.retry(home, req, outcome, &error, deadline)?;
                Ok(Ok(response))
            }
            Attempt::Refused(ref error)
                if route == Route::Read && is_retryable_read_reject(error) =>
            {
                self.forget(route, db_name);
                Ok(Err(None))
            }
            Attempt::Refused(error) => Ok(Ok(Response::Error(error))),
            Attempt::Failed(error) => {
                self.forget(route, db_name);
                Ok(Err(Some(error).filter(Error::is_indeterminate)))
            }
        }
    }

    fn forget(&self, route: Route, db_name: Option<&str>) {
        let Some(db) = db_name else { return };
        let mut state = self.lock();
        if route != Route::Read || state.read_endpoints.remove(db).is_none() {
            state.write_endpoints.remove(db);
        }
    }

    fn after_refusal(
        &self,
        home: &Pool,
        req: &Request,
        error: Error,
        mut outcome: Outcome,
        deadline: Instant,
    ) -> Result<Response> {
        let retryable = match Route::of(req) {
            Route::Write => is_retryable_write_reject(&error),
            Route::Read => is_retryable_read_reject(&error),
            Route::Other => false,
        };
        outcome.refusal = Some(error.clone());
        if !retryable {
            return outcome.end(false);
        }
        if let Some(db) = req.db_name() {
            self.learn(&db, &error_endpoints(&error));
        }
        self.retry(home, req, outcome, &error, deadline)
    }

    /// A request lost in transport goes to the other members when that
    /// is safe; the client's own pool has already given up on it.
    fn after_failure(
        &self,
        home: &Pool,
        req: &Request,
        error: Error,
        mut outcome: Outcome,
        deadline: Instant,
    ) -> Result<Response> {
        let resendable = match Route::of(req) {
            Route::Read => is_transport_failure(&error),
            Route::Write => {
                resendable_write(req) && (is_transport_failure(&error) || lost_in_transport(&error))
            }
            Route::Other => false,
        };
        let endpoints: Vec<String> = match req.db_name().filter(|_| resendable) {
            Some(db) => self
                .members(&db)
                .into_iter()
                .filter(|endpoint| *endpoint != self.home)
                .collect(),
            None => Vec::new(),
        };
        let mut hint = Error::new(error.kind.clone(), error.message.clone());
        outcome.fail(error);
        if endpoints.is_empty() {
            // `fail` set one of them.
            return Err(outcome.uncertain.or(outcome.failure).unwrap_or(hint));
        }
        hint.data = vec![(
            Keyword::from("ha-retry-endpoints"),
            Value::Vector(endpoints.into_iter().map(Value::String).collect()),
        )];
        self.retry(home, req, outcome, &hint, deadline)
    }

    /// Send a refused or lost request to the endpoints `hint` names,
    /// then in later rounds to those and the client's own, until one
    /// admits it or the retry budget ends.
    fn retry(
        &self,
        home: &Pool,
        req: &Request,
        mut outcome: Outcome,
        hint: &Error,
        deadline: Instant,
    ) -> Result<Response> {
        let route = Route::of(req);
        let db_name = req.db_name();
        let deadline = deadline.min(Instant::now() + self.retry_timeout);
        let mut seen: Vec<String> = Vec::new();
        let mut round_order: Vec<String> = Vec::new();
        for endpoint in error_endpoints(hint) {
            if !seen.contains(&endpoint) {
                seen.push(endpoint.clone());
                round_order.push(endpoint);
            }
        }
        let mut pending: Vec<String> = round_order
            .iter()
            .filter(|endpoint| **endpoint != self.home)
            .cloned()
            .collect();
        if !seen.contains(&self.home) {
            seen.push(self.home.clone());
            round_order.push(self.home.clone());
        }
        let mut wait = retry_after(hint);
        loop {
            let mut index = 0;
            while index < pending.len() {
                if Instant::now() >= deadline {
                    return outcome.end(true);
                }
                let endpoint = pending[index].clone();
                index += 1;
                match self.attempt(home, &endpoint, req, deadline) {
                    Ok(Attempt::Done(response)) => {
                        self.prefer(route, db_name.as_deref(), &endpoint);
                        return Ok(response);
                    }
                    Ok(Attempt::Failed(error)) => {
                        outcome.record(&endpoint, "exception", &error);
                        outcome.fail(error);
                    }
                    Ok(Attempt::Refused(error))
                        if is_retryable_write_reject(&error)
                            || is_retryable_read_reject(&error) =>
                    {
                        outcome.record(&endpoint, "error-response", &error);
                        for extra in error_endpoints(&error) {
                            if !seen.contains(&extra) {
                                seen.push(extra.clone());
                                round_order.push(extra.clone());
                                pending.push(extra);
                            }
                        }
                        wait = wait.max(retry_after(&error));
                        outcome.refusal = Some(error);
                    }
                    Ok(Attempt::Refused(error)) => {
                        outcome.record(&endpoint, "error-response", &error);
                        outcome.refusal = Some(error);
                        return outcome.end(false);
                    }
                    Err(error) if outcome.uncertain.is_some() => {
                        outcome.record(&endpoint, "exception", &error);
                        return outcome.end(false);
                    }
                    Err(error) => return Err(error),
                }
            }
            let now = Instant::now();
            if now >= deadline {
                return outcome.end(true);
            }
            let pause = self.retry_delay.max(wait).min(deadline - now);
            if !pause.is_zero() {
                std::thread::sleep(pause);
            }
            wait = Duration::ZERO;
            outcome.rounds += 1;
            pending = round_order.clone();
        }
    }

    fn prefer(&self, route: Route, db_name: Option<&str>, endpoint: &str) {
        let Some(db) = db_name else { return };
        let mut state = self.lock();
        let endpoints = match route {
            Route::Read => &mut state.read_endpoints,
            Route::Write => &mut state.write_endpoints,
            Route::Other => return,
        };
        endpoints.insert(db.to_string(), endpoint.to_string());
    }

    fn learn(&self, db_name: &str, endpoints: &[String]) {
        if endpoints.is_empty() {
            return;
        }
        let mut state = self.lock();
        let known = state.members.entry(db_name.to_string()).or_default();
        for endpoint in endpoints {
            if !known.contains(endpoint) {
                known.push(endpoint.clone());
            }
        }
    }

    /// Learn the members of a database from its open, and pin or unpin
    /// for an explicit transaction.
    fn after_success(&self, endpoint: &str, req: &Request, response: &Response) {
        match req.ty.as_ref() {
            "open-transact" | "open-transact-kv" => {
                if matches!(response, Response::Complete(_)) {
                    self.lock().pinned = Some(endpoint.to_string());
                }
            }
            "open" | "open-kv" => {
                if let (Some(db), Response::Complete(result)) = (req.db_name(), response) {
                    let mut endpoints = Vec::new();
                    if let Some(opts) = req.field("opts") {
                        member_endpoints(opts, &mut endpoints);
                    }
                    open_result_endpoints(result, &mut endpoints);
                    self.learn(&db, &endpoints);
                }
            }
            _ => {}
        }
    }

    /// Every request of an explicit transaction goes to its endpoint,
    /// with no failover, until it closes or aborts.
    fn pinned_request(
        &self,
        home: &Pool,
        endpoint: &str,
        req: &Request,
        deadline: Instant,
    ) -> Result<Response> {
        let result = if endpoint == self.home {
            home.request(req, deadline)
        } else {
            self.pool(home, endpoint, deadline)
                .and_then(|pool| pool.request(req, deadline))
        };
        if matches!(
            req.ty.as_ref(),
            "close-transact" | "abort-transact" | "close-transact-kv" | "abort-transact-kv"
        ) {
            self.lock().pinned = None;
        }
        result
    }
}

fn is_transport_failure(error: &Error) -> bool {
    matches!(
        error.kind,
        ErrorKind::Transport(_) | ErrorKind::Timeout { .. }
    )
}

/// An unknown outcome that the client's own pool reported because it
/// lost the request in transport, not because a server said so.
fn lost_in_transport(error: &Error) -> bool {
    error.is_indeterminate()
        && data(error, "reason").is_some_and(|reason| {
            matches!(
                reason,
                Value::Keyword(k) if matches!(
                    k.as_ref(),
                    "transport-failure" | "recovery-failed" | "deadline-exceeded"
                )
            )
        })
}

/// A write the server deduplicates by its client operation id.
fn resendable_write(req: &Request) -> bool {
    req.has_client_op() && req.transport_replay_safe()
}

fn data<'a>(error: &'a Error, key: &str) -> Option<&'a Value> {
    error
        .data
        .iter()
        .find(|(k, _)| k.as_ref() == key)
        .map(|(_, v)| v)
}

fn is_reject(error: &Error, kind: &str) -> bool {
    matches!(data(error, "error"), Some(Value::Keyword(k)) if k.as_ref() == kind)
        && matches!(data(error, "retryable?"), Some(Value::Bool(true)))
}

/// A write the server refused before running it, and says may succeed
/// elsewhere.
pub fn is_retryable_write_reject(error: &Error) -> bool {
    is_reject(error, "ha/write-rejected")
}

/// A read the server refused before running it, and says may succeed
/// elsewhere.
pub fn is_retryable_read_reject(error: &Error) -> bool {
    is_reject(error, "ha/read-rejected")
}

/// A `host:port` endpoint, as the server names them.
fn is_endpoint(text: &str) -> bool {
    match text.rsplit_once(':') {
        Some((host, port)) => {
            !host.is_empty() && !host.contains(':') && port.parse::<u16>().is_ok()
        }
        None => false,
    }
}

fn error_endpoints(error: &Error) -> Vec<String> {
    match data(error, "ha-retry-endpoints") {
        Some(Value::Vector(items) | Value::List(items)) => items
            .iter()
            .filter_map(|item| match item {
                Value::String(text) if is_endpoint(text) => Some(text.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Add the endpoint that refused, so later rounds try it again.
fn append_endpoint(error: &mut Error, endpoint: &str) {
    let key = Keyword::from("ha-retry-endpoints");
    let mut endpoints: Vec<Value> = error_endpoints(error)
        .into_iter()
        .map(Value::String)
        .collect();
    if !endpoints.contains(&Value::String(endpoint.to_string())) {
        endpoints.push(Value::String(endpoint.to_string()));
    }
    error.data.retain(|(k, _)| *k != key);
    error.data.push((key, Value::Vector(endpoints)));
}

fn retry_after(error: &Error) -> Duration {
    match data(error, "ha-retry-after-ms") {
        Some(Value::Long(ms)) if *ms > 0 => Duration::from_millis(*ms as u64),
        _ => Duration::ZERO,
    }
}

fn attempt_record(endpoint: &str, kind: &str, error: &Error) -> Value {
    let kw = |name: &str| Value::Keyword(Keyword::from(name));
    let mut entries = vec![
        (kw("endpoint"), Value::String(endpoint.to_string())),
        (kw("type"), kw(kind)),
    ];
    match data(error, "reason") {
        Some(reason) if kind == "error-response" => entries.push((kw("reason"), reason.clone())),
        _ => entries.push((kw("message"), Value::String(error.message.clone()))),
    }
    Value::Map(entries)
}

fn add_attempts(error: &mut Error, attempts: Vec<Value>, rounds: Option<i64>) {
    error
        .data
        .push((Keyword::from("ha-retry-attempts"), Value::Vector(attempts)));
    if let Some(rounds) = rounds {
        error
            .data
            .push((Keyword::from("ha-retry-rounds"), Value::Long(rounds)));
    }
}

fn get<'a>(map: &'a N, key: &str) -> Option<&'a N> {
    match map {
        N::Map(entries) => entries.iter().find_map(|(k, v)| match k {
            N::Keyword(k) if k.as_ref() == key => Some(v),
            _ => None,
        }),
        _ => None,
    }
}

fn push_endpoint(value: Option<&N>, endpoints: &mut Vec<String>) {
    if let Some(N::Text(text)) = value
        && is_endpoint(text)
        && !endpoints.contains(text)
    {
        endpoints.push(text.clone());
    }
}

/// The `:endpoint` of each of an options map's `:ha-members`.
fn member_endpoints(opts: &N, endpoints: &mut Vec<String>) {
    if let Some(N::Vector(members) | N::List(members)) = get(opts, "ha-members") {
        for member in members {
            push_endpoint(get(member, "endpoint"), endpoints);
        }
    }
}

/// Members named in an open's result, as the JVM's `open-database`
/// reads them.
fn open_result_endpoints(result: &N, endpoints: &mut Vec<String>) {
    if let Some(opts) = get(result, "opts") {
        member_endpoints(opts, endpoints);
    }
    if let Some(N::Vector(items) | N::List(items)) = get(result, "ha-retry-endpoints") {
        for item in items {
            push_endpoint(Some(item), endpoints);
        }
    }
    push_endpoint(get(result, "ha-authoritative-leader-endpoint"), endpoints);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rejection(kind: &str, retryable: bool, endpoints: &[&str]) -> Error {
        let kw = |name: &str| Keyword::from(name);
        let mut error = Error::new(ErrorKind::Server(kw(kind)), "rejected");
        error.data = vec![
            (kw("error"), Value::Keyword(kw(kind))),
            (kw("retryable?"), Value::Bool(retryable)),
            (
                kw("ha-retry-endpoints"),
                Value::Vector(
                    endpoints
                        .iter()
                        .map(|e| Value::String(e.to_string()))
                        .collect(),
                ),
            ),
        ];
        error
    }

    #[test]
    fn only_retryable_rejections_of_their_kind_count() {
        let write = rejection("ha/write-rejected", true, &[]);
        assert!(is_retryable_write_reject(&write));
        assert!(!is_retryable_read_reject(&write));
        let read = rejection("ha/read-rejected", true, &[]);
        assert!(is_retryable_read_reject(&read));
        assert!(!is_retryable_write_reject(&read));
        assert!(!is_retryable_write_reject(&rejection(
            "ha/write-rejected",
            false,
            &[]
        )));
    }

    #[test]
    fn rejections_name_only_well_formed_endpoints() {
        let error = rejection(
            "ha/write-rejected",
            true,
            &[
                "10.0.0.11:8898",
                "nonsense",
                "10.0.0.12:x",
                ":8898",
                "10.0.0.13:8898",
            ],
        );
        assert_eq!(
            error_endpoints(&error),
            ["10.0.0.11:8898", "10.0.0.13:8898"]
        );
        let mut error = error;
        append_endpoint(&mut error, "10.0.0.12:8898");
        append_endpoint(&mut error, "10.0.0.11:8898");
        assert_eq!(
            error_endpoints(&error),
            ["10.0.0.11:8898", "10.0.0.13:8898", "10.0.0.12:8898"]
        );
    }

    fn router() -> Router {
        Router::new(
            "home:8898".into(),
            None,
            None,
            WireOpts::default(),
            1,
            Duration::from_secs(1),
            DEFAULT_RETRY_DELAY,
        )
    }

    #[test]
    fn late_failure_keeps_the_replacement_pool() {
        let router = router();
        let endpoint = "alternate";
        let install = || {
            let pool = Pool::new(endpoint, None, None, None, router.wire, 1);
            let pool = Arc::new(pool);
            router.lock().pools.insert(endpoint.into(), pool.clone());
            pool
        };
        // An expired checkout tests for closure without opening a socket.
        let closed = |pool: &Pool| {
            let result = pool.checkout(Instant::now());
            matches!(result, Err(e) if e.kind == ErrorKind::Closed)
        };

        // Two requests used the same pool. The first fails and a new
        // request installs a replacement before the second failure.
        let first = install();
        let second = first.clone();
        router.evict(&first);
        assert!(closed(&first));
        assert!(!router.lock().pools.contains_key(endpoint));

        let replacement = install();
        router.evict(&second);
        assert!(Arc::ptr_eq(&router.lock().pools[endpoint], &replacement));
        assert!(!closed(&replacement));
    }

    #[test]
    fn each_database_keeps_its_own_preferred_endpoints() {
        let router = router();
        // A write to "a" was redirected to a's leader.
        router.prefer(Route::Write, Some("a"), "leader-a:8898");
        let preferred = |route, db| router.preferred_endpoint(route, Some(db));
        assert_eq!(
            preferred(Route::Write, "a").as_deref(),
            Some("leader-a:8898")
        );
        assert_eq!(
            preferred(Route::Read, "a").as_deref(),
            Some("leader-a:8898")
        );
        // "b" has its own leader, possibly home: a's must not apply.
        assert_eq!(preferred(Route::Write, "b"), None);
        assert_eq!(preferred(Route::Read, "b"), None);
        assert_eq!(router.write_endpoint("b"), None);
        // A request with no database prefers nothing.
        assert_eq!(router.preferred_endpoint(Route::Write, None), None);

        router.prefer(Route::Write, Some("b"), "leader-b:8898");
        router.prefer(Route::Read, Some("b"), "reader-b:8898");
        // Forgetting b's read endpoint leaves its write endpoint, and a's.
        router.forget(Route::Read, Some("b"));
        assert_eq!(
            preferred(Route::Read, "b").as_deref(),
            Some("leader-b:8898")
        );
        // Forgetting b's write endpoint leaves a's.
        router.forget(Route::Write, Some("b"));
        assert_eq!(preferred(Route::Write, "b"), None);
        assert_eq!(
            preferred(Route::Write, "a").as_deref(),
            Some("leader-a:8898")
        );
        // The client's own server is never a preferred endpoint.
        router.prefer(Route::Write, Some("c"), "home:8898");
        assert_eq!(preferred(Route::Write, "c"), None);
    }

    #[test]
    fn the_retry_budget_follows_the_jvm_default() {
        assert_eq!(
            default_retry_timeout(Duration::from_secs(120)),
            FAILOVER_TIME
        );
        assert_eq!(
            default_retry_timeout(Duration::from_secs(2)),
            Duration::from_secs(2)
        );
    }

    #[test]
    fn an_open_names_its_members() {
        let kw = |name: &str| N::Keyword(Keyword::from(name));
        let member = |endpoint: &str| N::Map(vec![(kw("endpoint"), N::Text(endpoint.into()))]);
        let result = N::Map(vec![
            (
                kw("opts"),
                N::Map(vec![(
                    kw("ha-members"),
                    N::Vector(vec![member("127.0.0.1:1"), member("127.0.0.1:2")]),
                )]),
            ),
            (
                kw("ha-authoritative-leader-endpoint"),
                N::Text("127.0.0.1:3".into()),
            ),
        ]);
        let mut endpoints = Vec::new();
        open_result_endpoints(&result, &mut endpoints);
        assert_eq!(endpoints, ["127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"]);
    }
}

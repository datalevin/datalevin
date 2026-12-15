//! Datalevin server client: wire framing, negotiation, sessions, pool,
//! prepared operations, copy transfer. See `doc/format/wire.md`.
//!
//! The client is **blocking** (plan section 3): every call drives its
//! own request/response exchange on a pooled connection. R1a covers
//! server-executed operations only; client-side query execution
//! (mixed/local inputs) arrives with R5, and requests the server
//! cannot run alone fail with a named error.

pub mod connection;
pub mod error;
pub mod frame;
mod ha;
pub mod message;
pub mod session;

pub use connection::Connection;
pub use error::{Error, ErrorKind, Result};
pub use frame::{Capabilities, WireOpts};
pub use ha::{is_retryable_read_reject, is_retryable_write_reject};
pub use message::{Request, Response};
pub use session::Pool;

use datalevin_codec::nippy::Value as N;
use datalevin_codec::value::{Keyword, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Client configuration.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub addr: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub wire: WireOpts,
    pub timeout: Duration,
    pub pool_size: usize,
    /// How long a request may keep trying the members of an HA
    /// database after one refuses it or cannot be reached. `None`
    /// takes the JVM's default for `timeout`; zero turns failover off.
    pub ha_retry_timeout: Option<Duration>,
    /// The pause between rounds of HA retries, unless the server asks
    /// for a longer one.
    pub ha_retry_delay: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            addr: String::new(),
            username: None,
            password: None,
            wire: WireOpts::default(),
            timeout: Duration::from_secs(120),
            pool_size: 8,
            ha_retry_timeout: None,
            ha_retry_delay: ha::DEFAULT_RETRY_DELAY,
        }
    }
}

/// A connected client: owns one pool, and the pools of the other
/// members of an HA database, made when a request has to go there (see
/// the `ha` module). Cheap to clone (the pools are shared); `Send +
/// Sync`.
#[derive(Clone)]
pub struct Client {
    pool: Arc<Pool>,
    router: Arc<ha::Router>,
    config: ClientConfig,
}

impl Client {
    /// Connect: authenticate once on a temporary connection and
    /// create the pool around the shared server client-id,
    /// mirroring the JVM client. Authentication always happens
    /// (nil credentials are sent as nil and rejected fast by the
    /// server, exactly like the JVM). Pooled connections are opened
    /// lazily and register with that id; on `:reconnect` the pool
    /// re-authenticates coordinately and replaces its connections.
    pub fn connect(config: ClientConfig) -> Result<Self> {
        config.wire.validate()?;
        let client_id = Connection::authenticate(
            &config.addr,
            config.username.as_deref(),
            config.password.as_deref(),
            Instant::now() + config.timeout,
        )?;
        let pool = Arc::new(Pool::new(
            config.addr.clone(),
            config.username.clone(),
            config.password.clone(),
            Some(client_id),
            config.wire,
            config.pool_size,
        ));
        let router = Arc::new(ha::Router::new(
            config.addr.clone(),
            config.username.clone(),
            config.password.clone(),
            config.wire,
            config.pool_size,
            config
                .ha_retry_timeout
                .unwrap_or_else(|| ha::default_retry_timeout(config.timeout)),
            config.ha_retry_delay,
        ));
        Ok(Self {
            pool,
            router,
            config,
        })
    }

    /// Current pool session client-id (changes after renewal).
    pub fn client_id(&self) -> Option<datalevin_codec::nippy::Value> {
        self.pool.client_id()
    }

    /// The pool this client owns.
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The HA member writes to a database go to first, when it is not
    /// this client's own server: the one that last admitted a write to
    /// that database.
    pub fn preferred_write_endpoint(&self, db_name: &str) -> Option<String> {
        self.router.write_endpoint(db_name)
    }

    /// The HA members this client knows of for a database.
    pub fn known_endpoints(&self, db_name: &str) -> Vec<String> {
        self.router.members(db_name)
    }

    /// Configured per-request timeout (deadline for one call).
    pub fn timeout(&self) -> Duration {
        self.config.timeout
    }

    pub fn close(&self) {
        self.pool.close();
        self.router.close();
    }

    /// Send one request with the session retry contract and HA
    /// routing, and return the raw response
    /// (Complete/Error/Reopen/Reconnect/...).
    pub fn request(&self, req: &Request) -> Result<Response> {
        let deadline = Instant::now() + self.config.timeout;
        self.router.request(&self.pool, req, deadline)
    }

    /// Send a request expecting `:command-complete`; returns the result
    /// value converted to the public model.
    pub fn call(&self, req: &Request) -> Result<Value> {
        match self.request(req)? {
            Response::Complete(value) => message::into_value(value),
            Response::Error(e) => Err(e),
            Response::Reopen { .. } | Response::Reconnect => {
                // Pool layer normally absorbs these; surface honestly.
                Err(Error::new(
                    ErrorKind::Protocol("reopen/reconnect not absorbed".into()),
                    "Server requested reopen/reconnect",
                ))
            }
            other => Err(Error::new(
                ErrorKind::Protocol(format!("unexpected response {other:?}")),
                "Unexpected response",
            )),
        }
    }

    /// KV read: `:get-value` with `:args [db-name dbi-name key
    /// :data :data true]` (the JVM batch-get shape). A DBI name is
    /// required — the wire path has no default DBI (nil names are
    /// rejected or misrouted server-side); open it with `:open-dbi`
    /// first.
    pub fn kv_get(&self, db: &str, dbi: &str, key: &N) -> Result<Option<Value>> {
        let req = Request::new("get-value").with(
            "args",
            N::Vector(vec![
                N::Text(db.to_string()),
                N::Text(dbi.to_string()),
                key.clone(),
                N::Keyword("data".into()),
                N::Keyword("data".into()),
                N::Bool(true),
            ]),
        );
        match self.call(&req)? {
            Value::Nil => Ok(None),
            v => Ok(Some(v)),
        }
    }

    /// One long-poll `:db-changes` round: `:args [db-name token
    /// timeout-ms]`, timeout capped at 1000 ms server-side. The
    /// result carries the next `:token` plus the new db state.
    pub fn listen_changes(&self, db: &str, token: Option<N>, timeout_ms: u64) -> Result<Value> {
        let req = Request::new("db-changes").with(
            "args",
            N::Vector(vec![
                N::Text(db.to_string()),
                token.unwrap_or(N::Null),
                N::Long(timeout_ms.min(1000) as i64),
            ]),
        );
        self.call(&req)
    }
}

/// Keyword shorthand for facade use.
pub fn keyword(name: &str) -> Keyword {
    Keyword::from(name)
}

// Keep N reachable for facade conversions without a direct dep path.
#[doc(hidden)]
pub fn nippy_value(v: Value) -> Result<N> {
    N::try_from(&v).map_err(Error::from)
}

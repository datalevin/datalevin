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
pub mod message;
pub mod session;

pub use connection::Connection;
pub use error::{Error, ErrorKind, Result};
pub use frame::{Capabilities, WireOpts};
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
        }
    }
}

/// A connected client: owns one pool. Cheap to clone (the pool is
/// shared); `Send + Sync`.
#[derive(Clone)]
pub struct Client {
    pool: Arc<Pool>,
    config: ClientConfig,
}

impl Client {
    pub fn connect(config: ClientConfig) -> Result<Self> {
        config.wire.validate()?;
        let pool = Arc::new(Pool::new(
            config.addr.clone(),
            config.username.clone(),
            config.password.clone(),
            config.wire,
            config.timeout,
            config.pool_size,
        ));
        Ok(Self { pool, config })
    }

    pub fn close(&self) {
        self.pool.close();
    }

    /// Send one request with the session retry contract and return the
    /// raw response (Complete/Error/Reopen/Reconnect/...).
    pub fn request(&self, req: &Request) -> Result<Response> {
        let deadline = Instant::now() + self.config.timeout;
        self.pool.request(req, deadline)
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

    /// `values`-style KV read: `{:type :get-value ...}`.
    pub fn get_value(&self, db: &str, args: N) -> Result<Option<Value>> {
        let req = Request::new("get-value")
            .with("db-name", N::Text(db.to_string()))
            .with("args", args);
        match self.call(&req)? {
            Value::Nil => Ok(None),
            v => Ok(Some(v)),
        }
    }

    /// Server-side query: the single remote database is substituted by
    /// the `:remote-db-placeholder`, mirroring `query.clj only-remote-db`.
    /// Mixed/local inputs are refused by name until R5c.
    pub fn query(&self, query: &N, inputs: &[N]) -> Result<Value> {
        // Inputs are Nippy values; a database input would arrive as the
        // placeholder keyword from the facade layer. Any other
        // searchable source here means client-side execution is needed.
        if inputs
            .iter()
            .any(|i| !matches!(i, N::Keyword(k) if k.as_ref() == "remote-db-placeholder") && is_db_like(i))
        {
            return Err(Error::unsupported_feature(
                "client-side query execution (mixed/local inputs); arrives with R5c",
            ));
        }
        let req = Request::new("q")
            .with("args", N::Vector(vec![query.clone(), inputs_vec(inputs)]));
        self.call(&req)
    }

    /// Server-side pull for one entity ref.
    pub fn pull(&self, pattern: &N, entity: &N) -> Result<Value> {
        let req = Request::new("pull")
            .with("args", N::Vector(vec![pattern.clone(), entity.clone()]));
        self.call(&req)
    }

    /// Subscribe to database changes (long-poll `:db-changes`).
    pub fn listen_changes(&self, db: &str) -> Result<Value> {
        let req = Request::new("db-changes")
            .with("db-name", N::Text(db.to_string()))
            .writing(false);
        self.call(&req)
    }
}

fn inputs_vec(inputs: &[N]) -> N {
    N::Vector(inputs.to_vec())
}

fn is_db_like(value: &N) -> bool {
    // A database value on the wire is the placeholder keyword (facade
    // layer); anything map-shaped with a :db-name is treated as a
    // database reference a mixed query would need locally.
    matches!(value, N::Map(_))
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

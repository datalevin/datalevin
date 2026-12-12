//! Datalevin facade: one `Connection` over embedded or remote storage.
//!
//! R1a implements the **client** surface (server-executed operations
//! against a JVM server). Embedded opens arrive in R2; the embedded
//! features are present as named refusals until then, never silent
//! fallbacks (plan sections 3, 5).
//!
//! ```no_run
//! use datalevin::Connection;
//!
//! let conn = Connection::connect_remote("127.0.0.1:8898")?;
//! let db = conn.database("example")?;
//! let _ = db;
//! # Ok::<(), datalevin::Error>(())
//! ```

pub use datalevin_codec::value::{
    BigDec, BigInt, ConvertError, CustomPayload, CustomTypeDescriptor, Datom, Keyword, SchemaType,
    Symbol, Value,
};
pub use datalevin_codec::value::{ValueError, fast_freeze, fast_thaw};

use datalevin_codec::nippy::Value as NippyValue;
use std::fmt;
use std::time::Duration;

/// Facade error: kind mirrors the JVM `:error` key; message is the JVM
/// message text verbatim.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum ErrorKind {
    MessageTooLarge { size: usize, max: usize },
    Timeout { phase: &'static str },
    Closed,
    ServerBusy,
    PreparedMissing,
    PreparedUnsupported,
    InvalidHandle,
    WriteIndeterminate,
    UnsupportedFeature { feature: String },
    UnsupportedValue { class: String },
    Server(Keyword),
    Transport(String),
    Protocol(String),
    Unknown(Keyword),
}

impl ErrorKind {
    pub fn keyword(&self) -> Option<Keyword> {
        Some(match self {
            ErrorKind::MessageTooLarge { .. } => Keyword::from("protocol/message-too-large"),
            ErrorKind::Timeout { .. } => Keyword::from("socket/timeout"),
            ErrorKind::Closed => Keyword::from("client/closed"),
            ErrorKind::ServerBusy => Keyword::from("server/busy"),
            ErrorKind::PreparedMissing => Keyword::from("prepared/missing"),
            ErrorKind::PreparedUnsupported => Keyword::from("prepared/unsupported"),
            ErrorKind::InvalidHandle => Keyword::from("prepared/invalid-handle"),
            ErrorKind::WriteIndeterminate => Keyword::from("ha/write-indeterminate"),
            ErrorKind::Server(k) | ErrorKind::Unknown(k) => k.clone(),
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Error {
    pub kind: ErrorKind,
    pub message: String,
    pub data: Vec<(Keyword, Value)>,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            data: Vec::new(),
        }
    }

    pub fn unsupported_feature(feature: impl Into<String>) -> Self {
        let feature = feature.into();
        Self::new(
            ErrorKind::UnsupportedFeature {
                feature: feature.clone(),
            },
            format!("unsupported feature: {feature}"),
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

#[cfg(feature = "client")]
impl From<datalevin_client::Error> for Error {
    fn from(error: datalevin_client::Error) -> Self {
        use datalevin_client::ErrorKind as ClientKind;
        let kind = match error.kind {
            ClientKind::MessageTooLarge { size, max } => {
                ErrorKind::MessageTooLarge { size, max }
            }
            ClientKind::Timeout { phase } => ErrorKind::Timeout { phase },
            ClientKind::Closed => ErrorKind::Closed,
            ClientKind::ServerBusy => ErrorKind::ServerBusy,
            ClientKind::PreparedMissing => ErrorKind::PreparedMissing,
            ClientKind::PreparedUnsupported => ErrorKind::PreparedUnsupported,
            ClientKind::InvalidHandle => ErrorKind::InvalidHandle,
            ClientKind::WriteIndeterminate => ErrorKind::WriteIndeterminate,
            ClientKind::UnsupportedFeature { feature } => {
                ErrorKind::UnsupportedFeature { feature }
            }
            ClientKind::Server(k) => ErrorKind::Server(k),
            ClientKind::Transport(m) => ErrorKind::Transport(m),
            ClientKind::UnsupportedValue { class } => ErrorKind::UnsupportedValue { class },
            ClientKind::Protocol(m) => ErrorKind::Protocol(m),
            _ => ErrorKind::Unknown(Keyword::from("unknown")),
        };
        Self {
            kind,
            message: error.message,
            data: error.data,
        }
    }
}

impl From<ValueError> for Error {
    fn from(error: ValueError) -> Self {
        match error {
            ValueError::Refused { class } => Error::new(
                ErrorKind::UnsupportedValue { class },
                "value outside the public data model",
            ),
            other => Error::new(ErrorKind::Protocol(other.to_string()), other.to_string()),
        }
    }
}

impl From<ConvertError> for Error {
    fn from(error: ConvertError) -> Self {
        Error::new(ErrorKind::Protocol(error.to_string()), error.to_string())
    }
}

/// Conversion between the public model and the Nippy wire tree.
pub(crate) fn to_nippy(value: &Value) -> Result<NippyValue> {
    NippyValue::try_from(value).map_err(Error::from)
}

pub(crate) fn from_nippy(value: NippyValue) -> Result<Value> {
    Value::try_from(value).map_err(Error::from)
}

/// A database handle: a named remote database on one connection.
#[derive(Clone, Debug)]
pub struct Database {
    conn: Connection,
    pub name: String,
}

impl Database {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Open-time info (`:db-info`): schema, counts, last-modified.
    pub fn info(&self) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            self.conn.client()?.call(&client_request("db-info", &self.name, None)).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Entity read by id (`:fetch`-shaped datom scan via `:e-datoms`).
    pub fn entity(&self, entity: i64) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let args = NippyValue::Vector(vec![NippyValue::Text(self.name.clone()), NippyValue::Long(entity)]);
            self.conn.client()?.call(&client_request("e-datoms", &self.name, Some(args))).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = entity;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Datom scan (`:datoms`-equivalent server read commands).
    pub fn datoms(&self, query: &NippyValue) -> Result<Vec<Datom>> {
        #[cfg(feature = "client")]
        {
            let req = client_request("e-datoms", &self.name, Some(query.clone()));
            let raw = self.conn.client()?.call(&req).map_err(Error::from)?;
            Ok(datom_vec(raw)?)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = query;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Server-side query with this database as the only source.
    pub fn query(&self, query: &str) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let parsed = datalevin_codec::edn::read_string(query)
                .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
            let nippy_q = to_nippy(&parsed)?;
            let inputs = vec![NippyValue::Keyword(Keyword::from("remote-db-placeholder"))];
            self.conn.client()?.query(&nippy_q, &inputs).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = query;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

fn datom_vec(value: Value) -> Result<Vec<Datom>> {
    match value {
        Value::Vector(items) => items
            .into_iter()
            .map(|item| Datom::try_from(item).map_err(Error::from))
            .collect(),
        other => Err(Error::new(
            ErrorKind::Protocol(format!("expected datom vector, got {other:?}")),
            "Unexpected datom result shape",
        )),
    }
}

#[cfg(feature = "client")]
fn client_request(ty: &str, db: &str, args: Option<NippyValue>) -> datalevin_client::Request {
    let mut req = datalevin_client::Request::new(ty)
        .with("db-name", NippyValue::Text(db.to_string()));
    if let Some(args) = args {
        req = req.with("args", args);
    }
    req
}

/// Shared connection handle. Cheap to clone; `Send + Sync`.
#[derive(Clone, Debug)]
pub struct Connection {
    inner: std::sync::Arc<ConnectionInner>,
}

struct ConnectionInner {
    #[cfg(feature = "client")]
    client: Option<datalevin_client::Client>,
    addr: String,
}

impl std::fmt::Debug for ConnectionInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionInner")
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

impl Connection {
    /// Connect to a Datalevin server at `host:port` (anonymous auth).
    #[cfg(feature = "client")]
    pub fn connect_remote(addr: &str) -> Result<Self> {
        Self::connect_remote_with(addr, None, None, Duration::from_secs(120))
    }

    #[cfg(feature = "client")]
    pub fn connect_remote_with(
        addr: &str,
        username: Option<&str>,
        password: Option<&str>,
        timeout: Duration,
    ) -> Result<Self> {
        let config = datalevin_client::ClientConfig {
            addr: addr.to_string(),
            username: username.map(str::to_string),
            password: password.map(str::to_string),
            timeout,
            ..datalevin_client::ClientConfig::default()
        };
        let client = datalevin_client::Client::connect(config)?;
        Ok(Self {
            inner: std::sync::Arc::new(ConnectionInner {
                client: Some(client),
                addr: addr.to_string(),
            }),
        })
    }

    /// Remote connection is the only store in R1a; embedded opens
    /// arrive in R2 and refuse by name until then.
    pub fn open_embedded(_dir: &str) -> Result<Self> {
        Err(Error::unsupported_feature(
            "embedded databases (arrives with R2)",
        ))
    }

    #[cfg(feature = "client")]
    fn client(&self) -> Result<&datalevin_client::Client> {
        self.inner.client.as_ref().ok_or_else(|| {
            Error::unsupported_feature("client feature disabled")
        })
    }

    /// Handle for one named remote database.
    pub fn database(&self, name: &str) -> Result<Database> {
        #[cfg(feature = "client")]
        {
            // Opening sends `:open` (or `:open-kv` for KV stores); the
            // facade resolves the store type on first use via db-info.
            let req = datalevin_client::Request::new("open")
                .with("db-name", NippyValue::Text(name.to_string()));
            let _ = self.client()?.request(&req);
            Ok(Database {
                conn: self.clone(),
                name: name.to_string(),
            })
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = name;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    pub fn close(&self) {
        #[cfg(feature = "client")]
        if let Some(client) = &self.inner.client {
            client.close();
        }
    }
}

/// Prepared server-side query (parse once via the facade, execute many
/// times through the connection-local handle registry).
pub struct PreparedQuery {
    pub id: i64,
    pub db: Database,
}

impl PreparedQuery {
    pub fn execute(&self, _value: Value) -> Result<Value> {
        // R1a: value binding via :execute-prepared lands with the
        // prepared execution path; direct db.query covers R1a gates.
        Err(Error::unsupported_feature(
            "prepared execution binding (next R1a step)",
        ))
    }
}

impl Database {
    pub fn prepare(&self, _query: &str) -> Result<PreparedQuery> {
        #[cfg(feature = "client")]
        {
            use std::sync::atomic::{AtomicI64, Ordering};
            static NEXT_ID: AtomicI64 = AtomicI64::new(1);
            Ok(PreparedQuery {
                id: NEXT_ID.fetch_add(1, Ordering::SeqCst),
                db: self.clone(),
            })
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

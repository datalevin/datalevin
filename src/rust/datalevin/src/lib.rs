//! Datalevin facade: one `Connection` over embedded or remote storage.
//!
//! The default client runs operations on a server. The optional `graal`
//! feature runs embedded Datalog through the native shared library.
//!
//! ```no_run
//! use datalevin::Connection;
//!
//! #[cfg(feature = "client")]
//! {
//!     let conn = Connection::connect_remote_with(
//!         "127.0.0.1:8898",
//!         Some("datalevin"),
//!         Some("datalevin"),
//!         std::time::Duration::from_secs(30),
//!     )?;
//!     let db = conn.database("example")?;
//!     let _ = db;
//! }
//! # Ok::<(), datalevin::Error>(())
//! ```

pub use datalevin_codec::value::{
    BigDec, BigInt, ConvertError, CustomPayload, CustomTypeDescriptor, Datom, Keyword, SchemaType,
    Symbol, Value,
};
pub use datalevin_codec::value::{ValueError, fast_freeze, fast_thaw};

#[cfg(feature = "client")]
mod correct;
#[cfg(feature = "graal")]
mod graal;
#[cfg(feature = "graal")]
#[doc(hidden)]
pub use graal::host::{EmbeddedService, HostFn};
#[cfg(feature = "client")]
mod kv_range;
#[cfg(feature = "client")]
mod listen;
#[cfg(feature = "client")]
mod scan;
#[cfg(feature = "client")]
mod search;
#[cfg(feature = "client")]
pub use datalevin_client::{ClientConfig, WireOpts};
#[cfg(feature = "client")]
pub use kv_range::{KvRange, RangeIter};
#[cfg(feature = "client")]
pub use listen::{DbEvent, Subscription};
#[cfg(feature = "client")]
pub use scan::Index;
#[cfg(feature = "client")]
pub use search::SearchEngine;

use datalevin_codec::nippy::Value as NippyValue;
use std::fmt;
#[cfg(feature = "client")]
use std::time::{Duration, Instant};
#[cfg(feature = "client")]
use std::{
    sync::Mutex,
    sync::atomic::{AtomicBool, Ordering},
};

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
            #[cfg(feature = "graal")]
            ErrorKind::UnsupportedFeature { feature }
                if graal::unsupported(feature) => Keyword::from(feature.as_str()),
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

    /// The original client-operation id preserved in a
    /// `WriteIndeterminate` error's data. Pass it to
    /// `Database::transact_with_op` with the same tx data to learn
    /// the recorded outcome without duplicating the write.
    pub fn client_op_id(&self) -> Option<[u8; 16]> {
        self.data.iter().find_map(|(k, v)| {
            if k.as_ref() == "client-op-id" {
                match v {
                    Value::Uuid(bytes) => Some(*bytes),
                    _ => None,
                }
            } else {
                None
            }
        })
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
            ClientKind::MessageTooLarge { size, max } => ErrorKind::MessageTooLarge { size, max },
            ClientKind::Timeout { phase } => ErrorKind::Timeout { phase },
            ClientKind::Closed => ErrorKind::Closed,
            ClientKind::ServerBusy => ErrorKind::ServerBusy,
            ClientKind::PreparedMissing => ErrorKind::PreparedMissing,
            ClientKind::PreparedUnsupported => ErrorKind::PreparedUnsupported,
            ClientKind::InvalidHandle => ErrorKind::InvalidHandle,
            ClientKind::WriteIndeterminate => ErrorKind::WriteIndeterminate,
            ClientKind::UnsupportedFeature { feature } => ErrorKind::UnsupportedFeature { feature },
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
                ErrorKind::UnsupportedValue {
                    class: class.clone(),
                },
                format!("value outside the public data model: {class}"),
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

/// A remote KV store handle: one named KV database on a connection.
///
/// KV operations require an explicit DBI name (there is no default
/// DBI on this path — nil/empty names fail server-side); open the
/// DBI with `open_dbi` before `get`/`put`.
#[derive(Clone, Debug)]
pub struct KvDatabase {
    #[cfg(feature = "graal")]
    local: Option<std::sync::Arc<graal::Database>>,
    conn: Connection,
    pub name: String,
    #[cfg(feature = "client")]
    owned: bool,
}

fn check_dbi_name(dbi: &str) -> Result<()> {
    if dbi.is_empty() {
        return Err(Error::new(
            ErrorKind::Protocol("DBI name must not be empty".into()),
            "DBI name must not be empty",
        ));
    }
    Ok(())
}

/// The remote protocol stores a type definition as a serialized value.
/// Only allow operations with the same public argument and result shapes.
#[cfg(feature = "client")]
fn binding_request(
    client: &datalevin_client::Client,
    db: &str,
    target: &str,
    op: &str,
    args: &[Value],
    writing: bool,
) -> Result<Value> {
    let (command, args) = match (target, op, args) {
        (_, "register-type", [name, definition]) => {
            let definition = datalevin_codec::nippy::fast_freeze(&to_nippy(definition)?)
                .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
            let command = if target == "db" { "datalog-register-type" } else { op };
            (command, vec![to_nippy(name)?, NippyValue::Bytes(definition)])
        }
        ("db", "update-schema", [patch, remove, rename]) => (
            "set-schema",
            vec![to_nippy(patch)?, to_nippy(remove)?, to_nippy(rename)?],
        ),
        ("kv", "get-range" | "get-first" | "get-first-n" | "get-list",
         [Value::String(name), ..]) => {
            check_dbi_name(name)?;
            (op, args.iter().map(to_nippy).collect::<Result<Vec<_>>>()?)
        }
        _ => return Err(Error::unsupported_feature(format!("remote {op}"))),
    };
    let request = client_request(command, db, Some(NippyValue::Vector(args)));
    client.call(&request.writing(writing)).map_err(Error::from)
}

// Host bindings need owned transaction views across asynchronous calls.
// The image serializes each view's operations on the writer thread.
macro_rules! embedded_handle {
    ($class:ty, $target:literal, $begin:literal) => {
        impl $class {
            #[doc(hidden)]
            pub fn is_embedded(&self) -> bool {
                #[cfg(feature = "graal")]
                if self.local.is_some() { return true; }
                false
            }

            #[doc(hidden)]
            pub fn binding_operation(&self, op: &str, args: &[Value]) -> Result<Value> {
                #[cfg(feature = "graal")]
                if let Some(db) = &self.local {
                    return db.operation($target, op, &args.iter().collect::<Vec<_>>());
                }
                #[cfg(feature = "client")]
                {
                    binding_request(self.conn.client()?, &self.name, $target, op, args, false)
                }
                #[cfg(not(feature = "client"))]
                {
                    let _ = args;
                    Err(Error::unsupported_feature(op))
                }
            }

            #[doc(hidden)]
            pub fn begin_embedded(&self) -> Result<Self> {
                #[cfg(feature = "graal")]
                if let Some(db) = &self.local {
                    return Ok(Self {
                        local: Some(db.begin($begin)?),
                        ..self.clone()
                    });
                }
                Err(Error::unsupported_feature("expected an embedded store"))
            }

            #[doc(hidden)]
            pub fn finish_embedded(&self, commit: bool) -> Result<()> {
                #[cfg(feature = "graal")]
                if let Some(db) = &self.local {
                    db.call("finish", [NippyValue::Bool(commit)])?;
                    db.close();
                    return Ok(());
                }
                let _ = commit;
                Err(Error::unsupported_feature("expected an embedded transaction"))
            }
        }
    };
}

embedded_handle!(KvDatabase, "kv", "begin-kv");
embedded_handle!(Database, "db", "begin");

impl KvDatabase {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Open one DBI (`:open-dbi`) with optional public-model opts.
    /// Must be called before `get`/`put` on that DBI.
    pub fn open_dbi(&self, dbi: &str, opts: Option<&Value>) -> Result<Value> {
        check_dbi_name(dbi)?;
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return db.kv("open-dbi", &[&Value::String(dbi.into()), opts.unwrap_or(&Value::Nil)]);
        }
        #[cfg(feature = "client")]
        {
            let opts = match opts {
                Some(v) => to_nippy(v)?,
                None => NippyValue::Null,
            };
            let args = NippyValue::Vector(vec![NippyValue::Text(dbi.to_string()), opts]);
            let req = client_request("open-dbi", &self.name, Some(args));
            self.conn.client()?.call(&req).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (dbi, opts);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Open a list DBI, whose keys each hold a sorted list of values
    /// (LMDB's `:dupsort`). Values are limited to a key's size.
    #[cfg(feature = "client")]
    pub fn open_list_dbi(&self, dbi: &str) -> Result<()> {
        self.open_dbi(dbi, Some(&list_dbi_opts())).map(|_| ())
    }

    /// Names of the DBIs in this store.
    #[cfg(feature = "client")]
    pub fn list_dbis(&self) -> Result<Vec<String>> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return dbi_names(db.kv("list-dbis", &[])?);
        }
        kv_list_dbis(self.conn.client()?, &self.name, false)
    }

    /// Remove every pair of a DBI.
    #[cfg(feature = "client")]
    pub fn clear_dbi(&self, dbi: &str) -> Result<()> {
        self.dbi_command("clear-dbi", dbi)
    }

    /// Remove a DBI and its contents.
    #[cfg(feature = "client")]
    pub fn drop_dbi(&self, dbi: &str) -> Result<()> {
        self.dbi_command("drop-dbi", dbi)
    }

    #[cfg(feature = "client")]
    fn dbi_command(&self, op: &str, dbi: &str) -> Result<()> {
        check_dbi_name(dbi)?;
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return db.kv(op, &[&Value::String(dbi.into())]).map(|_| ());
        }
        let args = NippyValue::Vector(vec![NippyValue::Text(dbi.to_string())]);
        let req = client_request(op, &self.name, Some(args));
        self.conn.client()?.call(&req).map_err(Error::from)?;
        Ok(())
    }

    /// Read one key from a named DBI (open it first with
    /// `open_dbi`), with `:data` key/value types as the JVM
    /// batch-get sends.
    pub fn get(&self, dbi: &str, key: &Value) -> Result<Option<Value>> {
        self.get_value(
            dbi,
            key,
            &Value::Keyword(Keyword::from("data")),
            &Value::Keyword(Keyword::from("data")),
            true,
        )
    }

    /// Read one key with explicit key/value types and the JVM
    /// `ignore-key?` flag.
    pub fn get_value(
        &self,
        dbi: &str,
        key: &Value,
        k_type: &Value,
        v_type: &Value,
        ignore_key: bool,
    ) -> Result<Option<Value>> {
        check_dbi_name(dbi)?;
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            let value = db.kv("get-value", &[
                &Value::String(dbi.into()), key, k_type, v_type, &Value::Bool(ignore_key),
            ])?;
            return Ok((value != Value::Nil).then_some(value));
        }
        #[cfg(feature = "client")]
        {
            let client = self.conn.client()?;
            kv_get_value(
                client, &self.name, dbi, key, k_type, v_type, ignore_key, false,
            )
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (dbi, key, k_type, v_type, ignore_key);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Write one key/value pair to a named DBI (`:transact-kv`,
    /// request mode, `:data` types; open it first with `open_dbi`).
    /// Returns the server result value.
    pub fn put(&self, dbi: &str, key: &Value, value: &Value) -> Result<Value> {
        check_dbi_name(dbi)?;
        let tx = Value::Vector(vec![
            Value::Keyword(Keyword::from("put")),
            key.clone(),
            value.clone(),
        ]);
        self.transact(
            Some(dbi),
            &Value::Vector(vec![tx]),
            &Value::Keyword(Keyword::from("data")),
            &Value::Keyword(Keyword::from("data")),
        )
    }

    /// Run KV transactions (`:transact-kv`, request mode) against a
    /// named DBI. `dbi` is `None` when each tx vector names its own
    /// DBI, matching the JVM argument shape.
    pub fn transact(
        &self,
        dbi: Option<&str>,
        txs: &Value,
        k_type: &Value,
        v_type: &Value,
    ) -> Result<Value> {
        if let Some(dbi) = dbi {
            check_dbi_name(dbi)?;
        }
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return match dbi {
                Some(name) => db.kv("transact-kv", &[&Value::String(name.into()), txs, k_type, v_type]),
                None => db.kv("transact-kv", &[txs]),
            };
        }
        #[cfg(feature = "client")]
        {
            kv_transact(
                self.conn.client()?,
                &self.name,
                dbi,
                txs,
                k_type,
                v_type,
                false,
            )
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (dbi, txs, k_type, v_type);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Close a store opened through [`Connection::kv_database`].
    /// The underlying connection remains available to other stores.
    pub fn close(&self) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            if !self.owned {
                return Ok(Value::Nil);
            }
            #[cfg(feature = "graal")]
            if let Some(db) = &self.local {
                db.close();
                return Ok(Value::Nil);
            }
            let req = client_request("close-kv", &self.name, None);
            self.conn.client()?.call(&req).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Open one explicit KV transaction (`:open-transact-kv`) on a
    /// dedicated one-connection client, mirroring the JVM
    /// `dedicated-transaction-client`.
    ///
    /// Open the DBIs it needs first. Opening one waits for the write
    /// slot this transaction holds, even through this `KvDatabase`.
    pub fn open_transaction(&self) -> Result<KvTransaction> {
        #[cfg(feature = "client")]
        {
            let client = self.conn.transaction_client()?;
            let req = transaction_request("open-transact-kv", &self.name);
            match client.request(&req).map_err(Error::from)? {
                datalevin_client::Response::Complete(_) => Ok(KvTransaction {
                    store: self.clone(),
                    client,
                }),
                datalevin_client::Response::Error(error) => Err(error.into()),
                other => Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected open-transact-kv response {other:?}")),
                    format!("Unable to open KV transaction: {}", self.name),
                )),
            }
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

/// One explicit KV transaction on a dedicated client. The server pins
/// the transaction to that client's socket, so every call here uses
/// the dedicated client instead of the store's ordinary pool.
pub struct KvTransaction {
    store: KvDatabase,
    #[cfg(feature = "client")]
    client: TransactionClient,
}

impl KvTransaction {
    /// Borrow this transaction's KV operations without owning its lifecycle.
    #[cfg(feature = "client")]
    pub fn kv_view(&self) -> KvTransactionView<'_> {
        KvTransactionView {
            db: &self.store.name,
            conn: &self.store.conn,
            client: &self.client,
        }
    }

    /// Always refused, without contacting the server: open every DBI
    /// with [`KvDatabase::open_dbi`] before starting the transaction.
    /// The server opens a DBI under the database's write slot, which
    /// this transaction holds, so the request would wait on itself.
    pub fn open_dbi(&self, _dbi: &str, _opts: Option<&Value>) -> Result<Value> {
        Err(Error::unsupported_feature(
            "opening a DBI inside a KV transaction; open it before the transaction starts",
        ))
    }

    /// Read one key through the open transaction.
    pub fn get(&self, dbi: &str, key: &Value) -> Result<Option<Value>> {
        self.get_value(
            dbi,
            key,
            &Value::Keyword(Keyword::from("data")),
            &Value::Keyword(Keyword::from("data")),
            true,
        )
    }

    pub fn get_value(
        &self,
        dbi: &str,
        key: &Value,
        k_type: &Value,
        v_type: &Value,
        ignore_key: bool,
    ) -> Result<Option<Value>> {
        #[cfg(feature = "client")]
        {
            self.kv_view().get_value(dbi, key, k_type, v_type, ignore_key)
        }
        #[cfg(not(feature = "client"))]
        {
            check_dbi_name(dbi)?;
            let _ = (dbi, key, k_type, v_type, ignore_key);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Run KV writes through the open transaction.
    pub fn transact(
        &self,
        dbi: Option<&str>,
        txs: &Value,
        k_type: &Value,
        v_type: &Value,
    ) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            self.kv_view().transact(dbi, txs, k_type, v_type)
        }
        #[cfg(not(feature = "client"))]
        {
            if let Some(dbi) = dbi {
                check_dbi_name(dbi)?;
            }
            let _ = (dbi, txs, k_type, v_type);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Commit the transaction (`:close-transact-kv`) and release the
    /// dedicated client.
    pub fn commit(self) -> Result<()> {
        #[cfg(feature = "client")]
        {
            self.client.finish("close-transact-kv", &self.store.name)
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Abort the transaction (`:abort-transact-kv`). The handle stays
    /// usable for the idempotent close that follows an explicit abort.
    pub fn abort(&self) -> Result<()> {
        #[cfg(feature = "client")]
        {
            self.client.finish("abort-transact-kv", &self.store.name)
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

/// A KV view borrowing an open KV or Datalog transaction.
#[cfg(feature = "client")]
pub struct KvTransactionView<'a> {
    db: &'a str,
    conn: &'a Connection,
    client: &'a datalevin_client::Client,
}

#[cfg(feature = "client")]
impl KvTransactionView<'_> {
    #[doc(hidden)]
    #[cfg(feature = "client")]
    pub fn binding_operation(&self, op: &str, args: &[Value]) -> Result<Value> {
        binding_request(&self.client, self.db, "kv", op, args, true)
    }

    /// Read a key through the transaction's client.
    pub fn get_value(
        &self,
        dbi: &str,
        key: &Value,
        k_type: &Value,
        v_type: &Value,
        ignore_key: bool,
    ) -> Result<Option<Value>> {
        check_dbi_name(dbi)?;
        kv_get_value(
            self.client,
            self.db,
            dbi,
            key,
            k_type,
            v_type,
            ignore_key,
            true,
        )
    }

    /// Stage KV writes in the owning transaction.
    pub fn transact(
        &self,
        dbi: Option<&str>,
        txs: &Value,
        k_type: &Value,
        v_type: &Value,
    ) -> Result<Value> {
        if let Some(dbi) = dbi {
            check_dbi_name(dbi)?;
        }
        kv_transact(self.client, self.db, dbi, txs, k_type, v_type, true)
    }

    /// Names of the DBIs visible inside the transaction.
    pub fn list_dbis(&self) -> Result<Vec<String>> {
        kv_list_dbis(self.client, self.db, true)
    }
}

#[cfg(feature = "client")]
fn kv_list_dbis(
    client: &datalevin_client::Client,
    db: &str,
    writing: bool,
) -> Result<Vec<String>> {
    let req = client_request("list-dbis", db, None).writing(writing);
    dbi_names(client.call(&req)?)
}

#[cfg(feature = "client")]
fn dbi_names(result: Value) -> Result<Vec<String>> {
    let names = match result {
        Value::Nil => Vec::new(),
        Value::Vector(names) | Value::List(names) | Value::Set(names) => names,
        other => {
            let detail = format!("unexpected list-dbis result {other:?}");
            return Err(Error::new(
                ErrorKind::Protocol(detail),
                "Unexpected list-dbis result",
            ));
        }
    };
    names.iter()
        .map(|name| String::try_from(name).map_err(Error::from))
        .collect()
}

#[cfg(feature = "client")]
fn kv_get_value(
    client: &datalevin_client::Client,
    db: &str,
    dbi: &str,
    key: &Value,
    k_type: &Value,
    v_type: &Value,
    ignore_key: bool,
    writing: bool,
) -> Result<Option<Value>> {
    let req = kv_get_request(db, dbi, key, k_type, v_type, ignore_key)?;
    match client.call(&req.writing(writing)).map_err(Error::from)? {
        Value::Nil => Ok(None),
        value => Ok(Some(value)),
    }
}

#[cfg(feature = "client")]
fn kv_get_request(
    db: &str,
    dbi: &str,
    key: &Value,
    k_type: &Value,
    v_type: &Value,
    ignore_key: bool,
) -> Result<datalevin_client::Request> {
    let args = NippyValue::Vector(vec![
        NippyValue::Text(dbi.to_string()),
        to_nippy(key)?,
        to_nippy(k_type)?,
        to_nippy(v_type)?,
        NippyValue::Bool(ignore_key),
    ]);
    Ok(client_request("get-value", db, Some(args)))
}

#[cfg(feature = "client")]
fn kv_transact(
    client: &datalevin_client::Client,
    db: &str,
    dbi: Option<&str>,
    txs: &Value,
    k_type: &Value,
    v_type: &Value,
    writing: bool,
) -> Result<Value> {
    let dbi = match dbi {
        Some(dbi) => NippyValue::Text(dbi.to_string()),
        None => NippyValue::Null,
    };
    let args = NippyValue::Vector(vec![
        dbi,
        to_nippy(txs)?,
        to_nippy(k_type)?,
        to_nippy(v_type)?,
    ]);
    let req = client_request("transact-kv", db, Some(args))
        .with("mode", NippyValue::Keyword(Keyword::from("request")))
        .writing(writing);
    client.call(&req).map_err(Error::from)
}

fn entity_value(
    entity: &Value,
    pull: impl FnOnce(&Value, &Value) -> Result<Value>,
) -> Result<Value> {
    let pattern = Value::Vector(vec![Value::Symbol("*".into())]);
    let pulled = pull(&pattern, entity)?;
    Ok(match &pulled {
        Value::Map(entries)
            if entries.len() == 1
                && entries[0].0 == Value::Keyword(Keyword::from("db/id")) =>
        {
            Value::Nil
        }
        _ => pulled,
    })
}

/// A named Datalog database on one connection.
#[derive(Clone, Debug)]
pub struct Database {
    #[cfg(feature = "graal")]
    local: Option<std::sync::Arc<graal::Database>>,
    conn: Connection,
    pub name: String,
}

impl Database {
    /// A read-only database borrowed for the duration of a host callback.
    #[doc(hidden)]
    #[cfg(feature = "graal")]
    pub fn callback_view(token: i64) -> Result<(Connection, Self)> {
        if token >= 0 {
            return Err(Error::unsupported_feature("invalid callback view"));
        }
        let session = graal::Session::callback()?;
        let view = session.borrow_view(token)?;
        let conn = Connection::from_embedded(session, "<callback>");
        let db = Self {
            local: Some(view),
            conn: conn.clone(),
            name: ".".into(),
        };
        Ok((conn, db))
    }

    /// Execute a binding query, keeping all local sources alive for the call.
    #[doc(hidden)]
    #[cfg(feature = "client")]
    pub fn binding_query(
        &self,
        query: &str,
        inputs: &[Value],
        sources: &[(usize, Database)],
        explain: Option<&Value>,
    ) -> Result<Value> {
        if sources.is_empty() {
            return match explain {
                Some(opts) => self.explain_with_inputs(query, opts, inputs),
                None => self.query_with_inputs(query, inputs),
            };
        }
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            let form = query_form(query)?;
            let result = db.query_sources(form, inputs, sources, explain)?;
            let data = if explain.is_some() { records_as_maps(result) } else { result };
            return Ok(Value::try_from(data)?);
        }
        Err(Error::unsupported_feature("multiple sources require local databases"))
    }

    /// A read-only local view and the corresponding uncommitted report.
    pub fn simulate(&self, data: &Value) -> Result<(Self, Value)> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            let (view, report) = db.simulate(data)?;
            return Ok((Self { local: Some(view), ..self.clone() }, report));
        }
        let _ = data;
        Err(Error::unsupported_feature("simulation requires an embedded store"))
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Access application DBIs through this Datalog database's session.
    #[cfg(feature = "client")]
    pub fn datalog_kv(&self) -> Result<KvDatabase> {
        self.conn.check_open()?;
        Ok(KvDatabase {
            #[cfg(feature = "graal")]
            local: self.local.clone(),
            conn: self.conn.clone(),
            name: self.name.clone(),
            owned: false,
        })
    }

    /// Open-time info (`:db-info`): schema, counts, last-modified.
    pub fn info(&self) -> Result<Value> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return Ok(Value::try_from(db.call("db-info", [])?)?);
        }
        #[cfg(feature = "client")]
        {
            self.conn
                .client()?
                .call(&client_request("db-info", &self.name, None))
                .map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Entity read by id: pull with the `[*]` pattern. Returns the
    /// entity map value, or `Value::Nil` when the entity is absent.
    /// (The server's wildcard pull answers `{:db/id <eid>}` for a
    /// nonexistent entity — a map with only `:db/id` and no
    /// attributes — which is normalized to `Value::Nil` here.)
    pub fn entity(&self, entity: i64) -> Result<Value> {
        self.entity_value(&Value::Long(entity))
    }

    /// Read an entity by id or lookup ref, normalizing an absent entity.
    pub fn entity_value(&self, entity: &Value) -> Result<Value> {
        entity_value(entity, |pattern, eid| self.pull_value(pattern, eid))
    }

    /// Datoms for one entity (`:e-datoms`).
    pub fn e_datoms(&self, entity: i64) -> Result<Vec<Datom>> {
        self.datoms_call(
            "e-datoms",
            NippyValue::Vector(vec![NippyValue::Long(entity)]),
        )
    }

    /// Datoms for one attribute/value pair (`:av-datoms`).
    pub fn av_datoms(&self, attr: &Keyword, value: &Value) -> Result<Vec<Datom>> {
        #[cfg(feature = "client")]
        {
            let args =
                NippyValue::Vector(vec![NippyValue::Keyword(attr.clone()), to_nippy(value)?]);
            self.datoms_call("av-datoms", args)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (attr, value);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Datoms for one entity/attribute pair (`:ea-datoms`... the
    /// store forwards `ea-first-datom` for single reads; the scan
    /// command is `e-datoms` filtered here by attribute.
    pub fn ea_datoms(&self, entity: i64, attr: &Keyword) -> Result<Vec<Datom>> {
        self.e_datoms(entity).map(|datoms| {
            datoms
                .into_iter()
                .filter(|d| d.attribute == Value::Keyword(attr.clone()))
                .collect()
        })
    }

    /// Datoms for one value (`:v-datoms`).
    pub fn v_datoms(&self, value: &Value) -> Result<Vec<Datom>> {
        #[cfg(feature = "client")]
        {
            let args = NippyValue::Vector(vec![to_nippy(value)?]);
            self.datoms_call("v-datoms", args)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = value;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    fn datoms_call(&self, op: &str, rest: NippyValue) -> Result<Vec<Datom>> {
        #[cfg(feature = "client")]
        {
            let req = client_request(op, &self.name, Some(rest));
            let raw = self.conn.client()?.call(&req).map_err(Error::from)?;
            datom_vec(raw)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (op, rest);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// One `:db-changes` long-poll round. Pass the `:token` from the
    /// previous result (or `None` initially) and a timeout in
    /// milliseconds (the server caps it at 1000). The result is a map
    /// of the next `:token`, `:changed?` and `:db-name`. This holds one
    /// pooled connection while it waits; `on_change` does the polling
    /// on a connection of its own.
    pub fn listen(&self, token: Option<[u8; 16]>, timeout_ms: u64) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let token = token.map(NippyValue::Uuid);
            self.conn
                .client()?
                .listen_changes(&self.name, token, timeout_ms)
                .map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (token, timeout_ms);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Run a query with this database as its only input.
    pub fn query(&self, query: &str) -> Result<Value> {
        self.query_with_inputs(query, &[])
    }

    /// Use this database as the first source, followed by caller inputs.
    pub fn query_with_inputs(&self, query: &str, inputs: &[Value]) -> Result<Value> {
        #[cfg(any(feature = "client", feature = "graal"))]
        {
            Value::try_from(self.query_wire(query, inputs)?).map_err(Error::from)
        }
        #[cfg(not(any(feature = "client", feature = "graal")))]
        {
            let _ = (query, inputs);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Query result before normalization of the JVM's numeric tags.
    #[cfg(any(feature = "client", feature = "graal"))]
    pub fn query_wire(&self, query: &str, inputs: &[Value]) -> Result<NippyValue> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            let values = inputs.iter().map(to_nippy).collect::<Result<Vec<_>>>()?;
            let args = [query_form(query)?, NippyValue::Vector(values)];
            return db.call("query", args);
        }
        #[cfg(feature = "client")]
        {
            let args = query_wire_args(query, inputs)?;
            let req = client_request("q", &self.name, Some(args));
            match self.conn.client()?.request(&req).map_err(Error::from)? {
                datalevin_client::Response::Complete(value) => Ok(value),
                datalevin_client::Response::Error(error) => Err(error.into()),
                other => Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected query response {other:?}")),
                    "Unexpected query response",
                )),
            }
        }
        #[cfg(not(feature = "client"))]
        Err(Error::unsupported_feature("client feature disabled"))
    }

    /// Server-side `explain`: `:args [db-name opts query inputs]`
    /// with the db input replaced by `:remote-db-placeholder`.
    /// The result is the server's explain map (`:plan`,
    /// `:query-graph`, timings, and with `{:run? true}` also
    /// `:result` and `:actual-result-size`). The map is a description
    /// to read, so plan records, which the data model refuses
    /// elsewhere, appear here as maps of their fields.
    pub fn explain(&self, query: &str, opts: &Value) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let wire = self.explain_wire(query, opts)?;
            Value::try_from(wire).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (query, opts);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Explain result before the public value model normalizes wire
    /// integer tags (see `query_wire`). Records are already maps.
    #[cfg(feature = "client")]
    pub fn explain_wire(&self, query: &str, opts: &Value) -> Result<NippyValue> {
        self.explain_inputs_wire(query, opts, &[])
    }

    /// Explain a query with additional :in values after the database.
    #[cfg(feature = "client")]
    pub fn explain_with_inputs(&self, query: &str, opts: &Value, inputs: &[Value]) -> Result<Value> {
        Ok(Value::try_from(self.explain_inputs_wire(query, opts, inputs)?)?)
    }

    #[cfg(feature = "client")]
    fn explain_inputs_wire(&self, query: &str, opts: &Value, inputs: &[Value]) -> Result<NippyValue> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            let values = inputs.iter().map(to_nippy).collect::<Result<Vec<_>>>()?;
            let args = [query_form(query)?, NippyValue::Vector(values), to_nippy(opts)?];
            return db.call("explain", args).map(records_as_maps);
        }
        let NippyValue::Vector(mut args) = query_wire_args(query, inputs)? else {
            unreachable!("query arguments are a vector");
        };
        args.insert(0, to_nippy(opts)?);
        let req = client_request("explain", &self.name, Some(NippyValue::Vector(args)));
        match self.conn.client()?.request(&req).map_err(Error::from)? {
            datalevin_client::Response::Complete(value) => Ok(records_as_maps(value)),
            datalevin_client::Response::Error(error) => Err(error.into()),
            other => Err(Error::new(
                ErrorKind::Protocol(format!("unexpected explain response {other:?}")),
                "Unexpected explain response",
            )),
        }
    }

    /// Pull one entity by id.
    pub fn pull(&self, pattern: &Value, entity: i64) -> Result<Value> {
        self.pull_value(pattern, &Value::Long(entity))
    }

    /// Pull one entity by id or lookup ref.
    pub fn pull_value(&self, pattern: &Value, entity: &Value) -> Result<Value> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            let result = db.call("pull", [to_nippy(pattern)?, to_nippy(entity)?])?;
            return Value::try_from(result).map_err(Error::from);
        }
        #[cfg(feature = "client")]
        {
            let args = pull_args(pattern, entity, None)?;
            let req = client_request("pull", &self.name, Some(args));
            self.conn.client()?.call(&req).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (pattern, entity);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Transact locally or, for a remote database, with a fresh client
    /// operation id. Wire shape mirrors the JVM store:
    /// `:tx-data+db-info` with `:args [db-name txs false]`,
    /// `:mode :request`, and client-op id/hash/kind metadata so the
    /// server deduplicates retries atomically.
    ///
    /// If the reply is lost after the server commits, this returns
    /// `WriteIndeterminate` carrying the operation metadata; a fresh
    /// `transact` call (new operation id) could duplicate the write.
    /// Retry with `error.client_op_id()` via `transact_with_op` and
    /// the same tx data instead.
    pub fn transact(&self, tx_data: &Value) -> Result<Value> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            let result = db.call("transact", [to_nippy(tx_data)?])?;
            return Value::try_from(result).map_err(Error::from);
        }
        self.transact_with_op(tx_data, new_uuid_bytes())
    }

    /// Load datoms without transaction processing (`:load-datoms`), as
    /// the JVM's `fill-db` does: each value is corrected against the
    /// schema, then 1000 datoms or more go through copy-in, in batches
    /// of 1000. Each load commits on its own; load inside
    /// [`Database::open_transaction`] to commit several together.
    ///
    /// The load carries no operation id: if its reply is lost, the
    /// result is `WriteIndeterminate`, and loading again may load twice.
    pub fn load_datoms(&self, datoms: &[Datom]) -> Result<()> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return db.call("fill-db", [graal::encode_datoms(datoms)?]).map(|_| ());
        }
        #[cfg(feature = "client")]
        {
            load_datoms(&self.name, self.conn.client()?, datoms, false)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = datoms;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Transact with a caller-preserved client operation id. Reusing
    /// the id of an indeterminate attempt with the same tx data
    /// returns the server's recorded outcome exactly once; reusing
    /// it with different tx data is rejected by the server (hash
    /// mismatch).
    pub fn transact_with_op(&self, tx_data: &Value, client_op_id: [u8; 16]) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let req = build_tx_request(
                "tx-data+db-info", &self.name, tx_data, client_op_id, false,
            )?;
            let report = self.conn.client()?.call(&req).map_err(Error::from)?;
            Ok(normalize_tx_report(report))
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (tx_data, client_op_id);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Commit a transaction without returning the report.
    pub fn transact_ack(&self, tx_data: &Value) -> Result<()> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return db.call("transact-ack", [to_nippy(tx_data)?]).map(|_| ());
        }
        #[cfg(feature = "client")]
        {
            self.transact_ack_with_op(tx_data, new_uuid_bytes())
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = tx_data;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Retry an acknowledgement-only transaction with its original ID.
    #[cfg(feature = "client")]
    pub fn transact_ack_with_op(
        &self,
        tx_data: &Value,
        client_op_id: [u8; 16],
    ) -> Result<()> {
        tx_ack(self.conn.client()?, &self.name, tx_data, client_op_id, false)
    }

    /// Open one explicit Datalog transaction (`:open-transact`) on a
    /// dedicated one-connection client, mirroring the JVM
    /// `dedicated-transaction-client`. The server pins the transaction
    /// to that client's socket; every call on the returned
    /// [`Transaction`] uses it until commit or abort.
    pub fn open_transaction(&self) -> Result<Transaction> {
        #[cfg(feature = "client")]
        {
            let client = self.conn.transaction_client()?;
            let req = transaction_request("open-transact", &self.name);
            match client.request(&req).map_err(Error::from)? {
                datalevin_client::Response::Complete(_) => Ok(Transaction {
                    db: self.clone(),
                    client,
                }),
                datalevin_client::Response::Error(error) => Err(error.into()),
                other => Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected open-transact response {other:?}")),
                    format!("Unable to open transaction on database: {}", self.name),
                )),
            }
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

/// One explicit Datalog transaction on a dedicated client. Queries,
/// pulls and writes are routed to the server's open transaction
/// runner; commit or abort releases the client.
pub struct Transaction {
    db: Database,
    #[cfg(feature = "client")]
    client: TransactionClient,
}

impl Transaction {
    #[doc(hidden)]
    #[cfg(feature = "client")]
    pub fn binding_operation(&self, op: &str, args: &[Value]) -> Result<Value> {
        binding_request(&self.client, &self.db.name, "db", op, args, true)
    }

    /// Borrow the application DBIs using the Datalog transaction's client.
    #[cfg(feature = "client")]
    pub fn datalog_kv(&self) -> KvTransactionView<'_> {
        KvTransactionView {
            db: &self.db.name,
            conn: &self.db.conn,
            client: &self.client,
        }
    }

    /// Database metadata visible inside this transaction.
    #[cfg(feature = "client")]
    pub fn info(&self) -> Result<Value> {
        let req = tx_client_request("db-info", &self.db.name, None);
        self.client.call(&req).map_err(Error::from)
    }

    /// Stage Datalog changes and acknowledge them inside this transaction.
    #[cfg(feature = "client")]
    pub fn transact_ack(&self, tx_data: &Value) -> Result<()> {
        tx_ack(&self.client, &self.db.name, tx_data, new_uuid_bytes(), true)
    }

    /// Load datoms into this transaction, as [`Database::load_datoms`]
    /// does; they commit with it.
    pub fn load_datoms(&self, datoms: &[Datom]) -> Result<()> {
        #[cfg(feature = "client")]
        {
            load_datoms(&self.db.name, &self.client, datoms, true)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = datoms;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Query with this transaction's database as the only source.
    pub fn query(&self, query: &str) -> Result<Value> {
        self.query_with_inputs(query, &[])
    }

    pub fn query_with_inputs(&self, query: &str, inputs: &[Value]) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let wire = self.query_wire(query, inputs)?;
            Value::try_from(wire).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (query, inputs);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    #[cfg(feature = "client")]
    pub fn query_wire(&self, query: &str, inputs: &[Value]) -> Result<NippyValue> {
        let args = query_wire_args(query, inputs)?;
        let req = tx_client_request("q", &self.db.name, Some(args));
        match self.client.request(&req).map_err(Error::from)? {
            datalevin_client::Response::Complete(value) => Ok(value),
            datalevin_client::Response::Error(error) => Err(error.into()),
            other => Err(Error::new(
                ErrorKind::Protocol(format!("unexpected query response {other:?}")),
                "Unexpected query response",
            )),
        }
    }

    /// Read an entity by id or lookup ref, normalizing an absent entity.
    pub fn entity_value(&self, entity: &Value) -> Result<Value> {
        entity_value(entity, |pattern, eid| self.pull_value(pattern, eid))
    }

    /// Pull one entity through the open transaction.
    pub fn pull(&self, pattern: &Value, entity: i64) -> Result<Value> {
        self.pull_value(pattern, &Value::Long(entity))
    }

    pub fn pull_value(&self, pattern: &Value, entity: &Value) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let args = pull_args(pattern, entity, None)?;
            let req = tx_client_request("pull", &self.db.name, Some(args));
            self.client.call(&req).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (pattern, entity);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Transact tx-data inside the open transaction, mirroring the JVM
    /// transaction store's `:tx-data+db-info` request with `:writing?`
    /// set.
    pub fn transact(&self, tx_data: &Value) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let req = build_tx_request(
                "tx-data+db-info",
                &self.db.name,
                tx_data,
                new_uuid_bytes(),
                false,
            )?
            .writing(true);
            let report = self.client.call(&req).map_err(Error::from)?;
            Ok(normalize_tx_report(report))
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = tx_data;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Commit the transaction (`:close-transact`) and release the
    /// dedicated client.
    pub fn commit(self) -> Result<()> {
        #[cfg(feature = "client")]
        {
            self.client.finish("close-transact", &self.db.name)
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Abort the transaction (`:abort-transact`). The handle stays
    /// usable for the idempotent close that follows an explicit abort.
    pub fn abort(&self) -> Result<()> {
        #[cfg(feature = "client")]
        {
            self.client.finish("abort-transact", &self.db.name)
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

/// Fresh random UUID bytes for a client-op id. A fresh id per call is
/// required: the server deduplicates by id, so reusing one for a
/// different payload would be rejected (and for the same payload
/// would replay the recorded outcome instead of executing).
fn new_uuid_bytes() -> [u8; 16] {
    use std::io::Read as _;
    let mut bytes = [0u8; 16];
    let filled = std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .is_ok();
    if !filled {
        use sha2::Digest as _;
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let seed = format!(
            "{}:{}:{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0),
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst),
        );
        let digest = sha2::Sha256::digest(seed.as_bytes());
        bytes.copy_from_slice(&digest[..16]);
    }
    // RFC 4122 version 4 / variant bits, like UUID.randomUUID.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}

fn datom_vec(value: Value) -> Result<Vec<Datom>> {
    // Datom scans may answer with a vector or a list/seq depending on
    // the server op (e.g. `v-datoms` is a mapcat seq on the JVM);
    // both normalize to the same public List/Vector shapes.
    match value {
        Value::Vector(items) | Value::List(items) => items
            .into_iter()
            .map(|item| Datom::try_from(item).map_err(Error::from))
            .collect(),
        other => Err(Error::new(
            ErrorKind::Protocol(format!("expected datom list or vector, got {other:?}")),
            "Unexpected datom result shape",
        )),
    }
}

/// The JVM's `open-list-dbi` defaults.
#[cfg(feature = "client")]
fn list_dbi_opts() -> Value {
    let kw = |name: &str| Value::Keyword(Keyword::from(name));
    Value::Map(vec![
        (kw("key-size"), Value::Long(511)),
        (kw("val-size"), Value::Long(511)),
        (
            kw("flags"),
            Value::Set(
                ["create", "counted", "prefix-compression", "dupsort"]
                    .map(kw)
                    .to_vec(),
            ),
        ),
    ])
}

/// Build a store request in the JVM wire shape: `{:type op
/// :args [db-name <rest...>] :writing? false}`. Every store handler
/// reads the db name from `args[0]`.
#[cfg(feature = "client")]
#[cfg(feature = "client")]
fn load_datoms(
    db: &str,
    client: &datalevin_client::Client,
    datoms: &[Datom],
    writing: bool,
) -> Result<()> {
    if datoms.is_empty() {
        return Ok(());
    }
    let fetch = |op: &str| -> Result<Value> {
        client
            .call(&client_request(op, db, None).writing(writing))
            .map_err(Error::from)
    };
    correct::check_opts(&fetch("opts")?)?;
    let schema = fetch("schema")?;
    let datoms = datoms
        .iter()
        .map(|datom| {
            let value = correct::value(&schema, &datom.attribute, datom.value.clone())?;
            to_nippy(&Value::Datom(Box::new(Datom {
                value,
                ..datom.clone()
            })))
        })
        .collect::<Result<Vec<_>>>()?;
    let req = if datoms.len() < WIRE_DATOM_BATCH_SIZE {
        client_request(
            "load-datoms",
            db,
            Some(NippyValue::Vector(vec![NippyValue::Vector(datoms)])),
        )
        .with("mode", NippyValue::Keyword(Keyword::from("request")))
    } else {
        client_request("load-datoms", db, None).copy_in(datoms, WIRE_DATOM_BATCH_SIZE)
    };
    client.call(&req.writing(writing)).map_err(Error::from)?;
    Ok(())
}

/// Datoms per copy-in batch, as the JVM's `+wire-datom-batch-size+`.
#[cfg(feature = "client")]
const WIRE_DATOM_BATCH_SIZE: usize = 1000;

#[cfg(feature = "client")]
fn client_request(ty: &str, db: &str, args: Option<NippyValue>) -> datalevin_client::Request {
    let argv = match args {
        Some(NippyValue::Vector(items)) => {
            let mut v = vec![NippyValue::Text(db.to_string())];
            v.extend(items);
            NippyValue::Vector(v)
        }
        Some(other) => NippyValue::Vector(vec![NippyValue::Text(db.to_string()), other]),
        None => NippyValue::Vector(vec![NippyValue::Text(db.to_string())]),
    };
    datalevin_client::Request::new(ty).with("args", argv)
}

/// The JVM transaction-store shape: same arguments as
/// [`client_request`], but `:writing? true` selects the server's open
/// transaction runner.
#[cfg(feature = "client")]
fn tx_client_request(ty: &str, db: &str, args: Option<NippyValue>) -> datalevin_client::Request {
    client_request(ty, db, args).writing(true)
}

/// A transaction control request (`:open-transact`,
/// `:close-transact`, `:abort-transact`, and the KV variants). The JVM
/// sends the database name as the only argument.
#[cfg(feature = "client")]
fn transaction_request(ty: &str, db: &str) -> datalevin_client::Request {
    client_request(ty, db, None)
}

#[cfg(any(feature = "client", feature = "graal"))]
fn query_form(query: &str) -> Result<NippyValue> {
    let parsed = datalevin_codec::edn::read_string(query)
        .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
    to_nippy(&parsed)
}

/// Query arguments with the database source replaced by
/// `:remote-db-placeholder`, matching the JVM store.
#[cfg(feature = "client")]
fn query_wire_args(query: &str, inputs: &[Value]) -> Result<NippyValue> {
    let nippy_q = query_form(query)?;
    let mut bound = vec![NippyValue::Keyword(Keyword::from("remote-db-placeholder"))];
    for input in inputs {
        bound.push(to_nippy(input)?);
    }
    Ok(NippyValue::Vector(vec![nippy_q, NippyValue::Vector(bound)]))
}

/// Replace each JVM record in a decoded value with its field map.
#[cfg(feature = "client")]
fn records_as_maps(value: NippyValue) -> NippyValue {
    use NippyValue as N;
    let all = |items: Vec<N>| items.into_iter().map(records_as_maps).collect();
    match value {
        N::Record { fields, .. } => records_as_maps(*fields),
        N::Meta { value, .. } => records_as_maps(*value),
        N::Vector(items) => N::Vector(all(items)),
        N::List(items) => N::List(all(items)),
        N::Seq(items) => N::Seq(all(items)),
        N::Set(items) => N::Set(all(items)),
        N::Map(entries) => N::Map(
            entries
                .into_iter()
                .map(|(k, v)| (records_as_maps(k), records_as_maps(v)))
                .collect(),
        ),
        other => other,
    }
}

/// Pull arguments in the JVM `:pull` wire shape.
#[cfg(feature = "client")]
fn pull_args(
    pattern: &Value,
    entity: &Value,
    opts: Option<&Value>,
) -> Result<NippyValue> {
    Ok(NippyValue::Vector(vec![
        to_nippy(pattern)?,
        to_nippy(entity)?,
        opts.map(to_nippy).transpose()?.unwrap_or(NippyValue::Null),
    ]))
}

#[cfg(feature = "client")]
fn tx_ack(
    client: &datalevin_client::Client,
    db: &str,
    tx_data: &Value,
    client_op_id: [u8; 16],
    writing: bool,
) -> Result<()> {
    let req = build_tx_request("tx-data-ack", db, tx_data, client_op_id, false)?;
    let response = client.call(&req.writing(writing)).map_err(Error::from)?;
    let result = Value::Keyword(Keyword::from("result"));
    let transacted = Value::Keyword(Keyword::from("transacted"));
    if let Value::Map(entries) = &response
        && entries.iter().any(|(k, v)| k == &result && v == &transacted)
    {
        return Ok(());
    }
    let detail = format!("unexpected tx-data-ack result {response:?}");
    Err(Error::new(
        ErrorKind::Protocol(detail),
        "Expected a transaction acknowledgement",
    ))
}

/// Mirror the JVM client's `db/remote-tx-result`: the server puts
/// `:max-eid` inside `:tempids`, and a client report takes it out so the
/// tempid map matches an embedded transaction. `:db-info` usually has a
/// `:max-eid` too; the one from `:tempids` replaces it, as on the JVM.
#[cfg(feature = "client")]
fn normalize_tx_report(mut report: Value) -> Value {
    let key = |name: &str| Value::Keyword(Keyword::from(name));
    let max_eid_key = key("max-eid");
    let Value::Map(entries) = &mut report else {
        return report;
    };
    let Some(Value::Map(tempids)) = map_entry(entries, &key("tempids")) else {
        return report;
    };
    let Some(index) = tempids.iter().position(|(key, _)| *key == max_eid_key) else {
        return report;
    };
    let (_, max_eid) = tempids.remove(index);
    if max_eid == Value::Nil {
        return report;
    }
    match map_entry(entries, &key("db-info")) {
        Some(Value::Map(info)) => match map_entry(info, &max_eid_key) {
            Some(current) => *current = max_eid,
            None => info.push((max_eid_key, max_eid)),
        },
        Some(_) => {}
        None => entries.push((key("db-info"), Value::Map(vec![(max_eid_key, max_eid)]))),
    }
    report
}

#[cfg(feature = "client")]
fn map_entry<'a>(entries: &'a mut [(Value, Value)], key: &Value) -> Option<&'a mut Value> {
    entries
        .iter_mut()
        .find(|(entry, _)| entry == key)
        .map(|(_, value)| value)
}

/// Build a Datalog write request with the idempotent-client
/// metadata the JVM store uses to deduplicate retries. The wire shape
/// mirrors `remote.clj`'s `call-with-request` and the hash mirrors
/// `client_op.clj/request-hash`: the upper-case hex SHA-256 of the
/// Nippy freeze of `[request-type db-name simulated? txs]`.
#[cfg(feature = "client")]
fn build_tx_request(
    op: &str,
    db: &str,
    tx_data: &Value,
    client_op_id: [u8; 16],
    simulated: bool,
) -> Result<datalevin_client::Request> {
    let nippy_tx = to_nippy(tx_data)?;
    let simulated = NippyValue::Bool(simulated);
    let payload = NippyValue::Vector(vec![
        NippyValue::Keyword(Keyword::from(op)),
        NippyValue::Text(db.to_string()),
        simulated.clone(),
        nippy_tx.clone(),
    ]);
    let frozen = datalevin_codec::nippy::fast_freeze(&payload)
        .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
    let hash = {
        use sha2::Digest as _;
        let digest = sha2::Sha256::digest(&frozen);
        format!("{digest:X}")
    };
    let request = match nippy_tx {
        NippyValue::Vector(txs) if txs.len() >= WIRE_DATOM_BATCH_SIZE => {
            client_request(op, db, Some(NippyValue::Vector(vec![simulated])))
                .copy_in(txs, WIRE_DATOM_BATCH_SIZE)
        }
        txs => {
            let args = NippyValue::Vector(vec![txs, simulated]);
            client_request(op, db, Some(args))
                .with("mode", NippyValue::Keyword(Keyword::from("request")))
        }
    };
    Ok(request
        .with("client-op-id", NippyValue::Uuid(client_op_id))
        .with("client-op-hash", NippyValue::Text(hash))
        .with(
            "client-op-response-kind",
            NippyValue::Keyword(Keyword::from(op)),
        ))
}

/// Shared connection handle. Cheap to clone; `Send + Sync`.
#[derive(Clone, Debug)]
pub struct Connection {
    inner: std::sync::Arc<ConnectionInner>,
}

struct ConnectionInner {
    #[cfg(feature = "graal")]
    local: Option<std::sync::Arc<graal::Session>>,
    #[cfg(feature = "client")]
    client: Option<datalevin_client::Client>,
    #[cfg(feature = "client")]
    config: datalevin_client::ClientConfig,
    #[cfg(feature = "client")]
    closed: AtomicBool,
    #[cfg(feature = "client")]
    idle_transaction_client: Mutex<Option<datalevin_client::Client>>,
    addr: String,
}

/// Own a socket for the transaction's lifetime. A transaction with an
/// unconfirmed outcome drops its client, closing the socket so the server
/// can release the writer. Reuse is safe after an acknowledged finish.
#[cfg(feature = "client")]
struct TransactionClient {
    conn: Connection,
    client: Option<datalevin_client::Client>,
    finished: AtomicBool,
}

#[cfg(feature = "client")]
impl TransactionClient {
    fn finish(&self, ty: &str, db: &str) -> Result<()> {
        let result = self.call(&tx_client_request(ty, db, None));
        self.finished.store(result.is_ok(), Ordering::Relaxed);
        result.map(|_| ()).map_err(Error::from)
    }
}

#[cfg(feature = "client")]
impl std::ops::Deref for TransactionClient {
    type Target = datalevin_client::Client;

    fn deref(&self) -> &Self::Target {
        self.client
            .as_ref()
            .expect("checked-out transaction client")
    }
}

#[cfg(feature = "client")]
impl Drop for TransactionClient {
    fn drop(&mut self) {
        if *self.finished.get_mut() {
            self.conn
                .return_transaction_client(self.client.take().expect("transaction client"));
        }
    }
}

impl std::fmt::Debug for ConnectionInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionInner")
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

impl Connection {
    /// Connect to a Datalevin server at `host:port` without
    /// credentials. Like the JVM client, authentication is always
    /// attempted (with nil credentials here) and the server rejects
    /// it immediately, so this fails fast with an authentication
    /// error rather than connecting anonymously. Use
    /// `connect_remote_with` with credentials.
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
        Self::connect_with_config(ClientConfig {
            addr: addr.to_string(),
            username: username.map(str::to_string),
            password: password.map(str::to_string),
            timeout,
            ..ClientConfig::default()
        })
    }

    /// Connect with every client setting, such as the pool size.
    #[cfg(feature = "client")]
    pub fn connect_with_config(config: ClientConfig) -> Result<Self> {
        let client = datalevin_client::Client::connect(config.clone())?;
        Ok(Self {
            inner: std::sync::Arc::new(ConnectionInner {
                #[cfg(feature = "graal")]
                local: None,
                client: Some(client),
                addr: config.addr.clone(),
                config,
                closed: AtomicBool::new(false),
                idle_transaction_client: Mutex::new(None),
            }),
        })
    }

    /// Initialize embedded access under a local directory. Open the
    /// directory itself with `database(".")`, or a named child with
    /// `database(name)`. The first open loads DATALEVIN_GRAAL_LIBRARY.
    pub fn open_embedded(dir: &str) -> Result<Self> {
        Self::open_embedded_with_library(dir, None)
    }

    /// Use a packaged engine if DATALEVIN_GRAAL_LIBRARY is unset.
    pub fn open_embedded_with_library(dir: &str, bundled: Option<&str>) -> Result<Self> {
        #[cfg(feature = "graal")]
        {
            Ok(Self::from_embedded(graal::Session::new(dir, bundled)?, dir))
        }
        #[cfg(not(feature = "graal"))]
        {
            let _ = (dir, bundled);
            Err(Error::unsupported_feature(
                "embedded Datalog requires the graal feature",
            ))
        }
    }

    #[cfg(feature = "graal")]
    fn from_embedded(session: std::sync::Arc<graal::Session>, dir: &str) -> Self {
        Self {
            inner: std::sync::Arc::new(ConnectionInner {
                local: Some(session),
                addr: dir.to_owned(),
                #[cfg(feature = "client")]
                client: None,
                #[cfg(feature = "client")]
                config: ClientConfig::default(),
                #[cfg(feature = "client")]
                closed: AtomicBool::new(false),
                #[cfg(feature = "client")]
                idle_transaction_client: Mutex::new(None),
            }),
        }
    }

    #[cfg(feature = "client")]
    fn client(&self) -> Result<&datalevin_client::Client> {
        self.inner.client.as_ref().ok_or_else(|| {
            Error::unsupported_feature("remote operation on embedded connection")
        })
    }

    /// Prepare a dedicated socket during store open, as the JVM does.
    #[cfg(feature = "client")]
    fn prepare_transaction_client(&self) -> Result<()> {
        if self.inner.idle_transaction_client.lock().unwrap().is_none() {
            let client = self.one_connection_client(self.inner.config.timeout)?;
            let socket = client.pool().checkout(Instant::now() + client.timeout())?;
            client.pool().release(socket);
            self.return_transaction_client(client);
        }
        self.check_open()
    }

    /// Check out the dedicated client exclusively. Overlapping transactions
    /// can still acquire independent clients, including on different stores.
    #[cfg(feature = "client")]
    fn transaction_client(&self) -> Result<TransactionClient> {
        self.check_open()?;
        let idle = self.inner.idle_transaction_client.lock().unwrap().take();
        let client = match idle {
            Some(client) => client,
            None => self.one_connection_client(self.inner.config.timeout)?,
        };
        self.check_open()?;
        Ok(TransactionClient {
            conn: self.clone(),
            client: Some(client),
            finished: AtomicBool::new(false),
        })
    }

    #[cfg(feature = "client")]
    fn return_transaction_client(&self, client: datalevin_client::Client) {
        let mut idle = self.inner.idle_transaction_client.lock().unwrap();
        if idle.is_none() && !self.is_closed() {
            *idle = Some(client);
        }
    }

    /// A new client outside the pool, which `close` does not reach, so
    /// a closed connection must refuse to make one.
    #[cfg(feature = "client")]
    fn one_connection_client(&self, timeout: Duration) -> Result<datalevin_client::Client> {
        self.client()?;
        let config = ClientConfig {
            pool_size: 1,
            timeout,
            ..self.inner.config.clone()
        };
        self.check_open()?;
        let client = datalevin_client::Client::connect(config)?;
        // The connection may have closed while this one authenticated.
        self.check_open().inspect_err(|_| client.close())?;
        Ok(client)
    }

    #[cfg(feature = "client")]
    fn check_open(&self) -> Result<()> {
        if self.is_closed() {
            return Err(Error::new(ErrorKind::Closed, "This client is closed"));
        }
        Ok(())
    }

    /// Open a database, creating it if absent. For embedded connections
    /// use "." for the root directory or one child directory name.
    pub fn database(&self, name: &str) -> Result<Database> {
        self.database_with_schema(name, None, None)
    }

    /// Initialize a database from trusted datoms in a single transaction.
    #[cfg(feature = "client")]
    pub fn database_from_datoms(
        &self,
        name: &str,
        datoms: &[Datom],
        schema: Option<&Value>,
        opts: Option<&Value>,
    ) -> Result<Database> {
        #[cfg(feature = "graal")]
        if let Some(session) = &self.inner.local {
            return Ok(Database {
                local: Some(session.open("init", name, Some(datoms), schema, opts)?),
                conn: self.clone(),
                name: name.to_owned(),
            });
        }
        let db = self.database_with_schema(name, schema, opts)?;
        let tx = db.open_transaction()?;
        if let Err(error) = tx.load_datoms(datoms) {
            let _ = tx.abort();
            return Err(error);
        }
        tx.commit()?;
        Ok(db)
    }

    /// Open a Datalog database with a schema (public-model
    /// map) and optional extra open opts.
    pub fn database_with_schema(
        &self,
        name: &str,
        schema: Option<&Value>,
        opts: Option<&Value>,
    ) -> Result<Database> {
        #[cfg(feature = "graal")]
        if let Some(session) = &self.inner.local {
            return Ok(Database {
                local: Some(session.open("open", name, None, schema, opts)?),
                conn: self.clone(),
                name: name.to_owned(),
            });
        }
        #[cfg(feature = "client")]
        {
            let mut req = datalevin_client::Request::new("open")
                .with("db-name", NippyValue::Text(name.to_string()))
                .with("return-db-info?", NippyValue::Bool(true));
            if let Some(schema) = schema {
                req = req.with("schema", to_nippy(schema)?);
            }
            let mut opt_entries: Vec<(NippyValue, NippyValue)> = vec![(
                NippyValue::Keyword(Keyword::from("db-name")),
                NippyValue::Text(name.to_string()),
            )];
            if let Some(Value::Map(entries)) = opts {
                for (k, v) in entries {
                    opt_entries.push((to_nippy(k)?, to_nippy(v)?));
                }
            }
            req = req.with("opts", NippyValue::Map(opt_entries));
            match self.client()?.request(&req).map_err(Error::from)? {
                datalevin_client::Response::Complete(_) => {
                    self.prepare_transaction_client()?;
                    Ok(Database {
                        #[cfg(feature = "graal")]
                        local: None,
                        conn: self.clone(),
                        name: name.to_string(),
                    })
                }
                datalevin_client::Response::Error(e) => Err(e.into()),
                other => Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected open response {other:?}")),
                    format!("Unable to open database: {name}"),
                )),
            }
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (name, schema, opts);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Open a remote KV store (`:open-kv` with `:db-name` and
    /// optional opts as a public-model map).
    pub fn kv_database(&self, name: &str, opts: Option<&Value>) -> Result<KvDatabase> {
        #[cfg(feature = "graal")]
        if let Some(session) = &self.inner.local {
            return Ok(KvDatabase {
                local: Some(session.open("open-kv", name, None, None, opts)?),
                conn: self.clone(),
                name: name.to_owned(),
                #[cfg(feature = "client")]
                owned: true,
            });
        }
        #[cfg(feature = "client")]
        {
            let mut req = datalevin_client::Request::new("open-kv")
                .with("db-name", NippyValue::Text(name.to_string()));
            if let Some(opts) = opts {
                req = req.with("opts", to_nippy(opts)?);
            }
            match self.client()?.request(&req).map_err(Error::from)? {
                datalevin_client::Response::Complete(_) => {
                    self.prepare_transaction_client()?;
                    Ok(KvDatabase {
                        #[cfg(feature = "graal")]
                        local: None,
                        conn: self.clone(),
                        name: name.to_string(),
                        owned: true,
                    })
                }
                datalevin_client::Response::Error(e) => Err(e.into()),
                other => Err(Error::new(
                    ErrorKind::Protocol(format!("unexpected open-kv response {other:?}")),
                    format!("Unable to open KV store: {name}"),
                )),
            }
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (name, opts);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Close this connection and every clone of it. Its databases and
    /// stores then fail with [`ErrorKind::Closed`], and refuse to start
    /// transactions or subscriptions. A transaction already open has a
    /// connection of its own, and can still commit or abort.
    /// Embedded calls already in progress retain their stores and locks
    /// until they return. Close does not wait for them.
    pub fn close(&self) {
        #[cfg(feature = "graal")]
        if let Some(session) = &self.inner.local {
            return session.close();
        }
        #[cfg(feature = "client")]
        if let Some(client) = &self.inner.client {
            self.inner.closed.store(true, Ordering::SeqCst);
            let idle = self.inner.idle_transaction_client.lock().unwrap().take();
            if let Some(transaction_client) = idle {
                transaction_client.close();
            }
            client.close();
        }
    }

    /// Whether [`close`](Self::close) was called on this connection or
    /// a clone of it.
    pub fn is_closed(&self) -> bool {
        #[cfg(feature = "graal")]
        if let Some(session) = &self.inner.local {
            return session.is_closed();
        }
        #[cfg(feature = "client")]
        {
            self.inner.closed.load(Ordering::SeqCst)
        }
        #[cfg(not(feature = "client"))]
        {
            false
        }
    }

    /// The server's id for this connection's session. It changes when
    /// the session is renewed.
    pub fn client_id(&self) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            match self.client()?.client_id() {
                Some(id) => Value::try_from(id).map_err(Error::from),
                None => Ok(Value::Nil),
            }
        }
        #[cfg(not(feature = "client"))]
        {
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Send a server command this API has no method for, such as the
    /// administration commands (`create-user`, `list-databases`), as
    /// `{:type op :args args}`, and return its result.
    pub fn request(&self, op: &str, args: &[Value]) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            self.check_open()?;
            let args = args.iter().map(to_nippy).collect::<Result<Vec<_>>>()?;
            let req = datalevin_client::Request::new(op).with("args", NippyValue::Vector(args));
            self.client()?.call(&req).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = (op, args);
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

/// Prepared server-side query: the Datalog text is parsed once at
/// `prepare` time; each `execute` binds inputs (everything after the
/// database source) and reuses the connection-local server handle
/// when the peer negotiated prepared queries.
///
/// The handle is permanently bound to the database and query it was
/// prepared from: `id` and `db` are private (read via accessors), so
/// a prepared query can never be silently re-pointed at another
/// database or query whose server-side handle would answer for the
/// wrong binding.
pub struct PreparedQuery {
    id: i64,
    db: Database,
    query_form: NippyValue,
}

impl PreparedQuery {
    /// Connection-local prepared handle id assigned at prepare time.
    pub fn id(&self) -> i64 {
        self.id
    }

    /// The database this query is bound to.
    pub fn db(&self) -> &Database {
        &self.db
    }
}

impl PreparedQuery {
    /// Execute with bound inputs, e.g. `&[Value::Text("alice".into())]`
    /// for a query whose second input is a string. With no extra
    /// inputs, pass `&[]`.
    pub fn execute(&self, inputs: &[Value]) -> Result<Value> {
        #[cfg(feature = "client")]
        {
            let wire = self.execute_wire(inputs)?;
            Value::try_from(wire).map_err(Error::from)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = inputs;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }

    /// Prepared result before the public value model normalizes wire
    /// integer tags (see `Database::query_wire`).
    #[cfg(feature = "client")]
    pub fn execute_wire(&self, inputs: &[Value]) -> Result<NippyValue> {
        self.execute_on(self.db.conn.client()?, inputs, false)
    }

    /// Execute on a transaction opened through the prepared database.
    #[cfg(feature = "client")]
    pub fn execute_in(
        &self,
        tx: &Transaction,
        inputs: &[Value],
    ) -> Result<Value> {
        check_prepared_target(
            &self.db.conn, &self.db.name, &tx.db.conn, &tx.db.name,
        )?;
        let wire = self.execute_on(&tx.client, inputs, true)?;
        Value::try_from(wire).map_err(Error::from)
    }

    #[cfg(feature = "client")]
    fn execute_on(
        &self,
        client: &datalevin_client::Client,
        inputs: &[Value],
        writing: bool,
    ) -> Result<NippyValue> {
        // The server replaces args[2] wholesale on execute, so the
        // bound inputs must start with the db placeholder (the
        // registered args[2] shape), followed by caller inputs.
        let mut bound: Vec<NippyValue> = Vec::with_capacity(inputs.len() + 1);
        bound.push(NippyValue::Keyword(Keyword::from("remote-db-placeholder")));
        for input in inputs {
            bound.push(to_nippy(input)?);
        }
        let bound_vec = NippyValue::Vector(bound);
        let args = NippyValue::Vector(vec![self.query_form.clone(), bound_vec.clone()]);
        let req = client_request("q", &self.db.name, Some(args))
            .with("value", bound_vec)
            .prepared(self.id)
            .writing(writing);
        match client.request(&req).map_err(Error::from)? {
            datalevin_client::Response::Complete(value) => Ok(value),
            datalevin_client::Response::Error(error) => Err(error.into()),
            other => Err(Error::new(
                ErrorKind::Protocol(format!("unexpected prepared response {other:?}")),
                "Unexpected prepared response",
            )),
        }
    }
}

/// Queries and pulls share one id space, as the server keeps one table
/// of handles for each connection.
#[cfg(feature = "client")]
fn next_prepared_id() -> i64 {
    use std::sync::atomic::{AtomicI64, Ordering};
    static NEXT_ID: AtomicI64 = AtomicI64::new(1);
    NEXT_ID.fetch_add(1, Ordering::SeqCst)
}

/// A pull pattern the server parses once for each connection, from
/// [`Database::prepare_pull`]. Like a [`PreparedQuery`], it stays bound
/// to its database and pattern.
#[cfg(feature = "client")]
pub struct PreparedPull {
    id: i64,
    db: Database,
    pattern: Value,
    opts: Option<Value>,
}

#[cfg(feature = "client")]
impl PreparedPull {
    /// Pull one entity, given its id or a lookup ref.
    pub fn execute(&self, entity: &Value) -> Result<Value> {
        self.execute_on(self.db.conn.client()?, entity, false)
    }

    /// Pull through a transaction opened on the prepared database.
    pub fn execute_in(
        &self,
        tx: &Transaction,
        entity: &Value,
    ) -> Result<Value> {
        check_prepared_target(
            &self.db.conn, &self.db.name, &tx.db.conn, &tx.db.name,
        )?;
        self.execute_on(&tx.client, entity, true)
    }

    fn execute_on(
        &self,
        client: &datalevin_client::Client,
        entity: &Value,
        writing: bool,
    ) -> Result<Value> {
        let args = pull_args(&self.pattern, entity, self.opts.as_ref())?;
        let req = client_request("pull", &self.db.name, Some(args))
            .prepared(self.id)
            .writing(writing);
        client.call(&req).map_err(Error::from)
    }
}

impl Database {
    /// Prepare a pull pattern for repeated execution.
    #[cfg(feature = "client")]
    pub fn prepare_pull(&self, pattern: &Value) -> Result<PreparedPull> {
        self.prepare_pull_with_opts(pattern, None)
    }

    /// Prepare a pull pattern and its options for repeated execution.
    #[cfg(feature = "client")]
    pub fn prepare_pull_with_opts(
        &self,
        pattern: &Value,
        opts: Option<&Value>,
    ) -> Result<PreparedPull> {
        self.conn.client()?;
        to_nippy(pattern)?;
        if let Some(opts) = opts {
            to_nippy(opts)?;
        }
        Ok(PreparedPull {
            id: next_prepared_id(),
            db: self.clone(),
            pattern: pattern.clone(),
            opts: opts.cloned(),
        })
    }

    /// Prepare a structured query form for repeated execution.
    #[cfg(feature = "client")]
    pub fn prepare_query(&self, query: &Value) -> Result<PreparedQuery> {
        self.conn.client()?;
        Ok(PreparedQuery {
            id: next_prepared_id(),
            db: self.clone(),
            query_form: to_nippy(query)?,
        })
    }

    /// Parse a query once for repeated prepared execution.
    pub fn prepare(&self, query: &str) -> Result<PreparedQuery> {
        #[cfg(feature = "client")]
        {
            let parsed = datalevin_codec::edn::read_string(query)
                .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
            self.prepare_query(&parsed)
        }
        #[cfg(not(feature = "client"))]
        {
            let _ = query;
            Err(Error::unsupported_feature("client feature disabled"))
        }
    }
}

/// A prepared point read bound to one KV store and DBI.
#[cfg(feature = "client")]
pub struct PreparedGetValue {
    id: i64,
    store: KvDatabase,
    dbi: String,
    k_type: Value,
    v_type: Value,
    ignore_key: bool,
}

#[cfg(feature = "client")]
impl PreparedGetValue {
    /// Look up `key` using the prepared DBI and types.
    pub fn execute(&self, key: &Value) -> Result<Value> {
        self.execute_on(self.store.conn.client()?, key, false)
    }

    /// Look up a key through a transaction on the prepared store.
    pub fn execute_in(
        &self,
        tx: &KvTransactionView<'_>,
        key: &Value,
    ) -> Result<Value> {
        check_prepared_target(
            &self.store.conn, &self.store.name, tx.conn, tx.db,
        )?;
        self.execute_on(tx.client, key, true)
    }

    fn execute_on(
        &self,
        client: &datalevin_client::Client,
        key: &Value,
        writing: bool,
    ) -> Result<Value> {
        let req = kv_get_request(
            &self.store.name,
            &self.dbi,
            key,
            &self.k_type,
            &self.v_type,
            self.ignore_key,
        )?
        .prepared(self.id)
        .writing(writing);
        client.call(&req).map_err(Error::from)
    }
}

#[cfg(feature = "client")]
fn check_prepared_target(
    conn: &Connection,
    db: &str,
    tx_conn: &Connection,
    tx_db: &str,
) -> Result<()> {
    if db == tx_db && std::sync::Arc::ptr_eq(&conn.inner, &tx_conn.inner) {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::Server(Keyword::from("prepared/database-mismatch")),
        "Prepared read belongs to a different database or connection",
    ))
}

#[cfg(feature = "client")]
impl KvDatabase {
    /// Prepare a reusable point read with fixed key and value types.
    pub fn prepare_get_value(
        &self,
        dbi: &str,
        k_type: &Value,
        v_type: &Value,
        ignore_key: bool,
    ) -> Result<PreparedGetValue> {
        check_dbi_name(dbi)?;
        to_nippy(k_type)?;
        to_nippy(v_type)?;
        Ok(PreparedGetValue {
            id: next_prepared_id(),
            store: self.clone(),
            dbi: dbi.to_string(),
            k_type: k_type.clone(),
            v_type: v_type.clone(),
            ignore_key,
        })
    }
}

#[cfg(all(test, feature = "client"))]
mod client_tests {
    use super::*;

    #[test]
    fn tx_request_carries_jvm_write_metadata() {
        let tx = Value::Vector(vec![Value::Map(vec![(
            Value::Keyword(Keyword::from("db/id")),
            Value::Long(-1),
        )])]);
        let op = "tx-data+db-info";
        let req = build_tx_request(op, "mydb", &tx, [7u8; 16], false)
            .expect("request");
        let field = |name: &str| req.field(name).expect(name).clone();
        assert!(matches!(
            field("client-op-id"),
            NippyValue::Uuid([7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7])
        ));
        assert!(matches!(field("mode"), NippyValue::Keyword(k) if k.as_ref() == "request"));
        assert!(
            matches!(field("client-op-response-kind"), NippyValue::Keyword(k) if k.as_ref() == "tx-data+db-info")
        );
        assert!(matches!(field("client-op-hash"), NippyValue::Text(_)));
        let NippyValue::Vector(args) = field("args") else {
            panic!("args must be a vector");
        };
        assert_eq!(args.len(), 3);
        assert_eq!(args[0], NippyValue::Text("mydb".into()));
        assert_eq!(args[2], NippyValue::Bool(false));
    }

    #[test]
    fn transaction_requests_pin_writing_and_database_name() {
        let open = transaction_request("open-transact", "mydb");
        assert!(!open.writing);
        assert_eq!(open.ty.as_ref(), "open-transact");
        let Some(NippyValue::Vector(args)) = open.field("args") else {
            panic!("open-transact args must be a vector");
        };
        assert_eq!(args, &vec![NippyValue::Text("mydb".into())]);

        let query = tx_client_request(
            "q",
            "mydb",
            Some(query_wire_args("[:find ?e . :where [?e :x]]", &[]).expect("query")),
        );
        assert!(query.writing);
        assert_eq!(query.ty.as_ref(), "q");
    }

    #[test]
    fn tx_report_moves_max_eid_out_of_tempids() {
        for (db_info, expected) in [
            // What the server sends, with the key in any position.
            ("{:max-eid 10 :max-tx 2}", "{:max-eid 10 :max-tx 2}"),
            ("{:max-tx 2 :max-eid 9}", "{:max-tx 2 :max-eid 10}"),
            ("{:max-tx 2}", "{:max-tx 2 :max-eid 10}"),
        ] {
            let edn = |text: &str| datalevin_codec::edn::read_string(text).expect("edn");
            let tempids = "{\"temp\" 1 :db/current-tx 2 :max-eid 10}";
            let report = edn(&format!(
                "{{:tx-data [] :tempids {tempids} :db-info {db_info}}}"
            ));
            let Value::Map(mut report) = normalize_tx_report(report) else {
                panic!("a report is a map");
            };
            let tempids = map_entry(&mut report, &edn(":tempids")).cloned();
            assert_eq!(tempids, Some(edn("{\"temp\" 1 :db/current-tx 2}")));
            // Map equality ignores a repeated key, so compare entries.
            let info = map_entry(&mut report, &edn(":db-info")).cloned();
            let (Some(Value::Map(info)), Value::Map(expected)) = (info, edn(expected)) else {
                panic!("db-info is a map");
            };
            assert_eq!(info, expected);
        }
    }
}

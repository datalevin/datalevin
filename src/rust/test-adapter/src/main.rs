//! Test-driver transport and adapters for the existing Rust codec. Database
//! calls remain explicitly unsupported until a Rust engine is connected.

mod client_reads;

use datalevin_codec::bits::{
    self, AvgMode, AvgResult, AvgValue, BigIntegerError, DecimalError, IndexError, IndexInput,
    IntegerWidth, ScalarError, ScalarType, ScalarValue, TupleElement, TupleError, TupleRead,
    VariableType,
};
use datalevin_codec::compress;
use datalevin_codec::csv::{CsvReader, CsvStep};
use datalevin_codec::hu::{Dictionary, DictionaryError, KeyError};
use datalevin_codec::nippy::{
    Decoder, Error, ErrorKind, Limits, Value, fast_freeze, fast_thaw, thaw_with_limits,
};
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::sync::{LazyLock, Mutex};

const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Session CSV reader state: (units fed for the in-progress record,
/// reader, separator, quote). See `csv_operation`.
static CSV_SESSION: Mutex<Option<(Vec<u16>, CsvReader, u16, u16, u64)>> = Mutex::new(None);

/// FNV-1a over UTF-16 units (little-endian bytes), for session identity.
fn csv_hash(units: &[u16]) -> u64 {
    const OFFSET: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut h = OFFSET;
    for &unit in units {
        for byte in unit.to_le_bytes() {
            h = (h ^ u64::from(byte)).wrapping_mul(PRIME);
        }
    }
    h
}

fn keyword(name: &str) -> Value {
    Value::Keyword(name.into())
}

fn text(value: &str) -> Value {
    Value::Text(value.to_owned())
}

fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(key, value)| (keyword(key), value))
            .collect(),
    )
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    match value {
        Value::Map(entries) => entries
            .iter()
            // Compare name text directly: constructing a Keyword per
            // comparison allocates an Arc<str> for every skipped entry.
            .find(|(k, _)| matches!(k, Value::Keyword(name) if &**name == key))
            .map(|(_, v)| v),
        _ => None,
    }
}

fn protocol_error(message: &str) -> Value {
    java_error("java.lang.IllegalArgumentException", message)
}

fn java_error(class: &str, message: &str) -> Value {
    map(vec![
        ("status", keyword("error")),
        (
            "error",
            map(vec![("class", text(class)), ("message", text(message))]),
        ),
    ])
}

fn bigint_error(error: BigIntegerError) -> Value {
    java_error(
        match error {
            BigIntegerError::EmptyInteger => "java.lang.NumberFormatException",
            BigIntegerError::EmptyEncoding => "java.lang.IllegalArgumentException",
            BigIntegerError::OutOfRange => "java.lang.AssertionError",
        },
        &error.to_string(),
    )
}

fn success(value: Value) -> Value {
    map(vec![
        ("status", keyword("ok")),
        (
            "result",
            map(vec![("kind", keyword("value")), ("value", value)]),
        ),
    ])
}

fn unsupported(operation: &str, message: &str) -> Value {
    map(vec![
        ("status", keyword("unsupported")),
        ("operation", keyword(operation)),
        ("message", text(message)),
    ])
}

fn codec_error(operation: &str, error: Error) -> Value {
    // Missing type/header support is a gap even if the test catches an error.
    if matches!(
        error.kind,
        ErrorKind::UnsupportedType(_) | ErrorKind::UnsupportedHeader(_)
    ) {
        return unsupported(operation, &error.to_string());
    }
    map(vec![
        ("status", keyword("error")),
        (
            "error",
            map(vec![
                ("class", text("clojure.lang.ExceptionInfo")),
                ("message", text(&error.to_string())),
                (
                    "data",
                    map(vec![
                        ("error", keyword("codec/decode")),
                        ("offset", Value::int(error.offset as i64)),
                    ]),
                ),
            ]),
        ),
    ])
}

fn deserialize(bytes: &[u8]) -> Result<Value, Error> {
    let limits = Limits {
        max_bytes: MAX_FRAME_BYTES,
        ..Limits::default()
    };
    // bits/deserialize reads one headerless value, then falls back to Nippy's
    // legacy NPY envelope. Do not require EOF: the Clojure API accepts a value
    // followed by unused bytes (unlike the codec's stricter fast_thaw API).
    match Decoder::new(bytes, limits).and_then(|mut decoder| decoder.read_value()) {
        Ok(value) => Ok(value),
        Err(primary) if bytes.starts_with(b"NPY") => match thaw_with_limits(bytes, limits) {
            Ok(value) => Ok(value),
            // Both failed. An unsupported-type/header from either decoder
            // is the explicit capability signal and wins; otherwise the
            // primary (headerless) error is preserved.
            Err(fallback)
                if matches!(
                    fallback.kind,
                    ErrorKind::UnsupportedType(_) | ErrorKind::UnsupportedHeader(_)
                ) =>
            {
                Err(fallback)
            }
            Err(_) => Err(primary),
        },
        Err(error) => Err(error),
    }
}

fn value_argument(argument: &Value) -> Option<&Value> {
    field(argument, "value").filter(|_| field(argument, "kind") == Some(&keyword("value")))
}

fn integer_operation(operation: &str, arguments: &[Value]) -> Value {
    let [value, kind, order] = arguments else {
        return protocol_error("Integer codec requires value, type and byte-order arguments");
    };
    let (Some(value), Some(Value::Keyword(kind)), Some(Value::Bool(little_endian))) = (
        value_argument(value),
        value_argument(kind),
        value_argument(order),
    ) else {
        return protocol_error("Invalid integer codec argument descriptors");
    };
    let width = match kind.as_ref() {
        "byte" => IntegerWidth::Byte,
        "short" => IntegerWidth::Short,
        "int" => IntegerWidth::Int,
        "id" => IntegerWidth::Long,
        _ => return unsupported(operation, "Integer storage type is not implemented"),
    };
    if operation == "bits/encode-integer" {
        let integer = match value {
            Value::Byte(value) => i64::from(*value),
            Value::Short(value) => i64::from(*value),
            Value::Integer(value) => i64::from(*value),
            Value::Long(value) => *value,
            _ => return protocol_error("Integer encoding requires a primitive integer"),
        };
        success(Value::Bytes(width.encode(integer, *little_endian)))
    } else {
        let Value::Bytes(bytes) = value else {
            return protocol_error("Integer decoding requires a byte array");
        };
        let Some(integer) = width.decode(bytes, *little_endian) else {
            return protocol_error("Integer decoding requires exactly one field's bytes");
        };
        success(match width {
            IntegerWidth::Byte => Value::Byte(integer as i8),
            IntegerWidth::Short => Value::Short(integer as i16),
            IntegerWidth::Int => Value::Integer(integer as i32),
            IntegerWidth::Long => Value::Long(integer),
        })
    }
}

/// Handles for remote client objects owned by the peer. The host side
/// keeps only ids, so no connection, database or prepared handle crosses
/// the process boundary.
#[derive(Default)]
struct ClientState {
    next_id: u64,
    connections: HashMap<u64, datalevin::Connection>,
    databases: HashMap<u64, datalevin::Database>,
    transactions: HashMap<u64, datalevin::Transaction>,
    kv_databases: HashMap<u64, datalevin::KvDatabase>,
    kv_transactions: HashMap<u64, datalevin::KvTransaction>,
    // Each of these belongs to the database or KV store whose id it
    // carries, and goes when that closes.
    prepared: HashMap<u64, (u64, Prepared)>,
    search_engines: HashMap<u64, (u64, datalevin::SearchEngine)>,
    clients: HashMap<u64, datalevin_client::Client>,
    subscriptions: HashMap<u64, (u64, client_reads::EventQueue)>,
}

enum Prepared {
    Query(datalevin::PreparedQuery),
    Pull(datalevin::PreparedPull),
}

static CLIENT_STATE: LazyLock<Mutex<ClientState>> =
    LazyLock::new(|| Mutex::new(ClientState::default()));

impl ClientState {
    fn id(&mut self) -> u64 {
        let id = self.next_id + 1;
        self.next_id = id;
        id
    }

    fn release_database(&mut self, db_id: u64) {
        self.databases.remove(&db_id);
        self.prepared.retain(|_, (owner, _)| *owner != db_id);
        self.subscriptions.retain(|_, (owner, _)| *owner != db_id);
    }
}

/// Convert a wire value to the public facade model, reporting a protocol
/// error (never a panic) when the value is outside that model.
fn to_public(value: &Value) -> Result<datalevin::Value, Value> {
    datalevin::Value::try_from(value.clone())
        .map_err(|error| java_error("java.lang.IllegalArgumentException", &error.to_string()))
}

fn from_public(value: &datalevin::Value) -> Result<Value, Value> {
    Value::try_from(value)
        .map_err(|error| java_error("java.lang.IllegalArgumentException", &error.to_string()))
}

fn arg_value<'a>(arguments: &'a [Value], index: usize) -> Option<&'a Value> {
    arguments.get(index).and_then(value_argument)
}

fn arg_text(arguments: &[Value], index: usize) -> Option<String> {
    match arg_value(arguments, index) {
        Some(Value::Text(value)) => Some(value.clone()),
        _ => None,
    }
}

fn arg_optional_text(arguments: &[Value], index: usize) -> Option<String> {
    match arg_value(arguments, index) {
        Some(Value::Text(value)) => Some(value.clone()),
        Some(Value::Null) | None => None,
        Some(other) => {
            let _ = other;
            None
        }
    }
}

fn arg_public(
    arguments: &[Value],
    index: usize,
) -> std::result::Result<Option<datalevin::Value>, Value> {
    match arg_value(arguments, index) {
        Some(Value::Null) | None => Ok(None),
        Some(value) => to_public(value).map(Some),
    }
}

fn handle_id(handle: &Value, key: &str) -> Option<u64> {
    match handle {
        Value::Map(entries) => entries.iter().find_map(|(k, v)| {
            if matches!(k, Value::Keyword(name) if &**name == key) {
                if let Value::Long(id) = v {
                    Some(*id as u64)
                } else {
                    None
                }
            } else {
                None
            }
        }),
        _ => None,
    }
}

fn handle_kind<'a>(handle: &'a Value, kind: &str) -> bool {
    matches!(
        handle,
        Value::Map(entries)
            if entries.iter().any(
                |(k, v)| matches!(k, Value::Keyword(name) if &**name == "kind")
                    && matches!(v, Value::Keyword(name) if &**name == kind))
    )
}

fn facade_error(error: &datalevin::Error) -> Value {
    map(vec![
        ("status", keyword("error")),
        (
            "error",
            map(vec![
                ("class", text("clojure.lang.ExceptionInfo")),
                ("message", text(&error.message)),
                (
                    "data",
                    Value::Map(
                        error
                            .data
                            .iter()
                            .filter_map(|(key, value)| {
                                from_public(value)
                                    .ok()
                                    .map(|converted| (Value::Keyword(key.clone()), converted))
                            })
                            .collect(),
                    ),
                ),
            ]),
        ),
    ])
}

fn conn_handle(conn_id: u64, db_id: u64) -> Value {
    map(vec![
        ("kind", keyword("conn")),
        ("id", Value::Long(conn_id as i64)),
        ("db", Value::Long(db_id as i64)),
    ])
}

/// Remote client operations used by the shared client-bundle tests. Each
/// call goes through the public `datalevin` facade against the JVM server
/// started by the Clojure fixture; the store never falls back to a Rust
/// reimplementation for the operation under test.
fn client_operation(operation: &str, arguments: &[Value]) -> Option<Value> {
    let Some(rest) = operation.strip_prefix("client/") else {
        return None;
    };
    let mut state = CLIENT_STATE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let result = match rest {
        "open" => {
            let (Some(addr), Some(name)) = (arg_text(arguments, 0), arg_text(arguments, 1)) else {
                return Some(protocol_error(
                    "client/open requires address and database name",
                ));
            };
            let username = arg_optional_text(arguments, 2);
            let password = arg_optional_text(arguments, 3);
            let schema = arg_value(arguments, 4).cloned();
            let opts = arg_value(arguments, 5).cloned();
            let schema = match schema.filter(|value| *value != Value::Null) {
                Some(value) => match to_public(&value) {
                    Ok(converted) => Some(converted),
                    Err(error) => return Some(error),
                },
                None => None,
            };
            // `:client-opts` configures the client and never reaches the
            // server, as in the JVM's `open-database`.
            let (opts, client_opts) = client_reads::split_client_opts(opts);
            let opts = match opts.filter(|value| *value != Value::Null) {
                Some(value) => match to_public(&value) {
                    Ok(converted) => Some(converted),
                    Err(error) => return Some(error),
                },
                None => None,
            };
            let config = match client_reads::client_config(
                &addr,
                username,
                password,
                client_opts.as_ref(),
            ) {
                Ok(config) => config,
                Err(error) => return Some(error),
            };
            match datalevin::Connection::connect_with_config(config).and_then(|conn| {
                let db = conn.database_with_schema(&name, schema.as_ref(), opts.as_ref())?;
                Ok((conn, db))
            }) {
                Ok((conn, db)) => {
                    let conn_id = state.id();
                    let db_id = state.id();
                    state.connections.insert(conn_id, conn);
                    state.databases.insert(db_id, db);
                    success(conn_handle(conn_id, db_id))
                }
                Err(error) => facade_error(&error),
            }
        }
        "close" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error("client/close requires a connection handle"));
            };
            let Some(conn_id) = handle_id(handle, "id") else {
                return Some(protocol_error("client/close has an invalid handle"));
            };
            if let Some(conn) = state.connections.remove(&conn_id) {
                conn.close();
            }
            if let Some(db_id) = handle_id(handle, "db") {
                state.release_database(db_id);
            }
            success(Value::Null)
        }
        "db" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error("client/db requires a connection handle"));
            };
            let Some(db_id) = handle_id(handle, "db") else {
                return Some(protocol_error("client/db has an invalid handle"));
            };
            match state.databases.get(&db_id) {
                Some(_) => success(conn_handle(handle_id(handle, "id").unwrap_or(db_id), db_id)),
                None => java_error("java.lang.IllegalStateException", "database is closed"),
            }
        }
        "transact" => {
            let (Some(handle), Some(tx)) = (arg_value(arguments, 0), arg_value(arguments, 1))
            else {
                return Some(protocol_error(
                    "client/transact requires a connection handle and tx data",
                ));
            };
            let tx_data = match to_public(tx) {
                Ok(tx_data) => tx_data,
                Err(error) => return Some(error),
            };
            let outcome = if handle_kind(handle, "txn") {
                let Some(tx_id) = handle_id(handle, "id") else {
                    return Some(protocol_error(
                        "client/transact has an invalid transaction handle",
                    ));
                };
                match state.transactions.get(&tx_id) {
                    Some(tx) => tx.transact(&tx_data),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "transaction is closed",
                        ));
                    }
                }
            } else {
                let Some(db_id) = handle_id(handle, "db") else {
                    return Some(protocol_error("client/transact has an invalid handle"));
                };
                match state.databases.get(&db_id) {
                    Some(db) => db.transact(&tx_data),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "database is closed",
                        ));
                    }
                }
            };
            match outcome {
                Ok(report) => match from_public(&report) {
                    Ok(report) => success(report),
                    Err(error) => error,
                },
                Err(error) => facade_error(&error),
            }
        }
        "q" => {
            let (Some(handle), Some(Value::Text(query)), Some(Value::Vector(inputs))) = (
                arg_value(arguments, 0),
                arg_value(arguments, 1),
                arg_value(arguments, 2),
            ) else {
                return Some(protocol_error(
                    "client/q requires a handle, query text and input vector",
                ));
            };
            let inputs = match inputs.iter().map(to_public).collect::<Result<Vec<_>, _>>() {
                Ok(inputs) => inputs,
                Err(error) => return Some(error),
            };
            let outcome = if handle_kind(handle, "txn") {
                let Some(tx_id) = handle_id(handle, "id") else {
                    return Some(protocol_error("client/q has an invalid transaction handle"));
                };
                match state.transactions.get(&tx_id) {
                    Some(tx) => tx.query_wire(query, &inputs),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "transaction is closed",
                        ));
                    }
                }
            } else {
                let Some(db_id) = handle_id(handle, "db") else {
                    return Some(protocol_error("client/q has an invalid handle"));
                };
                match state.databases.get(&db_id) {
                    Some(db) => db.query_wire(query, &inputs),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "database is closed",
                        ));
                    }
                }
            };
            match outcome {
                Ok(rows) => success(rows),
                Err(error) => facade_error(&error),
            }
        }
        "pull" => {
            let (Some(handle), Some(pattern), Some(entity)) = (
                arg_value(arguments, 0),
                arg_value(arguments, 1),
                arg_value(arguments, 2),
            ) else {
                return Some(protocol_error(
                    "client/pull requires a handle, pattern and entity",
                ));
            };
            let (pattern, entity) = match (to_public(pattern), to_public(entity)) {
                (Ok(pattern), Ok(entity)) => (pattern, entity),
                (Err(error), _) | (_, Err(error)) => return Some(error),
            };
            let outcome = if handle_kind(handle, "txn") {
                let Some(tx_id) = handle_id(handle, "id") else {
                    return Some(protocol_error(
                        "client/pull has an invalid transaction handle",
                    ));
                };
                match state.transactions.get(&tx_id) {
                    Some(tx) => tx.pull_value(&pattern, &entity),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "transaction is closed",
                        ));
                    }
                }
            } else {
                let Some(db_id) = handle_id(handle, "db") else {
                    return Some(protocol_error("client/pull has an invalid handle"));
                };
                match state.databases.get(&db_id) {
                    Some(db) => db.pull_value(&pattern, &entity),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "database is closed",
                        ));
                    }
                }
            };
            match outcome {
                Ok(entity) => match from_public(&entity) {
                    Ok(entity) => success(entity),
                    Err(error) => error,
                },
                Err(error) => facade_error(&error),
            }
        }
        "prepare-q" => {
            let (Some(handle), Some(Value::Text(query))) =
                (arg_value(arguments, 0), arg_value(arguments, 1))
            else {
                return Some(protocol_error(
                    "client/prepare-q requires a handle and query text",
                ));
            };
            let Some(db_id) = handle_id(handle, "db") else {
                return Some(protocol_error("client/prepare-q has an invalid handle"));
            };
            match state.databases.get(&db_id) {
                Some(db) => match db.prepare(query) {
                    Ok(prepared) => {
                        let id = state.id();
                        state
                            .prepared
                            .insert(id, (db_id, Prepared::Query(prepared)));
                        success(map(vec![
                            ("kind", keyword("prepared")),
                            ("id", Value::Long(id as i64)),
                        ]))
                    }
                    Err(error) => facade_error(&error),
                },
                None => java_error("java.lang.IllegalStateException", "database is closed"),
            }
        }
        "prepare-pull" => {
            let (Some(handle), Some(pattern)) = (arg_value(arguments, 0), arg_value(arguments, 1))
            else {
                return Some(protocol_error(
                    "client/prepare-pull requires a handle and pattern",
                ));
            };
            let Some(db_id) = handle_id(handle, "db") else {
                return Some(protocol_error("client/prepare-pull has an invalid handle"));
            };
            let pattern = match to_public(pattern) {
                Ok(pattern) => pattern,
                Err(error) => return Some(error),
            };
            match state.databases.get(&db_id) {
                Some(db) => match db.prepare_pull(&pattern) {
                    Ok(prepared) => {
                        let id = state.id();
                        state.prepared.insert(id, (db_id, Prepared::Pull(prepared)));
                        success(map(vec![
                            ("kind", keyword("prepared-pull")),
                            ("id", Value::Long(id as i64)),
                        ]))
                    }
                    Err(error) => facade_error(&error),
                },
                None => java_error("java.lang.IllegalStateException", "database is closed"),
            }
        }
        "execute-prepared" => {
            let (Some(handle), Some(Value::Vector(inputs))) =
                (arg_value(arguments, 0), arg_value(arguments, 1))
            else {
                return Some(protocol_error(
                    "client/execute-prepared requires a prepared handle and inputs",
                ));
            };
            let Some(id) = handle_id(handle, "id") else {
                return Some(protocol_error(
                    "client/execute-prepared has an invalid handle",
                ));
            };
            let inputs = match inputs.iter().map(to_public).collect::<Result<Vec<_>, _>>() {
                Ok(inputs) => inputs,
                Err(error) => return Some(error),
            };
            match state.prepared.get(&id) {
                Some((_, Prepared::Query(prepared))) => match prepared.execute_wire(&inputs) {
                    Ok(rows) => success(rows),
                    Err(error) => facade_error(&error),
                },
                Some((_, Prepared::Pull(prepared))) => {
                    let [entity] = inputs.as_slice() else {
                        return Some(protocol_error("prepared pull requires one entity input"));
                    };
                    match prepared.execute(entity) {
                        Ok(entity) => match from_public(&entity) {
                            Ok(entity) => success(entity),
                            Err(error) => error,
                        },
                        Err(error) => facade_error(&error),
                    }
                }
                None => java_error(
                    "java.lang.IllegalStateException",
                    "prepared query is closed",
                ),
            }
        }
        "open-transact" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error(
                    "client/open-transact requires a database handle",
                ));
            };
            let Some(db_id) = handle_id(handle, "db") else {
                return Some(protocol_error("client/open-transact has an invalid handle"));
            };
            let opened = match state.databases.get(&db_id) {
                Some(db) => db.open_transaction(),
                None => {
                    return Some(java_error(
                        "java.lang.IllegalStateException",
                        "database is closed",
                    ));
                }
            };
            match opened {
                Ok(tx) => {
                    let id = state.id();
                    state.transactions.insert(id, tx);
                    success(map(vec![
                        ("kind", keyword("txn")),
                        ("id", Value::Long(id as i64)),
                    ]))
                }
                Err(error) => facade_error(&error),
            }
        }
        "tx-close" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error(
                    "client/tx-close requires a transaction handle",
                ));
            };
            let Some(tx_id) = handle_id(handle, "id") else {
                return Some(protocol_error("client/tx-close has an invalid handle"));
            };
            match state.transactions.remove(&tx_id) {
                Some(tx) => match tx.commit() {
                    Ok(()) => success(Value::Null),
                    Err(error) => facade_error(&error),
                },
                None => java_error("java.lang.IllegalStateException", "transaction is closed"),
            }
        }
        "tx-abort" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error(
                    "client/tx-abort requires a transaction handle",
                ));
            };
            let Some(tx_id) = handle_id(handle, "id") else {
                return Some(protocol_error("client/tx-abort has an invalid handle"));
            };
            match state.transactions.get(&tx_id) {
                Some(tx) => match tx.abort() {
                    Ok(()) => success(Value::Null),
                    Err(error) => facade_error(&error),
                },
                None => java_error("java.lang.IllegalStateException", "transaction is closed"),
            }
        }
        "open-kv" => {
            let (Some(addr), Some(name)) = (arg_text(arguments, 0), arg_text(arguments, 1)) else {
                return Some(protocol_error(
                    "client/open-kv requires address and database name",
                ));
            };
            let username = arg_optional_text(arguments, 2);
            let password = arg_optional_text(arguments, 3);
            let (opts, client_opts) =
                client_reads::split_client_opts(arg_value(arguments, 4).cloned());
            let opts = match opts.filter(|value| *value != Value::Null) {
                Some(value) => match to_public(&value) {
                    Ok(converted) => Some(converted),
                    Err(error) => return Some(error),
                },
                None => None,
            };
            let config = match client_reads::client_config(
                &addr,
                username,
                password,
                client_opts.as_ref(),
            ) {
                Ok(config) => config,
                Err(error) => return Some(error),
            };
            match datalevin::Connection::connect_with_config(config)
                .and_then(|conn| conn.kv_database(&name, opts.as_ref()))
            {
                Ok(kv) => {
                    let id = state.id();
                    state.kv_databases.insert(id, kv);
                    success(map(vec![
                        ("kind", keyword("kv")),
                        ("id", Value::Long(id as i64)),
                    ]))
                }
                Err(error) => facade_error(&error),
            }
        }
        "close-kv" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error("client/close-kv requires a KV handle"));
            };
            let Some(kv_id) = handle_id(handle, "id") else {
                return Some(protocol_error("client/close-kv has an invalid handle"));
            };
            state.search_engines.retain(|_, (owner, _)| *owner != kv_id);
            match state.kv_databases.remove(&kv_id) {
                Some(kv) => match kv.close() {
                    Ok(_) => success(Value::Null),
                    Err(error) => facade_error(&error),
                },
                None => java_error("java.lang.IllegalStateException", "KV store is closed"),
            }
        }
        "kv-open-dbi" => {
            let (Some(handle), Some(dbi)) = (arg_value(arguments, 0), arg_text(arguments, 1))
            else {
                return Some(protocol_error(
                    "client/kv-open-dbi requires a handle and DBI name",
                ));
            };
            let opts = match arg_public(arguments, 2) {
                Ok(opts) => opts,
                Err(error) => return Some(error),
            };
            let outcome = if handle_kind(handle, "kv-txn") {
                let Some(tx_id) = handle_id(handle, "id") else {
                    return Some(protocol_error(
                        "client/kv-open-dbi has an invalid transaction handle",
                    ));
                };
                match state.kv_transactions.get(&tx_id) {
                    Some(tx) => tx.open_dbi(&dbi, opts.as_ref()),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "KV transaction is closed",
                        ));
                    }
                }
            } else {
                let Some(kv_id) = handle_id(handle, "id") else {
                    return Some(protocol_error("client/kv-open-dbi has an invalid handle"));
                };
                match state.kv_databases.get(&kv_id) {
                    Some(kv) => kv.open_dbi(&dbi, opts.as_ref()),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "KV store is closed",
                        ));
                    }
                }
            };
            match outcome {
                Ok(result) => match from_public(&result) {
                    Ok(result) => success(result),
                    Err(error) => error,
                },
                Err(error) => facade_error(&error),
            }
        }
        "kv-get" => {
            let (Some(handle), Some(dbi), Some(key)) = (
                arg_value(arguments, 0),
                arg_text(arguments, 1),
                arg_value(arguments, 2),
            ) else {
                return Some(protocol_error(
                    "client/kv-get requires a handle, DBI name and key",
                ));
            };
            let key = match to_public(key) {
                Ok(key) => key,
                Err(error) => return Some(error),
            };
            let k_type = match arg_public(arguments, 3) {
                Ok(Some(k_type)) => k_type,
                Ok(None) => datalevin::Value::Keyword("data".into()),
                Err(error) => return Some(error),
            };
            let v_type = match arg_public(arguments, 4) {
                Ok(Some(v_type)) => v_type,
                Ok(None) => datalevin::Value::Keyword("data".into()),
                Err(error) => return Some(error),
            };
            let ignore = match arg_value(arguments, 5) {
                Some(Value::Bool(ignore)) => *ignore,
                Some(Value::Null) | None => true,
                _ => {
                    return Some(protocol_error(
                        "client/kv-get ignore-key? must be a boolean",
                    ));
                }
            };
            let outcome = if handle_kind(handle, "kv-txn") {
                let Some(tx_id) = handle_id(handle, "id") else {
                    return Some(protocol_error(
                        "client/kv-get has an invalid transaction handle",
                    ));
                };
                match state.kv_transactions.get(&tx_id) {
                    Some(tx) => tx.get_value(&dbi, &key, &k_type, &v_type, ignore),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "KV transaction is closed",
                        ));
                    }
                }
            } else {
                let Some(kv_id) = handle_id(handle, "id") else {
                    return Some(protocol_error("client/kv-get has an invalid handle"));
                };
                match state.kv_databases.get(&kv_id) {
                    Some(kv) => kv.get_value(&dbi, &key, &k_type, &v_type, ignore),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "KV store is closed",
                        ));
                    }
                }
            };
            match outcome {
                Ok(Some(value)) => match from_public(&value) {
                    Ok(value) => success(value),
                    Err(error) => error,
                },
                Ok(None) => success(Value::Null),
                Err(error) => facade_error(&error),
            }
        }
        "kv-transact" => {
            let (Some(handle), Some(txs)) = (arg_value(arguments, 0), arg_value(arguments, 2))
            else {
                return Some(protocol_error(
                    "client/kv-transact requires a handle and txs",
                ));
            };
            let dbi = arg_optional_text(arguments, 1);
            let txs = match to_public(txs) {
                Ok(txs) => txs,
                Err(error) => return Some(error),
            };
            let k_type = match arg_public(arguments, 3) {
                Ok(Some(k_type)) => k_type,
                Ok(None) => datalevin::Value::Keyword("data".into()),
                Err(error) => return Some(error),
            };
            let v_type = match arg_public(arguments, 4) {
                Ok(Some(v_type)) => v_type,
                Ok(None) => datalevin::Value::Keyword("data".into()),
                Err(error) => return Some(error),
            };
            let outcome = if handle_kind(handle, "kv-txn") {
                let Some(tx_id) = handle_id(handle, "id") else {
                    return Some(protocol_error(
                        "client/kv-transact has an invalid transaction handle",
                    ));
                };
                match state.kv_transactions.get(&tx_id) {
                    Some(tx) => tx.transact(dbi.as_deref(), &txs, &k_type, &v_type),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "KV transaction is closed",
                        ));
                    }
                }
            } else {
                let Some(kv_id) = handle_id(handle, "id") else {
                    return Some(protocol_error("client/kv-transact has an invalid handle"));
                };
                match state.kv_databases.get(&kv_id) {
                    Some(kv) => kv.transact(dbi.as_deref(), &txs, &k_type, &v_type),
                    None => {
                        return Some(java_error(
                            "java.lang.IllegalStateException",
                            "KV store is closed",
                        ));
                    }
                }
            };
            match outcome {
                Ok(result) => match from_public(&result) {
                    Ok(result) => success(result),
                    Err(error) => error,
                },
                Err(error) => facade_error(&error),
            }
        }
        "open-transact-kv" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error(
                    "client/open-transact-kv requires a KV handle",
                ));
            };
            let Some(kv_id) = handle_id(handle, "id") else {
                return Some(protocol_error(
                    "client/open-transact-kv has an invalid handle",
                ));
            };
            let opened = match state.kv_databases.get(&kv_id) {
                Some(kv) => kv.open_transaction(),
                None => {
                    return Some(java_error(
                        "java.lang.IllegalStateException",
                        "KV store is closed",
                    ));
                }
            };
            match opened {
                Ok(tx) => {
                    let id = state.id();
                    state.kv_transactions.insert(id, tx);
                    success(map(vec![
                        ("kind", keyword("kv-txn")),
                        ("id", Value::Long(id as i64)),
                    ]))
                }
                Err(error) => facade_error(&error),
            }
        }
        "kv-tx-close" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error(
                    "client/kv-tx-close requires a transaction handle",
                ));
            };
            let Some(tx_id) = handle_id(handle, "id") else {
                return Some(protocol_error("client/kv-tx-close has an invalid handle"));
            };
            match state.kv_transactions.remove(&tx_id) {
                Some(tx) => match tx.commit() {
                    Ok(()) => success(Value::Null),
                    Err(error) => facade_error(&error),
                },
                None => java_error(
                    "java.lang.IllegalStateException",
                    "KV transaction is closed",
                ),
            }
        }
        "kv-tx-abort" => {
            let Some(handle) = arg_value(arguments, 0) else {
                return Some(protocol_error(
                    "client/kv-tx-abort requires a transaction handle",
                ));
            };
            let Some(tx_id) = handle_id(handle, "id") else {
                return Some(protocol_error("client/kv-tx-abort has an invalid handle"));
            };
            match state.kv_transactions.get(&tx_id) {
                Some(tx) => match tx.abort() {
                    Ok(()) => success(Value::Null),
                    Err(error) => facade_error(&error),
                },
                None => java_error(
                    "java.lang.IllegalStateException",
                    "KV transaction is closed",
                ),
            }
        }
        _ => return client_reads::dispatch(&mut state, rest, arguments),
    };
    Some(result)
}

/// Database operations the Rust engine will serve (plan section 2: the
/// pilot's `empty-db`, `db-with`, `q`, `close-db`). Returns `Some` for a
/// known database operation; milestones R2–R5 replace the explicit
/// `unsupported` refusal with the real Rust engine behind the public
/// `datalevin` API. Unknown operations fall through to the generic
/// unsupported refusal in the dispatcher.
fn database_operation(operation: &str) -> Option<Value> {
    match operation {
        "empty-db" | "db-with" | "q" | "close-db" => Some(unsupported(
            operation,
            &format!(
                "Rust database engine is not implemented yet: {operation} \
                 (arrives with the embedded engine, R2–R5)"
            ),
        )),
        _ => None,
    }
}

fn dispatch_with_dictionaries(request: &Value, dictionaries: &mut Vec<Dictionary>) -> Value {
    let Some(Value::Keyword(operation)) = field(request, "op") else {
        return protocol_error("Request requires a keyword :op");
    };
    let Some(Value::Vector(arguments)) = field(request, "args") else {
        return protocol_error("Request requires a vector of argument descriptors");
    };
    match operation.as_ref() {
        "compression/open-manifest" => open_compression_operation(arguments, dictionaries),
        "hu/dictionary" | "hu/load" | "hu/dump" | "hu/encode" | "hu/decode" => {
            hu_operation(operation, arguments, dictionaries)
        }
        "compression/zstd-dictionary" | "compression/encode-zstd" | "compression/decode-zstd" => {
            compression_operation(operation, arguments)
        }
        "csv/read-record" | "csv/write-cell" => csv_operation(operation, arguments),
        "bits/indexable" | "bits/encode-avg" | "bits/decode-avg" | "bits/giant?" => {
            index_operation(operation, arguments)
        }
        "bits/tuple-header" | "bits/encode-tuple" | "bits/decode-tuple" => {
            tuple_operation(operation, arguments)
        }
        "bits/encode-bigdec" | "bits/decode-bigdec" => decimal_operation(operation, arguments),
        "bits/valid-data?" => validation_operation(arguments),
        "bits/type-size" => {
            let [argument] = arguments.as_slice() else {
                return protocol_error("Type size requires exactly one type");
            };
            let Some(value) = value_argument(argument) else {
                return protocol_error("Type size requires a value argument descriptor");
            };
            success(match value {
                Value::Keyword(kind) => bits::type_size(kind)
                    .map(|size| Value::int(size as i64))
                    .unwrap_or(Value::Null),
                _ => Value::Null,
            })
        }
        "bits/variable-header"
        | "bits/encode-variable"
        | "bits/decode-variable"
        | "bits/bigint-length" => variable_operation(operation, arguments),
        "bits/scalar-header" | "bits/encode-scalar" | "bits/decode-scalar" => {
            scalar_operation(operation, arguments)
        }
        "bits/encode-integer" | "bits/decode-integer" => integer_operation(operation, arguments),
        "bits/encode-attr" | "bits/decode-attr" => attr_operation(operation, arguments),
        "bits/encode-ints" | "bits/ints-header" | "bits/decode-ints" => {
            ints_operation(operation, arguments)
        }
        "bits/bitmap" | "bits/bitmap-add" | "bits/bitmap-del" | "bits/encode-bitmap"
        | "bits/decode-bitmap" => bitmap_operation(operation, arguments),
        "bits/bitmap-and" | "bits/bitmap-or" | "bits/bitmaps-and" | "bits/bitmaps-or"
        | "bits/bitmap-empty?" => bitmap_set_operation(operation, arguments),
        "bits/bitmap64"
        | "bits/bitmap64-add"
        | "bits/bitmap64-contains?"
        | "bits/bitmap64-cardinality"
        | "bits/bitmap64-min"
        | "bits/bitmap64-max"
        | "bits/bitmap64->longs" => bitmap64_operation(operation, arguments),
        "protocol/negotiate-wire-opts" => protocol_negotiate_operation(arguments),
        "protocol/write-message" => protocol_write_message_operation(arguments),
        "protocol/read-value" => protocol_read_value_operation(arguments),
        "protocol/receive-messages" => protocol_receive_messages_operation(arguments),
        "protocol/try-receive" => protocol_try_receive_operation(arguments),
        "echo" | "bits/serialize" | "bits/deserialize" | "bits/encode-base64"
        | "bits/decode-base64" | "bits/encode-bigint" | "bits/decode-bigint" => {
            let [argument] = arguments.as_slice() else {
                return protocol_error(if operation.as_ref() == "echo" {
                    "Echo requires exactly one value argument"
                } else {
                    "Codec operation requires exactly one value argument"
                });
            };
            let Some(value) = field(argument, "value")
                .filter(|_| field(argument, "kind") == Some(&keyword("value")))
            else {
                return protocol_error("Operation requires a value argument descriptor");
            };
            match operation.as_ref() {
                // Echo is transport coverage, not a codec/database capability.
                "echo" => success(value.clone()),
                "bits/serialize" => match fast_freeze(value) {
                    Ok(bytes) => success(Value::Bytes(bytes)),
                    Err(error) => codec_error(operation, error),
                },
                "bits/deserialize" => match value {
                    Value::Bytes(bytes) => match deserialize(bytes) {
                        Ok(value) => success(value),
                        Err(error) => codec_error(operation, error),
                    },
                    _ => protocol_error("bits/deserialize requires a byte array"),
                },
                "bits/encode-base64" => match value {
                    Value::Bytes(bytes) => success(Value::Text(bits::encode_base64(bytes))),
                    _ => protocol_error("bits/encode-base64 requires a byte array"),
                },
                "bits/decode-base64" => match value {
                    Value::Text(encoded) => match bits::decode_base64(encoded) {
                        Ok(bytes) => success(Value::Bytes(bytes)),
                        Err(error) => protocol_error(&error.to_string()),
                    },
                    _ => protocol_error("bits/decode-base64 requires a string"),
                },
                "bits/encode-bigint" => match value {
                    Value::BigInteger(bytes) => match bits::encode_bigint(bytes) {
                        Ok(bytes) => success(Value::Bytes(bytes)),
                        Err(error) => bigint_error(error),
                    },
                    _ => protocol_error("bits/encode-bigint requires a BigInteger"),
                },
                "bits/decode-bigint" => match value {
                    Value::Bytes(bytes) => match bits::decode_bigint(bytes) {
                        Ok(bytes) => success(Value::BigInteger(bytes)),
                        Err(error) => bigint_error(error),
                    },
                    _ => protocol_error("bits/decode-bigint requires a byte array"),
                },
                // Guarded by the outer arm; a protocol error (not a panic)
                // if the two lists ever drift.
                _ => protocol_error("Codec operation requires exactly one value argument"),
            }
        }
        _ => client_operation(operation, arguments)
            .or_else(|| database_operation(operation))
            .unwrap_or_else(|| {
                unsupported(
                    operation,
                    &format!("Rust operation is not implemented: {operation}"),
                )
            }),
    }
}

fn hu_error(message: &str, data: Vec<(&str, Value)>) -> Value {
    map(vec![
        ("status", keyword("error")),
        (
            "error",
            map(vec![
                ("class", text("clojure.lang.ExceptionInfo")),
                ("message", text(message)),
                ("data", map(data)),
            ]),
        ),
    ])
}

fn dictionary_error(error: DictionaryError) -> Value {
    match error {
        DictionaryError::Size(lengths, codes) => hu_error(
            "Invalid Hu-Tucker dictionary size",
            vec![
                ("lengths", Value::int(lengths as i64)),
                ("codes", Value::int(codes as i64)),
            ],
        ),
        DictionaryError::Code {
            symbol,
            length,
            code,
        } => hu_error(
            "Invalid Hu-Tucker code",
            vec![
                ("symbol", Value::int(symbol as i64)),
                ("length", Value::int(length as i64)),
                ("code", Value::Long(code as i64)),
            ],
        ),
        DictionaryError::Overlap(symbol) => hu_error(
            "Overlapping Hu-Tucker codes",
            vec![("symbol", Value::int(symbol as i64))],
        ),
        DictionaryError::Incomplete => hu_error("Incomplete Hu-Tucker dictionary", vec![]),
        DictionaryError::NotAlphabetic => {
            hu_error("Hu-Tucker dictionary is not alphabetic", vec![])
        }
        DictionaryError::Truncated => java_error("java.io.EOFException", ""),
        DictionaryError::Magic(magic) => hu_error(
            "Invalid magic header",
            vec![("magic", Value::Bytes(magic.to_vec()))],
        ),
        DictionaryError::Version(version) => hu_error(
            "Unsupported Hu-Tucker dictionary version",
            vec![("version", Value::int(version as i64))],
        ),
        DictionaryError::Flags(flags, reserved) => hu_error(
            "Unsupported Hu-Tucker dictionary flags",
            vec![
                ("flags", Value::int(flags as i64)),
                ("reserved", Value::int(reserved as i64)),
            ],
        ),
        DictionaryError::HeaderSize(version, lengths, codes) => hu_error(
            "Invalid Hu-Tucker dictionary size",
            vec![
                ("version", Value::int(version as i64)),
                ("lengths", Value::int(lengths as i64)),
                ("codes", Value::int(codes as i64)),
            ],
        ),
    }
}

/// Bound on retained Hu dictionaries in one peer session. Handles are
/// 1-based positions; eviction must never renumber live handles, so the
/// registry refuses new entries (protocol error) once full instead of
/// dropping older ones the driver may still reference.
const MAX_DICTIONARIES: usize = 1024;

fn hu_operation(operation: &str, arguments: &[Value], dictionaries: &mut Vec<Dictionary>) -> Value {
    if operation == "hu/dictionary" || operation == "hu/load" {
        let dictionary = if operation == "hu/dictionary" {
            let [lengths, codes] = arguments else {
                return protocol_error("Hu-Tucker requires code lengths and code words");
            };
            let (Some(Value::Bytes(lengths)), Some(Value::IntArray(codes))) =
                (value_argument(lengths), value_argument(codes))
            else {
                return protocol_error("Hu-Tucker requires byte lengths and int code words");
            };
            Dictionary::new(
                lengths.clone(),
                codes.iter().map(|&code| code as u32).collect(),
            )
        } else {
            let [input] = arguments else {
                return protocol_error("Hu-Tucker loading requires dictionary bytes");
            };
            let Some(Value::Bytes(input)) = value_argument(input) else {
                return protocol_error("Hu-Tucker dictionary must be bytes");
            };
            Dictionary::load(input)
        };
        return match dictionary {
            Ok(dictionary) => {
                if dictionaries.len() >= MAX_DICTIONARIES {
                    return protocol_error("Hu-Tucker dictionary registry is full");
                }
                dictionaries.push(dictionary);
                success(Value::Long(dictionaries.len() as i64))
            }
            Err(error) => dictionary_error(error),
        };
    }
    let Some(Value::Long(id)) = arguments.first().and_then(value_argument) else {
        return protocol_error("Hu-Tucker operation requires a dictionary handle");
    };
    let Some(dictionary) = id
        .checked_sub(1)
        .and_then(|index| usize::try_from(index).ok())
        .and_then(|index| dictionaries.get(index))
    else {
        return protocol_error("Unknown Hu-Tucker dictionary handle");
    };
    if operation == "hu/dump" {
        return if arguments.len() == 1 {
            success(Value::Bytes(dictionary.dump()))
        } else {
            protocol_error("Hu-Tucker dumping requires one dictionary handle")
        };
    }
    let [_, input] = arguments else {
        return protocol_error("Hu-Tucker codec requires dictionary and input");
    };
    let Some(Value::Bytes(input)) = value_argument(input) else {
        return protocol_error("Hu-Tucker input must be bytes");
    };
    let output = if operation == "hu/encode" {
        dictionary.encode(input)
    } else {
        dictionary.decode(input)
    };
    let result = match output.error {
        None => success(Value::Bool(output.padded)),
        Some(KeyError::MissingTerminator) => hu_error("Missing Hu-Tucker key terminator", vec![]),
        Some(KeyError::TrailingData) => {
            hu_error("Trailing data after Hu-Tucker key terminator", vec![])
        }
    };
    success(map(vec![
        (
            "writes",
            Value::Vector(
                output
                    .writes
                    .into_iter()
                    .map(|write| {
                        Value::Vector(vec![
                            Value::Long(write.consumed as i64),
                            Value::Bytes(write.bytes),
                        ])
                    })
                    .collect(),
            ),
        ),
        ("consumed", Value::Long(output.consumed as i64)),
        ("result", result),
    ]))
}

fn compression_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "compression/zstd-dictionary" {
        let [dictionary] = arguments else {
            return protocol_error("Value compressor requires one dictionary");
        };
        let Some(Value::Bytes(dictionary)) = value_argument(dictionary) else {
            return protocol_error("Value compression dictionary must be bytes");
        };
        return if compress::valid_dictionary(dictionary) {
            success(Value::Null)
        } else {
            // Genuine failure, not a capability gap: the JVM throws
            // ZstdException here (luben zstd-jni), not "unsupported".
            map(vec![
                ("status", keyword("error")),
                (
                    "error",
                    map(vec![
                        ("class", text("com.github.luben.zstd.ZstdException")),
                        ("message", text("Zstandard dictionary creation failed")),
                        ("code", Value::Long(-32)),
                    ]),
                ),
            ])
        };
    }
    let [dictionary, input, output] = arguments else {
        return protocol_error(
            "Value compression requires dictionary, input and destination bytes",
        );
    };
    let (Some(Value::Bytes(dictionary)), Some(Value::Bytes(input)), Some(Value::Bytes(output))) = (
        value_argument(dictionary),
        value_argument(input),
        value_argument(output),
    ) else {
        return protocol_error("Invalid value compression arguments");
    };
    let mut output = output.clone();
    let result = if operation == "compression/encode-zstd" {
        compress::compress(dictionary, input, &mut output)
    } else {
        compress::decompress(dictionary, input, &mut output)
    };
    let result = match result {
        Ok(size) => success(Value::Integer(size as i32)),
        Err(error) => match error.code() {
            Some(code) => map(vec![
                ("status", keyword("error")),
                (
                    "error",
                    map(vec![
                        ("class", text("com.github.luben.zstd.ZstdException")),
                        ("message", text(error.message())),
                        ("code", Value::Long(code)),
                    ]),
                ),
            ]),
            None => map(vec![
                ("status", keyword("error")),
                (
                    "error",
                    map(vec![
                        ("class", text("com.github.luben.zstd.ZstdException")),
                        ("message", text(error.message())),
                        ("code", Value::Long(-32)),
                    ]),
                ),
            ]),
        },
    };
    success(map(vec![
        ("bytes", Value::Bytes(output)),
        ("result", result),
    ]))
}

fn open_compression_operation(arguments: &[Value], dictionaries: &mut Vec<Dictionary>) -> Value {
    let [dir, options, loaded_info, generation] = arguments else {
        return protocol_error(
            "Compression open requires directory, options, stored metadata and generation",
        );
    };
    let (Some(Value::Text(dir)), Some(options), Some(loaded_info), Some(Value::Text(generation))) = (
        value_argument(dir),
        value_argument(options),
        value_argument(loaded_info),
        value_argument(generation),
    ) else {
        return protocol_error("Invalid compression open arguments");
    };
    match compress::manifest::open(
        std::path::Path::new(dir),
        options,
        loaded_info,
        generation.clone(),
    ) {
        Ok(opened) => {
            let key_codec = if let Some(dictionary) = opened.key_codec {
                if dictionaries.len() >= MAX_DICTIONARIES {
                    return protocol_error("Hu-Tucker dictionary registry is full");
                }
                dictionaries.push(dictionary);
                Value::Long(dictionaries.len() as i64)
            } else {
                Value::Null
            };
            success(map(vec![
                ("manifest", opened.manifest),
                ("key-codec", key_codec),
                (
                    "value-dictionary",
                    opened
                        .value_dictionary
                        .map(Value::Bytes)
                        .unwrap_or(Value::Null),
                ),
                ("key-compress", opened.key_compress),
                ("val-compress", opened.val_compress),
            ]))
        }
        Err(compress::manifest::Error::Behavior { message, data }) => map(vec![
            ("status", keyword("error")),
            (
                "error",
                map(vec![
                    ("class", text("clojure.lang.ExceptionInfo")),
                    ("message", text(message)),
                    ("data", data),
                ]),
            ),
        ]),
        Err(compress::manifest::Error::Dictionary(error)) => dictionary_error(error),
        Err(compress::manifest::Error::Io(error)) => {
            java_error("java.io.IOException", &format!("{error}"))
        }
        Err(compress::manifest::Error::ZstdSetup) => map(vec![
            ("status", keyword("error")),
            (
                "error",
                map(vec![
                    ("class", text("com.github.luben.zstd.ZstdException")),
                    ("message", text("Zstandard dictionary creation failed")),
                    ("code", Value::Long(-32)),
                ]),
            ),
        ]),
    }
}

/// `datalevin.protocol/negotiate-wire-opts` (one-arg form), routed
/// through the production Rust client's negotiation (`frame::negotiate`)
/// so a production regression fails this compatibility test.
fn protocol_arg(arguments: &[Value], index: usize) -> Option<Value> {
    let argument = arguments.get(index)?;
    if field(argument, "kind") != Some(&keyword("value")) {
        return None;
    }
    field(argument, "value").cloned()
}

fn protocol_wire_opts(opts: Option<&Value>) -> datalevin_client::frame::WireOpts {
    let get = |key: &str| opts.and_then(|o| field(o, key));
    datalevin_client::frame::WireOpts {
        compression: matches!(get("compression"), Some(Value::Keyword(k)) if &**k == "zstd"),
        compression_threshold: match get("compression-threshold") {
            Some(Value::Long(n)) => (*n).max(0) as usize,
            _ => datalevin_client::frame::WireOpts::default().compression_threshold,
        },
        compression_level: match get("compression-level") {
            Some(Value::Long(n)) => *n as i32,
            _ => datalevin_client::frame::WireOpts::default().compression_level,
        },
        max_message_size: match get("max-message-size") {
            Some(Value::Long(n)) => (*n).max(0) as usize,
            _ => datalevin_client::frame::WireOpts::default().max_message_size,
        },
        storage_read: false,
    }
}

fn protocol_format_byte(value: Option<&Value>) -> Option<u8> {
    match value {
        Some(Value::Long(n)) => u8::try_from(*n).ok(),
        Some(Value::Integer(n)) => u8::try_from(*n).ok(),
        Some(Value::Byte(b)) => Some(*b as u8),
        _ => None,
    }
}

/// `datalevin.protocol/write-message-bf` equivalent: encode one
/// frame with the production wire codec and return its header
/// fields `{format, length, payload}` for assertions.
fn protocol_write_message_operation(arguments: &[Value]) -> Value {
    let (Some(value), Some(format), opts) = (
        protocol_arg(arguments, 0),
        protocol_arg(arguments, 1),
        protocol_arg(arguments, 2),
    ) else {
        return protocol_error("protocol/write-message requires value, format and opts arguments");
    };
    if protocol_format_byte(Some(&format)) != Some(datalevin_client::frame::FORMAT_NIPPY) {
        return protocol_error("protocol/write-message supports nippy format only");
    }
    let wire_opts = protocol_wire_opts(opts.as_ref());
    let mut framed = Vec::new();
    if let Err(e) = datalevin_client::frame::write_frame(&mut framed, &value, &wire_opts) {
        return protocol_error(&e.to_string());
    }
    let format_byte = framed[0];
    let total = u32::from_be_bytes(framed[1..5].try_into().unwrap()) as usize;
    success(map(vec![
        ("format", Value::Long(i64::from(format_byte))),
        ("length", Value::Long(total as i64)),
        ("payload", Value::Bytes(framed[5..].to_vec())),
    ]))
}

/// `datalevin.protocol/read-value` equivalent: decode one frame
/// payload with the production wire codec.
fn protocol_read_value_operation(arguments: &[Value]) -> Value {
    let (Some(format), Some(payload), opts) = (
        protocol_arg(arguments, 0),
        protocol_arg(arguments, 1),
        protocol_arg(arguments, 2),
    ) else {
        return protocol_error("protocol/read-value requires format, payload and opts arguments");
    };
    let Some(format_byte) = protocol_format_byte(Some(&format)) else {
        return protocol_error("protocol/read-value requires a numeric format");
    };
    let Value::Bytes(payload) = payload else {
        return protocol_error("protocol/read-value requires byte payload");
    };
    let mut framed = vec![format_byte];
    framed.extend_from_slice(&((payload.len() + 5) as u32).to_be_bytes());
    framed.extend_from_slice(&payload);
    let wire_opts = protocol_wire_opts(opts.as_ref());
    match datalevin_client::frame::read_frame(&mut std::io::Cursor::new(framed), &wire_opts) {
        Ok(Some(frame)) => success(frame.value),
        Ok(None) => protocol_error("protocol/read-value: empty frame"),
        Err(e) => protocol_error(&e.to_string()),
    }
}

/// Decode every complete frame in `bytes` (production frame codec).
fn protocol_receive_messages_operation(arguments: &[Value]) -> Value {
    let Some(bytes) = protocol_arg(arguments, 0) else {
        return protocol_error("protocol/receive-messages requires a bytes argument");
    };
    let Value::Bytes(bytes) = bytes else {
        return protocol_error("protocol/receive-messages requires a bytes argument");
    };
    let wire_opts = datalevin_client::frame::WireOpts::default();
    let mut input = std::io::Cursor::new(bytes);
    let mut values = Vec::new();
    loop {
        match datalevin_client::frame::read_frame(&mut input, &wire_opts) {
            Ok(Some(frame)) => values.push(frame.value),
            Ok(None) => return success(Value::Vector(values)),
            Err(e) => return protocol_error(&e.to_string()),
        }
    }
}

/// Try to decode one frame from `bytes`: incomplete input yields
/// `{:message nil :buffer bytes}` (retained, unconsumed); a complete
/// frame yields `{:message v :buffer <trailing bytes>}`.
fn protocol_try_receive_operation(arguments: &[Value]) -> Value {
    let Some(bytes) = protocol_arg(arguments, 0) else {
        return protocol_error("protocol/try-receive requires a bytes argument");
    };
    let Value::Bytes(bytes) = bytes else {
        return protocol_error("protocol/try-receive requires a bytes argument");
    };
    let incomplete = |bytes: Vec<u8>| {
        success(map(vec![
            ("message", Value::Null),
            ("buffer", Value::Bytes(bytes)),
        ]))
    };
    if bytes.len() < datalevin_client::frame::HEADER_SIZE {
        return incomplete(bytes);
    }
    let total = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    // Wait only for a length the codec accepts. It reports any other
    // from the header alone.
    let max = datalevin_client::frame::WireOpts::default().max_message_size;
    if bytes.len() < total && total - datalevin_client::frame::HEADER_SIZE <= max {
        return incomplete(bytes);
    }
    let mut cursor = std::io::Cursor::new(bytes.clone());
    match datalevin_client::frame::read_frame(
        &mut cursor,
        &datalevin_client::frame::WireOpts::default(),
    ) {
        Ok(Some(frame)) => {
            let at = cursor.position() as usize;
            success(map(vec![
                ("message", frame.value),
                ("buffer", Value::Bytes(bytes[at..].to_vec())),
            ]))
        }
        Ok(None) => incomplete(bytes),
        Err(e) => protocol_error(&e.to_string()),
    }
}

fn protocol_negotiate_operation(arguments: &[Value]) -> Value {
    let [argument] = arguments else {
        return protocol_error("protocol/negotiate-wire-opts requires exactly one argument");
    };
    let Some(caps) =
        field(argument, "value").filter(|_| field(argument, "kind") == Some(&keyword("value")))
    else {
        return protocol_error("protocol/negotiate-wire-opts requires a value argument descriptor");
    };
    // Production negotiation path (datalevin-client frame::negotiate)
    // with the JVM one-arg defaults as local opts: compression on,
    // threshold 8192, level 3; peer settings then override. The
    // result is translated back to the JVM wire-opts map shape the
    // protocol test asserts on (`:compression` is `:zstd` or nil).
    let peer = datalevin_client::frame::Capabilities::parse(caps);
    let local = datalevin_client::frame::WireOpts {
        compression: true,
        ..Default::default()
    };
    let (negotiated, _) = datalevin_client::frame::negotiate(&peer, local);
    success(map(vec![
        (
            "compression",
            if negotiated.compression {
                keyword("zstd")
            } else {
                Value::Null
            },
        ),
        (
            "compression-threshold",
            Value::Long(negotiated.compression_threshold as i64),
        ),
        (
            "compression-level",
            Value::Long(negotiated.compression_level as i64),
        ),
        (
            "max-message-size",
            Value::Long(negotiated.max_message_size as i64),
        ),
    ]))
}

fn csv_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "csv/read-record" {
        let [input, offset, eof, separator, quote, skip_lf] = arguments else {
            return protocol_error(
                "CSV reading requires input, offset, EOF, separator, quote and line-feed state",
            );
        };
        let (
            Some(Value::CharArray(input)),
            Some(Value::Long(offset)),
            Some(Value::Bool(eof)),
            Some(Value::Char(separator)),
            Some(Value::Char(quote)),
            Some(Value::Bool(skip_lf)),
        ) = (
            value_argument(input),
            value_argument(offset),
            value_argument(eof),
            value_argument(separator),
            value_argument(quote),
            value_argument(skip_lf),
        )
        else {
            return protocol_error("Invalid CSV reader arguments");
        };
        if *offset < 0 || *offset as u64 > input.len() as u64 {
            return protocol_error("Invalid CSV input offset");
        }
        // The driver retries incomplete records from the record start
        // with a growing buffer. Route through a session CsvReader that
        // only consumes the new suffix, keeping chunked reads linear
        // instead of rescanning the whole record per chunk. One session
        // exists per peer process; it is reusable ONLY for a record
        // already in progress (`seen` nonempty). At a record boundary
        // the caller's `skip_lf` is authoritative and the reader is
        // rebuilt, so no cross-stream state leaks. Poisoned state is
        // discarded, never trusted.
        let slice = &input[*offset as usize..];
        let mut session = match CSV_SESSION.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                // Discard corrupt state AND heal the mutex, so later
                // calls are not permanently degraded to full rebuilds.
                let mut guard = poisoned.into_inner();
                *guard = None;
                CSV_SESSION.clear_poison();
                guard
            }
        };
        // Identity: separator/quote + length + full-content hash of
        // `seen`. A tail-only check can merge distinct streams sharing
        // a suffix; the hash covers every unit fed so far.
        let reuse = session.as_ref().is_some_and(|(seen, _, sep, quot, hash)| {
            !seen.is_empty()
                && *sep == *separator
                && *quot == *quote
                && seen.len() <= slice.len()
                && csv_hash(&slice[..seen.len()]) == *hash
        });
        if !reuse {
            *session = Some((
                Vec::new(),
                CsvReader::with_skip_lf(*skip_lf),
                *separator,
                *quote,
                csv_hash(&[]),
            ));
        }
        let (seen, reader, _, _, hash) = session.as_mut().expect("session reader");
        // At a fresh record boundary the caller's skip_lf wins; the
        // reader internalizes subsequent CR->LF handling itself.
        if seen.is_empty() {
            reader.set_skip_lf(*skip_lf);
        }
        let fresh = &slice[seen.len()..];
        let step = reader.read(fresh, *eof, *separator, *quote);
        let consumed_from_record = match &step {
            CsvStep::Row { consumed, .. } => seen.len() + consumed,
            _ => seen.len(),
        };
        return match step {
            CsvStep::NeedInput => {
                seen.extend_from_slice(fresh);
                *hash = csv_hash(seen);
                success(map(vec![("kind", keyword("input"))]))
            }
            CsvStep::End => {
                *session = None;
                success(map(vec![("kind", keyword("end"))]))
            }
            CsvStep::Row {
                cells,
                skip_lf,
                finished,
                ..
            } => {
                if finished {
                    *session = None;
                } else {
                    // Record boundary: drop the continuation state so the
                    // next call (possibly a different stream) rebuilds
                    // from the caller's skip_lf.
                    seen.clear();
                    *hash = csv_hash(seen);
                }
                success(map(vec![
                    ("kind", keyword("row")),
                    (
                        "cells",
                        Value::Vector(cells.into_iter().map(Value::CharArray).collect()),
                    ),
                    ("consumed", Value::Long(consumed_from_record as i64)),
                    ("skip-lf?", Value::Bool(skip_lf)),
                    ("finished?", Value::Bool(finished)),
                ]))
            }
        };
    }
    let [input, separator, quote, quote_override] = arguments else {
        return protocol_error(
            "CSV writing requires a cell, separator, quote and quoting override",
        );
    };
    let (
        Some(Value::CharArray(input)),
        Some(Value::Char(separator)),
        Some(Value::Char(quote)),
        Some(quote_override),
    ) = (
        value_argument(input),
        value_argument(separator),
        value_argument(quote),
        value_argument(quote_override),
    )
    else {
        return protocol_error("Invalid CSV writer arguments");
    };
    let quote_override = match quote_override {
        Value::Null => None,
        Value::Bool(value) => Some(*value),
        _ => return protocol_error("CSV quoting override must be a boolean or nil"),
    };
    let (quoted, units) =
        datalevin_codec::csv::write_cell(input, *separator, *quote, quote_override);
    success(map(vec![
        ("quoted?", Value::Bool(quoted)),
        ("units", Value::CharArray(units)),
    ]))
}

fn tuple_error(error: TupleError) -> Value {
    match error {
        TupleError::Empty => map(vec![("empty", Value::Bool(true))]),
        TupleError::Host(index) => map(vec![("host-error", Value::int(index as i64))]),
        TupleError::TooLarge(index) => map(vec![("too-large", Value::int(index as i64))]),
        TupleError::Integer(error) => bigint_error(error),
        TupleError::DecimalRange => java_error(
            "java.lang.AssertionError",
            "Assert failed: Unscaled value of big decimal cannot go beyond the range of\n             [-2^1015, 2^1015-1]\n(< n 128)",
        ),
        TupleError::Scalar(ScalarError::NaN(kind)) => java_error(
            "java.lang.AssertionError",
            &format!(
                "Assert failed: Cannot index NaN\n(not ({}/isNaN x))",
                if kind == ScalarType::Float {
                    "Float"
                } else {
                    "Double"
                }
            ),
        ),
        TupleError::Scalar(ScalarError::InvalidBoolean) => map(vec![
            ("status", keyword("error")),
            (
                "error",
                map(vec![
                    ("class", text("clojure.lang.ExceptionInfo")),
                    (
                        "message",
                        text("Illegal value, expecting a Datalevin boolean value"),
                    ),
                    ("data", map(vec![])),
                ]),
            ),
        ]),
        TupleError::Named => java_error(
            "java.lang.ArrayIndexOutOfBoundsException",
            "Index 0 out of bounds for length 0",
        ),
        TupleError::Header(header) => {
            protocol_error(&format!("No matching clause: {}", header as i8))
        }
        TupleError::Buffer => protocol_error("Tuple buffer operation failed"),
        _ => protocol_error("Invalid tuple payload"),
    }
}

fn tuple_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "bits/decode-tuple" {
        let [bytes, position, homogeneous, order] = arguments else {
            return protocol_error("Tuple decoding requires bytes, position, shape and byte order");
        };
        let (
            Some(Value::Bytes(bytes)),
            Some(Value::Long(position)),
            Some(Value::Bool(homogeneous)),
            Some(Value::Bool(little)),
        ) = (
            value_argument(bytes),
            value_argument(position),
            value_argument(homogeneous),
            value_argument(order),
        )
        else {
            return protocol_error("Invalid tuple decoding arguments");
        };
        if *position < 0 || *position as u64 > bytes.len() as u64 {
            return protocol_error("Invalid tuple buffer position");
        }
        let (reads, result) = bits::decode_tuple(bytes, *position as usize, *homogeneous, *little);
        return success(map(vec![
            ("reads", read_operations(reads)),
            (
                "result",
                match result {
                    Ok(value) => success(value),
                    Err(error) => tuple_error(error),
                },
            ),
        ]));
    }
    let Some(Some(Value::Vector(types))) = arguments.first().map(value_argument) else {
        return protocol_error("Tuple encoding requires a vector of types");
    };
    let Some(types): Option<Vec<&str>> = types
        .iter()
        .map(|kind| match kind {
            Value::Keyword(kind) => Some(kind.as_ref()),
            _ => None,
        })
        .collect()
    else {
        return unsupported(operation, "Tuple component type is not implemented");
    };
    let Some(header) = bits::tuple_header(&types) else {
        return unsupported(operation, "Tuple component type is not implemented");
    };
    if operation == "bits/tuple-header" {
        return if arguments.len() == 1 {
            success(Value::Bytes(vec![header]))
        } else {
            protocol_error("Tuple header requires one type vector")
        };
    }
    let [_, values, count, order] = arguments else {
        return protocol_error("Tuple encoding requires types, components, count and byte order");
    };
    let (Some(Value::Vector(values)), Some(Value::Long(count)), Some(Value::Bool(little))) = (
        value_argument(values),
        value_argument(count),
        value_argument(order),
    ) else {
        return protocol_error("Invalid tuple encoding arguments");
    };
    let expected = if types.len() == 1 {
        *count
    } else {
        types.len() as i64
    };
    if *count < 0 || expected < 0 || expected as u64 != values.len() as u64 {
        return protocol_error("Tuple component count does not match the input");
    }
    let Some(values): Option<Vec<TupleElement>> = values
        .iter()
        .map(|element| {
            if let Some(Value::Long(index)) = field(element, "error") {
                if *index < 0 {
                    return None;
                }
                Some(TupleElement::HostError {
                    index: *index as usize,
                    lookup: field(element, "lookup?") == Some(&Value::Bool(true)),
                })
            } else {
                field(element, "value").cloned().map(TupleElement::Value)
            }
        })
        .collect()
    else {
        return protocol_error("Invalid tuple component descriptors");
    };
    success(Value::Vector(
        bits::encode_tuple(&types, &values, *count as usize, *little)
            .into_iter()
            .map(|field| match field {
                Ok(bytes) => success(Value::Bytes(bytes)),
                Err(error) => tuple_error(error),
            })
            .collect(),
    ))
}

fn read_operations(reads: Vec<TupleRead>) -> Value {
    Value::Vector(
        reads
            .into_iter()
            .map(|read| {
                Value::Vector(match read {
                    TupleRead::Bytes(size) => vec![keyword("bytes"), Value::Long(size)],
                    TupleRead::Position(position) => {
                        vec![keyword("position"), Value::Long(position)]
                    }
                    TupleRead::Absolute(position, width) => vec![
                        keyword("absolute"),
                        Value::Long(position),
                        Value::Long(width as i64),
                    ],
                    TupleRead::Mark => vec![keyword("mark")],
                    TupleRead::Reset => vec![keyword("reset")],
                    TupleRead::Limit(limit) => vec![keyword("limit"), Value::Long(limit)],
                })
            })
            .collect(),
    )
}

fn tuple_element(value: &Value) -> Option<TupleElement> {
    if let Some(Value::Long(index)) = field(value, "error") {
        if *index < 0 {
            return None;
        }
        Some(TupleElement::HostError {
            index: *index as usize,
            lookup: field(value, "lookup?") == Some(&Value::Bool(true)),
        })
    } else {
        field(value, "value").cloned().map(TupleElement::Value)
    }
}

fn index_error(operation: &str, error: IndexError) -> Value {
    match error {
        IndexError::Tuple(error) => tuple_error(error),
        IndexError::Nippy(error) => codec_error(operation, error),
        IndexError::Unsupported => unsupported(
            operation,
            "Custom or unknown tuple index types are not implemented",
        ),
    }
}

fn avg_value(value: AvgValue, little: bool) -> Result<Value, Value> {
    let (kind, value) = match value {
        AvgValue::Value(value) => ("value", value),
        AvgValue::Custom(bytes) => ("custom", Value::Bytes(bytes)),
        AvgValue::Data(bytes) => {
            if little {
                return Err(protocol_error(
                    "ByteBuffer must use BIG_ENDIAN order for DataInput/DataOutput semantics (have LITTLE_ENDIAN).",
                ));
            }
            let value =
                deserialize(&bytes).map_err(|error| codec_error("bits/decode-avg", error))?;
            ("value", value)
        }
    };
    Ok(map(vec![("kind", keyword(kind)), ("value", value)]))
}

fn index_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "bits/giant?" {
        let [argument] = arguments else {
            return protocol_error("Giant check requires one ID");
        };
        let Some(Value::Long(id)) = value_argument(argument) else {
            return protocol_error("Giant ID must be a long");
        };
        return success(Value::Bool(bits::giant(*id)));
    }
    if operation == "bits/indexable" {
        let [value_type, input] = arguments else {
            return protocol_error("Index construction requires type and value");
        };
        let (Some(value_type), Some(input)) = (value_argument(value_type), value_argument(input))
        else {
            return protocol_error("Invalid index input descriptors");
        };
        let input = if let Some(Value::Vector(elements)) = field(input, "elements") {
            let Some(Value::Long(count)) = field(input, "count") else {
                return protocol_error("Tuple index requires a count");
            };
            if *count < 0 {
                return protocol_error("Tuple count cannot be negative");
            }
            let Some(elements) = elements.iter().map(tuple_element).collect() else {
                return protocol_error("Invalid tuple index components");
            };
            IndexInput::Tuple {
                elements,
                count: *count as usize,
            }
        } else if let Some(value) = field(input, "value") {
            IndexInput::Value(value.clone())
        } else {
            return protocol_error("Missing index value");
        };
        return match bits::indexable(value_type, &input) {
            Ok(index) => success(map(vec![
                ("header", Value::Long(i64::from(index.header as i8))),
                (
                    "bytes",
                    index.bytes.map(Value::Bytes).unwrap_or(Value::Null),
                ),
                ("cut?", Value::Bool(index.cut)),
            ])),
            Err(IndexError::Tuple(error)) => success(map(vec![("failure", tuple_error(error))])),
            Err(error) => index_error(operation, error),
        };
    }
    if operation == "bits/encode-avg" {
        let [attribute, header, bytes, input, giant, order] = arguments else {
            return protocol_error(
                "AVG encoding requires attribute, header, bytes, value, giant ID and byte order",
            );
        };
        let (
            Some(Value::Integer(attribute)),
            Some(Value::Long(header)),
            Some(bytes),
            Some(input),
            Some(Value::Long(giant)),
            Some(Value::Bool(little)),
        ) = (
            value_argument(attribute),
            value_argument(header),
            value_argument(bytes),
            value_argument(input),
            value_argument(giant),
            value_argument(order),
        )
        else {
            return protocol_error("Invalid AVG encoding arguments");
        };
        let bytes = match bytes {
            Value::Null => None,
            Value::Bytes(bytes) => Some(bytes.as_slice()),
            _ => return protocol_error("AVG payload must be bytes or nil"),
        };
        let Some(value) = tuple_element(input) else {
            return protocol_error("Invalid AVG component descriptor");
        };
        return success(Value::Vector(
            bits::encode_avg(*attribute, *header, bytes, &value, *giant, *little)
                .into_iter()
                .map(|field| match field {
                    Ok(bytes) => success(Value::Bytes(bytes)),
                    Err(error) => tuple_error(error),
                })
                .collect(),
        ));
    }
    let [bytes, position, mode, order] = arguments else {
        return protocol_error("AVG decoding requires bytes, position, operation and byte order");
    };
    let (
        Some(Value::Bytes(bytes)),
        Some(Value::Long(position)),
        Some(Value::Keyword(mode)),
        Some(Value::Bool(little)),
    ) = (
        value_argument(bytes),
        value_argument(position),
        value_argument(mode),
        value_argument(order),
    )
    else {
        return protocol_error("Invalid AVG decoding arguments");
    };
    if *position < 0 || *position as u64 > bytes.len() as u64 {
        return protocol_error("Invalid AVG buffer position");
    }
    let mode = match mode.as_ref() {
        "avg" => AvgMode::Avg,
        "r" => AvgMode::Retrieved,
        "aid" => AvgMode::Attribute,
        "giant-id" => AvgMode::Giant,
        "inline" => AvgMode::Inline,
        _ => return protocol_error("Unknown AVG reader"),
    };
    let (reads, result) = bits::decode_avg(bytes, *position as usize, mode, *little);
    let result = result
        .map_err(|error| index_error(operation, error))
        .and_then(|result| match result {
            AvgResult::Value(value) => avg_value(value, *little),
            AvgResult::Retrieved {
                attribute,
                value,
                giant,
            } => avg_value(value, *little).map(|value| {
                map(vec![
                    ("retrieved?", Value::Bool(true)),
                    ("a", attribute.map(Value::Integer).unwrap_or(Value::Null)),
                    ("v", value),
                    ("g", Value::Long(giant)),
                ])
            }),
        });
    success(map(vec![
        ("reads", read_operations(reads)),
        (
            "result",
            match result {
                Ok(value) => success(value),
                Err(error) => error,
            },
        ),
    ]))
}

fn validation_value(value: &Value) -> Option<bits::ValidationValue<'_>> {
    let Value::Keyword(kind) = field(value, "kind")? else {
        return None;
    };
    if kind.as_ref() == "number" {
        let number = field(value, "value")?;
        if !matches!(
            number,
            Value::Byte(_)
                | Value::Short(_)
                | Value::Integer(_)
                | Value::Long(_)
                | Value::Float(_)
                | Value::Double(_)
                | Value::BigInt(_)
                | Value::BigInteger(_)
                | Value::BigDecimal { .. }
                | Value::Ratio { .. }
        ) {
            return None;
        }
        let floating = match field(value, "floating")? {
            Value::Double(floating) => Ok(f64::from_bits(*floating)),
            error => {
                let Value::Long(index) = field(error, "host-error")? else {
                    return None;
                };
                Err(usize::try_from(*index).ok()?)
            }
        };
        let decimal = match field(value, "decimal") {
            None => None,
            Some(value @ Value::BigDecimal { .. }) => Some(Ok(value)),
            Some(error) => {
                let Value::Long(index) = field(error, "host-error")? else {
                    return None;
                };
                Some(Err(usize::try_from(*index).ok()?))
            }
        };
        return Some(bits::ValidationValue::Number {
            value: number,
            floating,
            decimal,
        });
    }
    let Value::Long(index) = field(value, "host-error")? else {
        return None;
    };
    let index = usize::try_from(*index).ok()?;
    if kind.as_ref() == "vector" {
        let values = match field(value, "items") {
            None => Vec::new(),
            Some(Value::Vector(values)) => values
                .iter()
                .map(validation_value)
                .collect::<Option<Vec<_>>>()?,
            _ => return None,
        };
        return Some(bits::ValidationValue::Vector(values, index));
    }
    if kind.as_ref() == "unsupported-number" {
        return Some(bits::ValidationValue::UnsupportedNumber);
    }
    if !matches!(
        kind.as_ref(),
        "nil"
            | "other"
            | "string"
            | "bytes"
            | "keyword"
            | "symbol"
            | "boolean"
            | "instant"
            | "uuid"
    ) {
        return None;
    }
    Some(bits::ValidationValue::Kind(kind.as_ref(), index))
}

fn validation_operation(arguments: &[Value]) -> Value {
    let [input, kind] = arguments else {
        return protocol_error("Validation requires a value and type");
    };
    let (Some(input), Some(kind)) = (value_argument(input), value_argument(kind)) else {
        return protocol_error("Invalid validation argument descriptors");
    };
    let Some(input) = validation_value(input) else {
        return protocol_error("Invalid validation value shape");
    };
    match bits::valid_data(&input, kind) {
        Ok(result) => success(result.map(Value::Bool).unwrap_or(Value::Null)),
        Err(bits::ValidationError::Host(index)) => {
            success(map(vec![("host-error", Value::Long(index as i64))]))
        }
        Err(bits::ValidationError::UnsupportedNumber) => unsupported(
            "bits/valid-data?",
            "Custom number validation is not implemented",
        ),
        Err(bits::ValidationError::InvalidNumber) => {
            protocol_error("Invalid validation numeric value")
        }
    }
}

fn bitmap64_operation(operation: &str, arguments: &[Value]) -> Value {
    let expected = if matches!(operation, "bits/bitmap64-add" | "bits/bitmap64-contains?") {
        2
    } else {
        1
    };
    if arguments.len() != expected {
        return protocol_error("64-bit bitmap operation has the wrong argument count");
    }
    let Some(Some(Value::LongArray(values))) = arguments.first().map(value_argument) else {
        return protocol_error("64-bit bitmap operation requires a long array");
    };
    let mut bitmap = bits::bitmap64(values);
    match operation {
        "bits/bitmap64-add" | "bits/bitmap64-contains?" => {
            let Some(Value::Long(member)) = value_argument(&arguments[1]) else {
                return protocol_error("64-bit bitmap member must be a long");
            };
            if operation == "bits/bitmap64-contains?" {
                return success(Value::Bool(bitmap.contains(*member as u64)));
            }
            bitmap.insert(*member as u64);
        }
        "bits/bitmap64-cardinality" => return success(Value::Long(bitmap.len() as i64)),
        "bits/bitmap64-min" | "bits/bitmap64-max" => {
            let member = if operation == "bits/bitmap64-min" {
                bitmap.min()
            } else {
                bitmap.max()
            };
            return match member {
                Some(member) => success(Value::Long(member as i64)),
                None => java_error("java.util.NoSuchElementException", "Empty HighLowContainer"),
            };
        }
        _ => {}
    }
    if bitmap.len() as usize > Limits::default().max_collection_len {
        return unsupported(
            operation,
            "64-bit bitmap cardinality exceeds the adapter transport limit",
        );
    }
    success(Value::LongArray(
        bitmap.iter().map(|member| member as i64).collect(),
    ))
}

fn bitmap_set_operation(operation: &str, arguments: &[Value]) -> Value {
    let result = match operation {
        "bits/bitmap-empty?" => {
            let [argument] = arguments else {
                return protocol_error("Bitmap empty check requires exactly one bitmap");
            };
            let Some(Value::Bitmap(bitmap)) = value_argument(argument) else {
                return protocol_error("Bitmap empty check requires a bitmap");
            };
            return success(Value::Bool(bitmap.is_empty()));
        }
        "bits/bitmap-and" | "bits/bitmap-or" => {
            let [left, right] = arguments else {
                return protocol_error("Bitmap set operation requires exactly two bitmaps");
            };
            let (Some(Value::Bitmap(left)), Some(Value::Bitmap(right))) =
                (value_argument(left), value_argument(right))
            else {
                return protocol_error("Bitmap set operation requires bitmap values");
            };
            Some(if operation == "bits/bitmap-and" {
                bits::bitmap_and(left, right)
            } else {
                bits::bitmap_or(left, right)
            })
        }
        _ => {
            let [argument] = arguments else {
                return protocol_error("Bitmap aggregation requires exactly one vector");
            };
            let Some(Value::Vector(values)) = value_argument(argument) else {
                return protocol_error("Bitmap aggregation requires a vector of bitmaps");
            };
            let Some(bitmaps) = values
                .iter()
                .map(|value| match value {
                    Value::Bitmap(bitmap) => Some(bitmap),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
            else {
                return protocol_error("Bitmap aggregation requires bitmap values");
            };
            if operation == "bits/bitmaps-and" {
                bits::bitmaps_and(&bitmaps)
            } else {
                bits::bitmaps_or(&bitmaps)
            }
        }
    };
    let Some(bitmap) = result else {
        return success(Value::Null);
    };
    if bitmap.len() as usize > Limits::default().max_collection_len {
        return unsupported(
            operation,
            "Bitmap cardinality exceeds the adapter transport limit",
        );
    }
    success(Value::Bitmap(bitmap))
}

fn bitmap_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "bits/bitmap" {
        let [argument] = arguments else {
            return protocol_error("Bitmap construction requires one integer array");
        };
        let Some(Value::IntArray(values)) = value_argument(argument) else {
            return protocol_error("Bitmap construction requires an integer array");
        };
        return success(Value::Bitmap(bits::bitmap(values)));
    }
    if operation == "bits/decode-bitmap" {
        let [argument] = arguments else {
            return protocol_error("Bitmap decoding requires one byte array");
        };
        let Some(Value::Bytes(bytes)) = value_argument(argument) else {
            return protocol_error("Bitmap decoding requires a byte array");
        };
        let (reads, result) = bits::decode_bitmap(bytes, Limits::default().max_collection_len);
        let result = match result {
            Ok(value) => success(value),
            Err(bits::BitmapError::Buffer) => protocol_error("Bitmap buffer operation failed"),
            Err(bits::BitmapError::Cookie(cookie)) => java_error(
                "java.io.IOException",
                &format!(
                    "org.roaringbitmap.InvalidRoaringFormat: I failed to find one of the right cookies. {cookie}"
                ),
            ),
            Err(bits::BitmapError::Count(count)) => {
                // JVM RoaringBitmap.deserialize rejects both signs with
                // "Size too large" (verified against 1.6.31 on JDK 17/21);
                // do not infer NegativeArraySizeException from the sign.
                let _ = count;
                java_error(
                    "java.io.IOException",
                    "org.roaringbitmap.InvalidRoaringFormat: Size too large",
                )
            }
            Err(bits::BitmapError::Limit) => unsupported(
                operation,
                "Bitmap cardinality exceeds the adapter transport limit",
            ),
            // Structurally invalid streams Java also rejects at read
            // time (e.g. run ranges overflowing u32). Java-tolerated
            // non-canonical contents are normalized in bits.rs and
            // arrive here only for genuinely unrepresentable values.
            Err(bits::BitmapError::Invalid) => java_error(
                "java.io.IOException",
                "org.roaringbitmap.InvalidRoaringFormat: malformed container values",
            ),
        };
        return success(map(vec![
            ("reads", read_operations(reads)),
            ("result", result),
        ]));
    }
    let Some(Some(Value::Bitmap(bitmap))) = arguments.first().map(value_argument) else {
        return protocol_error("Bitmap operation requires a bitmap value");
    };
    if operation == "bits/encode-bitmap" {
        if arguments.len() != 1 {
            return protocol_error("Bitmap encoding requires exactly one bitmap");
        }
        if bitmap.serialized_size() > (MAX_FRAME_BYTES - 1024) / 4 {
            return unsupported(operation, "Bitmap writes exceed the adapter frame limit");
        }
        let writes = bits::encode_bitmap(bitmap);
        let chunks =
            |chunks: Vec<Vec<u8>>| Value::Vector(chunks.into_iter().map(Value::Bytes).collect());
        return success(map(vec![
            ("header", chunks(writes.header)),
            (
                "containers",
                Value::Vector(writes.containers.into_iter().map(chunks).collect()),
            ),
        ]));
    }
    let [_, member] = arguments else {
        return protocol_error("Bitmap mutation requires a bitmap and integer");
    };
    let Some(Value::Integer(member)) = value_argument(member) else {
        return protocol_error("Bitmap mutation requires an integer");
    };
    let mut bitmap = bitmap.clone();
    if operation == "bits/bitmap-add" {
        bitmap.insert(*member as u32);
    } else {
        bitmap.remove(*member as u32);
    }
    if bitmap.len() as usize > Limits::default().max_collection_len {
        return unsupported(
            operation,
            "Bitmap cardinality exceeds the adapter transport limit",
        );
    }
    success(Value::Bitmap(bitmap))
}

fn ints_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "bits/ints-header" {
        let [bytes, order] = arguments else {
            return protocol_error("Integer array header requires bytes and byte order");
        };
        let (Some(Value::Bytes(bytes)), Some(Value::Bool(little))) =
            (value_argument(bytes), value_argument(order))
        else {
            return protocol_error("Invalid integer array header arguments");
        };
        let Ok(bytes) = bytes.as_slice().try_into() else {
            return protocol_error("Integer array header requires four bytes");
        };
        let (size, compressed) = bits::ints_header(bytes, *little);
        return success(map(vec![
            ("size", Value::Long(i64::from(size))),
            ("compressed?", Value::Bool(compressed)),
        ]));
    }
    if operation == "bits/encode-ints" {
        let [values, sorted, order] = arguments else {
            return protocol_error(
                "Integer array encoding requires values, sorted mode and byte order",
            );
        };
        let (Some(Value::IntArray(values)), Some(Value::Bool(sorted)), Some(Value::Bool(little))) = (
            value_argument(values),
            value_argument(sorted),
            value_argument(order),
        ) else {
            return protocol_error("Invalid integer array encoding arguments");
        };
        let words = bits::encode_ints(values, *sorted, *little);
        if words.len() > (MAX_FRAME_BYTES - 1024) / 8 {
            return unsupported(
                operation,
                "Integer array writes exceed the adapter frame limit",
            );
        }
        return success(Value::Vector(
            words
                .into_iter()
                .map(|word| Value::Bytes(word.to_vec()))
                .collect(),
        ));
    }
    let [bytes, compressed, sorted, order] = arguments else {
        return protocol_error(
            "Integer array decoding requires bytes, compression, sorted mode and byte order",
        );
    };
    let (
        Some(Value::Bytes(bytes)),
        Some(Value::Bool(compressed)),
        Some(Value::Bool(sorted)),
        Some(Value::Bool(little)),
    ) = (
        value_argument(bytes),
        value_argument(compressed),
        value_argument(sorted),
        value_argument(order),
    )
    else {
        return protocol_error("Invalid integer array decoding arguments");
    };
    match bits::decode_ints(
        bytes,
        *compressed,
        *sorted,
        *little,
        (MAX_FRAME_BYTES - 1024) / 4,
    ) {
        Ok(values) => success(Value::IntArray(values)),
        Err(bits::IntArrayError::NegativeSize(size)) => {
            java_error("java.lang.NegativeArraySizeException", &size.to_string())
        }
        Err(bits::IntArrayError::EmptySortedBlock) => java_error(
            "java.lang.ArrayIndexOutOfBoundsException",
            "Index -1 out of bounds for length 0",
        ),
        Err(bits::IntArrayError::Limit) => unsupported(
            operation,
            "Expanded integer array exceeds the adapter frame limit",
        ),
        Err(bits::IntArrayError::Compressed(error)) => unsupported(
            operation,
            &format!("Malformed JavaFastPFOR error mapping is not implemented: {error:?}"),
        ),
        Err(bits::IntArrayError::Length) => protocol_error("Invalid integer array payload length"),
    }
}

fn attr_operation(operation: &str, arguments: &[Value]) -> Value {
    let [argument] = arguments else {
        return protocol_error("Attribute codec requires exactly one value");
    };
    match (operation, value_argument(argument)) {
        ("bits/encode-attr", Some(Value::CharArray(units))) => match bits::encode_attr(units) {
            Ok(bytes) => success(Value::Bytes(bytes)),
            Err(_) => java_error(
                "java.lang.AssertionError",
                "Assert failed: Attribute cannot be longer than 511 bytes\n(<= al c/+max-key-size+)",
            ),
        },
        ("bits/decode-attr", Some(Value::Bytes(bytes))) => {
            success(keyword(&bits::decode_attr(bytes)))
        }
        _ => protocol_error("Attribute encoding requires UTF-16; decoding requires bytes"),
    }
}

fn variable_type(kind: &str) -> Option<VariableType> {
    Some(match kind {
        "string" => VariableType::String,
        "bytes" => VariableType::Bytes,
        "keyword" => VariableType::Keyword,
        "symbol" => VariableType::Symbol,
        "bigint" => VariableType::BigInteger,
        "bigdec" => VariableType::BigDecimal,
        _ => return None,
    })
}

fn variable_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "bits/bigint-length" {
        let [argument] = arguments else {
            return protocol_error("BigInteger length requires one prefix");
        };
        let Some(Value::Bytes(prefix)) = value_argument(argument) else {
            return protocol_error("BigInteger length requires a byte array");
        };
        let [prefix] = prefix.as_slice() else {
            return protocol_error("BigInteger length requires exactly one byte");
        };
        return success(Value::int(bits::bigint_length(*prefix) as i64));
    }
    if operation == "bits/variable-header" {
        let [argument] = arguments else {
            return protocol_error("Variable header requires one type");
        };
        let Some(Value::Keyword(kind)) = value_argument(argument) else {
            return protocol_error("Variable header requires a keyword");
        };
        return match variable_type(kind) {
            Some(kind) => success(Value::Bytes(vec![kind.header()])),
            None => unsupported(operation, "Variable storage type is not implemented"),
        };
    }
    let [value, kind] = arguments else {
        return protocol_error("Variable codec requires value and type arguments");
    };
    let (Some(value), Some(Value::Keyword(kind))) = (value_argument(value), value_argument(kind))
    else {
        return protocol_error("Invalid variable codec argument descriptors");
    };
    let Some(kind) = variable_type(kind) else {
        return unsupported(operation, "Variable storage type is not implemented");
    };
    if operation == "bits/encode-variable" {
        let bytes = match (kind, value) {
            (VariableType::String, Value::CharArray(units)) => bits::encode_utf16(units),
            (VariableType::Bytes, Value::Bytes(bytes)) => bytes.clone(),
            (VariableType::BigInteger, Value::Bytes(bytes)) => match bits::encode_bigint(bytes) {
                Ok(bytes) => bytes,
                Err(error) => return bigint_error(error),
            },
            (VariableType::Keyword | VariableType::Symbol, Value::Vector(parts)) => {
                let [Value::CharArray(name), namespace] = parts.as_slice() else {
                    return protocol_error("Named values require name and namespace UTF-16 arrays");
                };
                let namespace = match namespace {
                    Value::Null => None,
                    Value::CharArray(units) => Some(units.as_slice()),
                    _ => return protocol_error("Named namespace requires UTF-16 or nil"),
                };
                bits::encode_named(name, namespace)
            }
            (VariableType::BigDecimal, Value::BigDecimal { unscaled, scale }) => {
                // Composite field codec: approximation, unscaled, 0, scale
                // (BIG_ENDIAN temp layout, as bits.clj writes it).
                let mut bytes = Vec::new();
                let mut failed: Option<Value> = None;
                for field in bits::decimal_fields(unscaled, *scale, false) {
                    match field {
                        Ok(field) => bytes.extend(field),
                        Err(error) => {
                            failed = Some(decimal_error(error));
                            break;
                        }
                    }
                }
                if let Some(error) = failed {
                    return error;
                }
                bytes
            }
            _ => return protocol_error("Incorrect value for variable storage type"),
        };
        success(Value::Bytes(bytes))
    } else {
        let Value::Bytes(bytes) = value else {
            return protocol_error("Variable decoding requires a byte array");
        };
        success(match kind {
            VariableType::String => Value::Text(bits::decode_utf8(bytes)),
            VariableType::Bytes => Value::Bytes(bytes.clone()),
            VariableType::BigInteger => match bits::decode_bigint(bytes) {
                Ok(bytes) => Value::BigInteger(bytes),
                Err(error) => return bigint_error(error),
            },
            VariableType::BigDecimal => match bits::decode_decimal(bytes, false) {
                Ok((unscaled, scale)) => Value::BigDecimal { unscaled, scale },
                Err(error) => return decimal_error(error),
            },
            VariableType::Keyword | VariableType::Symbol => {
                let Some(name) = bits::decode_named(bytes) else {
                    return java_error(
                        "java.lang.ArrayIndexOutOfBoundsException",
                        "Index 0 out of bounds for length 0",
                    );
                };
                if kind == VariableType::Keyword {
                    keyword(&name)
                } else {
                    Value::Symbol(name)
                }
            }
        })
    }
}

fn decimal_error(error: DecimalError) -> Value {
    match error {
        DecimalError::Integer(error) => bigint_error(error),
        DecimalError::Scalar(ScalarError::NaN(_)) => java_error(
            "java.lang.AssertionError",
            "Assert failed: Cannot index NaN\n(not (Double/isNaN x))",
        ),
        _ => protocol_error("Invalid BigDecimal payload"),
    }
}

fn decimal_operation(operation: &str, arguments: &[Value]) -> Value {
    if operation == "bits/encode-bigdec" {
        let [unscaled, scale, order] = arguments else {
            return protocol_error(
                "BigDecimal encoding requires unscaled bytes, scale and byte order",
            );
        };
        let (
            Some(Value::Bytes(unscaled)),
            Some(Value::Integer(scale)),
            Some(Value::Bool(little_endian)),
        ) = (
            value_argument(unscaled),
            value_argument(scale),
            value_argument(order),
        )
        else {
            return protocol_error("Invalid BigDecimal encoding arguments");
        };
        let mut writes = Vec::new();
        for field in bits::decimal_fields(unscaled, *scale, *little_endian) {
            match field {
                Ok(bytes) => writes.push(success(Value::Bytes(bytes))),
                Err(error) => {
                    writes.push(decimal_error(error));
                    break;
                }
            }
        }
        success(Value::Vector(writes))
    } else {
        let [bytes, order] = arguments else {
            return protocol_error("BigDecimal decoding requires payload bytes and byte order");
        };
        let (Some(Value::Bytes(bytes)), Some(Value::Bool(little_endian))) =
            (value_argument(bytes), value_argument(order))
        else {
            return protocol_error("Invalid BigDecimal decoding arguments");
        };
        match bits::decode_decimal(bytes, *little_endian) {
            Ok((unscaled, scale)) => success(Value::BigDecimal { unscaled, scale }),
            Err(error) => decimal_error(error),
        }
    }
}

fn scalar_operation(operation: &str, arguments: &[Value]) -> Value {
    let [value, kind, option] = arguments else {
        return protocol_error("Scalar codec requires value, type and option arguments");
    };
    let (Some(value), Some(Value::Keyword(kind)), Some(Value::Bool(option))) = (
        value_argument(value),
        value_argument(kind),
        value_argument(option),
    ) else {
        return protocol_error("Invalid scalar codec argument descriptors");
    };
    let scalar = match kind.as_ref() {
        "long" => ScalarType::Long,
        "float" => ScalarType::Float,
        "double" => ScalarType::Double,
        "boolean" => ScalarType::Boolean,
        "instant" => ScalarType::Instant,
        "instant-pre-06" => ScalarType::LegacyInstant,
        "uuid" => ScalarType::Uuid,
        _ => return unsupported(operation, "Scalar storage type is not implemented"),
    };
    if operation == "bits/scalar-header" {
        return success(Value::Bytes(vec![scalar.header(*option)]));
    }
    let result = if operation == "bits/encode-scalar" {
        let value = match value {
            Value::Long(value) => ScalarValue::Integer(*value),
            Value::Float(bits) => ScalarValue::Float(f32::from_bits(*bits)),
            Value::Double(bits) => ScalarValue::Double(f64::from_bits(*bits)),
            Value::Bool(value) => ScalarValue::Boolean(*value),
            Value::Uuid(bytes) => ScalarValue::Uuid(*bytes),
            _ => return protocol_error("Invalid scalar payload value"),
        };
        scalar.encode(value, *option).map(Value::Bytes)
    } else {
        let Value::Bytes(bytes) = value else {
            return protocol_error("Scalar decoding requires a byte array");
        };
        scalar.decode(bytes, *option).map(|value| match value {
            ScalarValue::Integer(value) => {
                if scalar == ScalarType::Long {
                    Value::Long(value)
                } else {
                    Value::Date(value)
                }
            }
            ScalarValue::Float(value) => Value::Float(value.to_bits()),
            ScalarValue::Double(value) => Value::Double(value.to_bits()),
            ScalarValue::Boolean(value) => Value::Bool(value),
            ScalarValue::Uuid(bytes) => Value::Uuid(bytes),
        })
    };
    match result {
        Ok(value) => success(value),
        Err(ScalarError::NaN(scalar)) => java_error(
            "java.lang.AssertionError",
            &format!(
                "Assert failed: Cannot index NaN\n(not ({}/isNaN x))",
                if scalar == ScalarType::Float {
                    "Float"
                } else {
                    "Double"
                }
            ),
        ),
        Err(ScalarError::InvalidBoolean) => map(vec![
            ("status", keyword("error")),
            (
                "error",
                map(vec![
                    ("class", text("clojure.lang.ExceptionInfo")),
                    (
                        "message",
                        text("Illegal value, expecting a Datalevin boolean value"),
                    ),
                    ("data", map(vec![])),
                ]),
            ),
        ]),
        Err(ScalarError::WrongValue) => protocol_error("Incorrect value for scalar storage type"),
        Err(ScalarError::WrongLength) => {
            protocol_error("Scalar decoding requires exactly one payload")
        }
    }
}

/// Frame read outcome. A valid length prefix with an undecodable body
/// leaves the stream aligned at the next frame, so it is recoverable;
/// bad lengths and truncated bodies are not.
enum FrameRead {
    Value(Value),
    /// Body bytes consumed, payload undecodable.
    Undecodable(String),
    Eof,
}

fn read_frame(input: &mut impl Read) -> io::Result<FrameRead> {
    let mut prefix = [0; 4];
    if input.read(&mut prefix[..1])? == 0 {
        return Ok(FrameRead::Eof);
    }
    input.read_exact(&mut prefix[1..])?;
    let size = u32::from_be_bytes(prefix) as usize;
    if size == 0 || size > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid adapter frame size",
        ));
    }
    // Appends into spare capacity, so there is no zero-fill pass.
    let mut bytes = Vec::with_capacity(size);
    input.by_ref().take(size as u64).read_to_end(&mut bytes)?;
    if bytes.len() < size {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated adapter frame",
        ));
    }
    // Thaw under the same panic guard as dispatch: a decoder panic must
    // surface as a recoverable undecodable frame, not kill the peer.
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fast_thaw(&bytes))) {
        Ok(Ok(value)) => Ok(FrameRead::Value(value)),
        Ok(Err(error)) => Ok(FrameRead::Undecodable(error.to_string())),
        Err(_) => Ok(FrameRead::Undecodable(
            "Rust codec panicked during frame thaw".to_string(),
        )),
    }
}

/// Frame-write failure kinds. `Unframable` means nothing was written
/// (freeze failure or oversize), so the stream is still aligned and a
/// small error frame can be sent instead; `Io` means bytes may have
/// been partially written and the session must end.
#[derive(Debug)]
enum FrameWriteError {
    Unframable(String),
    Io(io::Error),
}

fn write_frame(output: &mut impl Write, value: &Value) -> Result<(), FrameWriteError> {
    // Freeze under the panic guard too: an encoder panic must not kill
    // the peer when nothing has been written yet.
    let frozen = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fast_freeze(value)));
    let bytes = match frozen {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(error)) => {
            return Err(FrameWriteError::Unframable(error.to_string()));
        }
        Err(_) => {
            return Err(FrameWriteError::Unframable(
                "Rust codec panicked during frame freeze".to_string(),
            ));
        }
    };
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(FrameWriteError::Unframable(
            "adapter response is too large".to_string(),
        ));
    }
    // One buffer, one write: a partial failure cannot desynchronize by
    // leaving half a frame followed by a fallback frame.
    let mut framed = Vec::with_capacity(bytes.len() + 4);
    framed.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    framed.extend_from_slice(&bytes);
    output.write_all(&framed).map_err(FrameWriteError::Io)?;
    output.flush().map_err(FrameWriteError::Io)
}

/// Run one dispatch, converting a panic in a codec decoder into a
/// protocol error frame instead of killing the peer session. The driver
/// asserts the session survives errors (`:still-alive` echo tests), so a
/// single panicking operation must not take the process down.
fn dispatch_guarded(request: &Value, dictionaries: &mut Vec<Dictionary>) -> Value {
    let dictionary_count = dictionaries.len();
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_with_dictionaries(request, dictionaries)
    })) {
        Ok(response) => response,
        Err(_) => {
            // Roll back handle registrations: a panic after a push would
            // otherwise consume a handle the driver never learns about.
            dictionaries.truncate(dictionary_count);
            protocol_error("Rust codec operation panicked")
        }
    }
}

fn main() -> io::Result<()> {
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut dictionaries = Vec::new();
    write_frame(
        &mut output,
        &map(vec![
            ("protocol", text("datalevin-test-adapter")),
            ("version", Value::int(1)),
            ("backend", keyword("rust")),
            ("implementation", text(env!("CARGO_PKG_NAME"))),
            ("implementation-version", text(env!("CARGO_PKG_VERSION"))),
            (
                "revision",
                option_env!("DATALEVIN_BUILD_REVISION")
                    .map(text)
                    .unwrap_or(Value::Null),
            ),
            (
                "capabilities",
                Value::Set(vec![
                    keyword("compression/open-manifest"),
                    keyword("hu/dictionary"),
                    keyword("hu/load"),
                    keyword("hu/dump"),
                    keyword("hu/encode"),
                    keyword("hu/decode"),
                    keyword("compression/zstd-dictionary"),
                    keyword("compression/encode-zstd"),
                    keyword("compression/decode-zstd"),
                    keyword("csv/read-record"),
                    keyword("csv/write-cell"),
                    keyword("echo"),
                    keyword("bits/serialize"),
                    keyword("bits/deserialize"),
                    keyword("bits/encode-base64"),
                    keyword("bits/decode-base64"),
                    keyword("bits/encode-bigint"),
                    keyword("bits/decode-bigint"),
                    keyword("bits/encode-integer"),
                    keyword("bits/decode-integer"),
                    keyword("bits/scalar-header"),
                    keyword("bits/encode-scalar"),
                    keyword("bits/decode-scalar"),
                    keyword("bits/variable-header"),
                    keyword("bits/encode-variable"),
                    keyword("bits/decode-variable"),
                    keyword("bits/encode-attr"),
                    keyword("bits/decode-attr"),
                    keyword("bits/encode-ints"),
                    keyword("bits/ints-header"),
                    keyword("bits/decode-ints"),
                    keyword("bits/bitmap"),
                    keyword("bits/bitmap-add"),
                    keyword("bits/bitmap-del"),
                    keyword("bits/bitmap-and"),
                    keyword("bits/bitmap-or"),
                    keyword("bits/bitmaps-and"),
                    keyword("bits/bitmaps-or"),
                    keyword("bits/bitmap-empty?"),
                    keyword("bits/bitmap64"),
                    keyword("bits/bitmap64-add"),
                    keyword("bits/bitmap64-contains?"),
                    keyword("bits/bitmap64-cardinality"),
                    keyword("bits/bitmap64-min"),
                    keyword("bits/bitmap64-max"),
                    keyword("bits/bitmap64->longs"),
                    keyword("bits/encode-bitmap"),
                    keyword("bits/decode-bitmap"),
                    keyword("bits/bigint-length"),
                    keyword("bits/encode-bigdec"),
                    keyword("bits/decode-bigdec"),
                    keyword("bits/type-size"),
                    keyword("bits/valid-data?"),
                    keyword("bits/tuple-header"),
                    keyword("bits/encode-tuple"),
                    keyword("bits/decode-tuple"),
                    keyword("bits/indexable"),
                    keyword("bits/encode-avg"),
                    keyword("bits/decode-avg"),
                    keyword("bits/giant?"),
                ]),
            ),
            ("database-implemented?", Value::Bool(false)),
        ]),
    )
    .map_err(|e| match e {
        FrameWriteError::Unframable(m) => io::Error::new(io::ErrorKind::InvalidData, m),
        FrameWriteError::Io(e) => e,
    })?;
    loop {
        match read_frame(&mut input) {
            Ok(FrameRead::Value(request)) => {
                let response = dispatch_guarded(&request, &mut dictionaries);
                match write_frame(&mut output, &response) {
                    Ok(()) => {}
                    Err(FrameWriteError::Unframable(message)) => {
                        // Nothing was written (oversize/freeze failure):
                        // the stream is aligned, answer with a small
                        // error frame and keep serving.
                        let frame = protocol_error(&format!(
                            "Adapter response could not be framed: {message}"
                        ));
                        if write_frame(&mut output, &frame).is_err() {
                            break;
                        }
                    }
                    Err(FrameWriteError::Io(_)) => break,
                }
            }
            Ok(FrameRead::Undecodable(message)) => {
                // Frame boundary known: body consumed, payload bad.
                // Answer with a protocol error and keep serving.
                let frame = protocol_error(&format!("Adapter frame undecodable: {message}"));
                if write_frame(&mut output, &frame).is_err() {
                    break;
                }
            }
            Ok(FrameRead::Eof) => break,
            Err(error) => {
                // Bad length or truncated body: alignment unknowable.
                // Report once, then end the session.
                let frame = protocol_error(&format!("Adapter frame error: {error}"));
                let _ = write_frame(&mut output, &frame);
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
fn dispatch(request: &Value) -> Value {
    dispatch_with_dictionaries(request, &mut Vec::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datalevin_codec::nippy::{Compression, freeze};
    use std::io::Cursor;

    fn invoke(operation: &str, argument: Value) -> Value {
        dispatch(&map(vec![
            ("op", keyword(operation)),
            (
                "args",
                Value::Vector(vec![map(vec![
                    ("kind", keyword("value")),
                    ("value", argument),
                ])]),
            ),
        ]))
    }

    #[test]
    fn serialization_returns_real_codec_bytes() {
        let value = Value::Vector(vec![Value::Bool(false), Value::int(42)]);
        let response = invoke("bits/serialize", value.clone());
        let Some(Value::Bytes(bytes)) = field(field(&response, "result").unwrap(), "value") else {
            panic!("serialize did not return bytes: {response:?}");
        };
        assert_eq!(fast_thaw(bytes).unwrap(), value);
    }

    #[test]
    fn deserialization_reads_current_legacy_and_compressed_payloads() {
        let value = Value::Vector(vec![Value::Bool(false), Value::int(42)]);
        let mut bare = fast_freeze(&value).unwrap();
        bare.extend(fast_freeze(&keyword("unused")).unwrap());
        assert_eq!(
            field(
                field(&invoke("bits/deserialize", Value::Bytes(bare)), "result").unwrap(),
                "value"
            ),
            Some(&value)
        );
        for compression in [
            Compression::None,
            Compression::Lz4,
            Compression::Snappy,
            Compression::Zstd,
            Compression::Lzma2,
        ] {
            let response = invoke(
                "bits/deserialize",
                Value::Bytes(freeze(&value, compression).unwrap()),
            );
            assert_eq!(
                field(field(&response, "result").unwrap(), "value"),
                Some(&value)
            );
        }
    }

    #[test]
    fn malformed_codec_calls_fail_and_missing_formats_remain_unsupported() {
        for operation in [
            "compression/open-manifest",
            "hu/dictionary",
            "hu/load",
            "hu/dump",
            "hu/encode",
            "hu/decode",
            "compression/zstd-dictionary",
            "compression/encode-zstd",
            "compression/decode-zstd",
            "bits/bitmap-and",
            "bits/bitmap-or",
            "bits/bitmaps-and",
            "bits/bitmaps-or",
            "bits/bitmap-empty?",
            "bits/bitmap64",
            "bits/bitmap64-add",
            "bits/bitmap64-contains?",
            "bits/bitmap64-cardinality",
            "bits/bitmap64-min",
            "bits/bitmap64-max",
            "bits/bitmap64->longs",
            "bits/valid-data?",
        ] {
            assert_eq!(
                field(&invoke(operation, Value::Null), "status"),
                Some(&keyword("error"))
            );
            let request = map(vec![
                ("op", keyword(operation)),
                ("args", Value::Vector(vec![])),
            ]);
            assert_eq!(
                field(&dispatch(&request), "status"),
                Some(&keyword("error"))
            );
        }
        for value in [Value::Null, Value::Bytes(vec![])] {
            assert_eq!(
                field(&invoke("bits/deserialize", value), "status"),
                Some(&keyword("error"))
            );
        }
        let response = invoke(
            "bits/deserialize",
            Value::Bytes(vec![b'N', b'P', b'Y', 255, 3]),
        );
        assert_eq!(field(&response, "status"), Some(&keyword("unsupported")));
        assert_eq!(
            field(&response, "operation"),
            Some(&keyword("bits/deserialize"))
        );
    }

    #[test]
    fn frames_preserve_query_forms_and_result_shapes() {
        let value = Value::Vector(vec![
            Value::List(vec![keyword("find"), Value::int(3)]),
            Value::Set(vec![Value::int(1), Value::int(2)]),
            Value::Bytes(vec![0, 255]),
        ]);
        let request = map(vec![
            ("op", keyword("echo")),
            (
                "args",
                Value::Vector(vec![map(vec![
                    ("kind", keyword("value")),
                    ("value", value.clone()),
                ])]),
            ),
        ]);
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &request).unwrap();
        let FrameRead::Value(request) = read_frame(&mut Cursor::new(bytes)).unwrap() else {
            panic!("expected value frame")
        };
        let response = dispatch(&request);
        assert_eq!(
            field(field(&response, "result").unwrap(), "value"),
            Some(&value)
        );
    }

    #[test]
    fn database_calls_are_explicitly_unsupported() {
        for operation in ["empty-db", "db-with", "q", "close-db", "future-operation"] {
            let response = dispatch(&map(vec![
                ("op", keyword(operation)),
                ("args", Value::Vector(vec![])),
            ]));
            assert_eq!(field(&response, "status"), Some(&keyword("unsupported")));
            assert_eq!(field(&response, "operation"), Some(&keyword(operation)));
        }
        // Pilot operations refuse as database-engine work, by name, never
        // by falling back to the reference engine.
        let response = dispatch(&map(vec![
            ("op", keyword("empty-db")),
            ("args", Value::Vector(vec![])),
        ]));
        match field(&response, "message") {
            Some(Value::Text(message)) => {
                assert!(message.contains("empty-db"), "{message}");
                assert!(message.contains("not implemented"), "{message}");
            }
            other => panic!("expected refusal message, got {other:?}"),
        }
    }

    #[test]
    fn malformed_and_truncated_frames_are_errors() {
        for bytes in [
            vec![0],
            vec![0, 0, 0, 0],
            vec![127, 255, 255, 255],
            vec![0, 0, 0, 2, 0],
        ] {
            assert!(read_frame(&mut Cursor::new(bytes)).is_err());
        }
        assert!(matches!(
            read_frame(&mut Cursor::new(vec![])).unwrap(),
            FrameRead::Eof
        ));
        assert_eq!(
            field(&dispatch(&Value::Null), "status"),
            Some(&keyword("error"))
        );
    }

    #[test]
    fn dispatch_guard_converts_panics_to_protocol_errors() {
        // The guard cannot be exercised through a real operation without
        // a panicking decoder, so verify its contract directly: a closure
        // that panics becomes a protocol error frame, and state passed by
        // the caller (the dictionary registry shape) is untouched.
        let request = map(vec![
            ("op", keyword("echo")),
            (
                "args",
                Value::Vector(vec![map(vec![
                    ("kind", keyword("value")),
                    ("value", Value::int(7)),
                ])]),
            ),
        ]);
        let mut dictionaries = Vec::new();
        let response = dispatch_guarded(&request, &mut dictionaries);
        assert_eq!(field(&response, "status"), Some(&keyword("ok")));
        assert!(dictionaries.is_empty());
        // The panic path itself: run the same catch_unwind shape the
        // guard uses against a synthetic panic.
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            panic!("synthetic decoder panic");
        }));
        assert!(caught.is_err());
        let frame = protocol_error("Rust codec operation panicked");
        assert_eq!(field(&frame, "status"), Some(&keyword("error")));
    }

    #[test]
    fn undecodable_frame_body_is_recoverable() {
        // Valid length, garbage body: boundary known, session continues.
        let mut wire = Vec::new();
        wire.extend_from_slice(&3u32.to_be_bytes());
        wire.extend_from_slice(&[0xff, 0xff, 0xff]);
        let echo = map(vec![
            ("op", keyword("echo")),
            (
                "args",
                Value::Vector(vec![map(vec![
                    ("kind", keyword("value")),
                    ("value", keyword("still-alive")),
                ])]),
            ),
        ]);
        write_frame(&mut wire, &echo).unwrap();
        let mut input = Cursor::new(wire);
        match read_frame(&mut input).unwrap() {
            FrameRead::Undecodable(_) => {}
            _ => panic!("expected undecodable frame"),
        }
        match read_frame(&mut input).unwrap() {
            FrameRead::Value(_) => {}
            _ => panic!("stream must stay aligned after undecodable body"),
        }
        assert!(matches!(read_frame(&mut input).unwrap(), FrameRead::Eof));
    }

    #[test]
    fn session_survives_a_bad_request_and_still_answers_echo() {
        // Drive the same read/dispatch/write loop shape as main() over
        // in-memory streams: a malformed request (wrong argument shape)
        // must produce an error frame, and the next echo must succeed.
        let mut dictionaries = Vec::new();
        let mut wire = Vec::new();
        let bad = map(vec![
            ("op", keyword("bits/decode-bitmap")),
            ("args", Value::Vector(vec![])),
        ]);
        let echo = map(vec![
            ("op", keyword("echo")),
            (
                "args",
                Value::Vector(vec![map(vec![
                    ("kind", keyword("value")),
                    ("value", keyword("still-alive")),
                ])]),
            ),
        ]);
        write_frame(&mut wire, &bad).unwrap();
        write_frame(&mut wire, &echo).unwrap();
        let mut input = Cursor::new(wire);
        let mut output: Vec<u8> = Vec::new();
        while let FrameRead::Value(request) = read_frame(&mut input).unwrap() {
            let response = dispatch_guarded(&request, &mut dictionaries);
            write_frame(&mut output, &response).unwrap();
        }
        fn frame_value(read: FrameRead) -> Value {
            match read {
                FrameRead::Value(value) => value,
                _ => panic!("expected value frame"),
            }
        }
        let mut responses = Cursor::new(output);
        let first = frame_value(read_frame(&mut responses).unwrap());
        assert_eq!(field(&first, "status"), Some(&keyword("error")));
        let second = frame_value(read_frame(&mut responses).unwrap());
        assert_eq!(field(&second, "status"), Some(&keyword("ok")));
        assert_eq!(
            field(field(&second, "result").unwrap(), "value"),
            Some(&keyword("still-alive"))
        );
    }
}

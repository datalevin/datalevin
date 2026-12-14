//! Index reads, explain and full-text search for the client bundle,
//! each a direct call on the public facade.

use super::{
    ClientState, arg_public, arg_text, arg_value, facade_error, from_public, handle_id,
    handle_kind, java_error, protocol_error, success, to_public,
};
use datalevin::{Datom, Index, Keyword, KvRange};
use datalevin_codec::nippy::Value;
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

type Outcome = datalevin::Result<datalevin::Value>;

fn finish(outcome: Outcome) -> Value {
    match outcome {
        Ok(value) => from_public(&value).map_or_else(|error| error, success),
        Err(error) => facade_error(&error),
    }
}

fn datoms(result: datalevin::Result<Vec<Datom>>) -> Outcome {
    result.map(|datoms| datalevin::Value::Vector(datoms.into_iter().map(Into::into).collect()))
}

fn closed(what: &str) -> Value {
    java_error(
        "java.lang.IllegalStateException",
        &format!("{what} is closed"),
    )
}

fn entry<'a>(map: &'a Value, name: &str) -> Option<&'a Value> {
    match map {
        Value::Map(entries) => entries
            .iter()
            .find(|(key, _)| matches!(key, Value::Keyword(key) if key.as_ref() == name))
            .map(|(_, value)| value),
        _ => None,
    }
}

/// Separate `:client-opts` from the options the server gets.
pub(super) fn split_client_opts(opts: Option<Value>) -> (Option<Value>, Option<Value>) {
    let client_opts = opts
        .as_ref()
        .and_then(|opts| entry(opts, "client-opts"))
        .cloned();
    let opts = opts.map(|opts| match opts {
        Value::Map(mut entries) => {
            entries.retain(
                |(key, _)| !matches!(key, Value::Keyword(key) if key.as_ref() == "client-opts"),
            );
            Value::Map(entries)
        }
        other => other,
    });
    (opts, client_opts)
}

/// The JVM client's options. One this client has no setting for is an
/// error, so that a test cannot pass with its options ignored.
pub(super) fn client_config(
    addr: &str,
    username: Option<String>,
    password: Option<String>,
    opts: Option<&Value>,
) -> Result<datalevin::ClientConfig, Value> {
    let mut config = datalevin::ClientConfig {
        addr: addr.to_string(),
        username,
        password,
        timeout: Duration::from_secs(30),
        ..datalevin::ClientConfig::default()
    };
    let entries = match opts {
        None | Some(Value::Null) => return Ok(config),
        Some(Value::Map(entries)) => entries,
        Some(_) => return Err(protocol_error("client options must be a map")),
    };
    for (key, value) in entries {
        let Value::Keyword(key) = key else {
            return Err(protocol_error("client option names must be keywords"));
        };
        let refused = || protocol_error(&format!("unsupported client option :{key} {value:?}"));
        let number = match value {
            Value::Long(n) => Some(*n),
            Value::Integer(n) => Some(i64::from(*n)),
            _ => None,
        };
        let size = || {
            number
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(refused)
        };
        match key.as_ref() {
            "pool-size" => config.pool_size = size()?,
            "time-out" => config.timeout = Duration::from_millis(size()? as u64),
            "wire-compression" => {
                config.wire.compression = match value {
                    Value::Keyword(kind) if kind.as_ref() == "zstd" => true,
                    Value::Keyword(kind) if kind.as_ref() == "none" => false,
                    _ => return Err(refused()),
                }
            }
            "wire-compression-threshold" => config.wire.compression_threshold = size()?,
            "wire-compression-level" => {
                config.wire.compression_level = number
                    .and_then(|n| i32::try_from(n).ok())
                    .ok_or_else(refused)?
            }
            "max-message-size" => config.wire.max_message_size = size()?,
            _ => return Err(refused()),
        }
    }
    Ok(config)
}

/// A change subscription, whose events wait here to be asked for.
pub(super) struct EventQueue {
    subscription: datalevin::Subscription,
    events: Receiver<datalevin::DbEvent>,
}

fn event_value(event: datalevin::DbEvent) -> datalevin::Value {
    use datalevin::Value::{Keyword as Kw, Map, String as Text};
    let kw = |name: &str| Kw(Keyword::from(name));
    let (kind, db_name) = match event {
        datalevin::DbEvent::Changed { db_name } => ("db-changed", db_name),
        datalevin::DbEvent::Failed { db_name, .. } => ("subscription-error", db_name),
        _ => ("unknown", String::new()),
    };
    Map(vec![(kw("type"), kw(kind)), (kw("db-name"), Text(db_name))])
}

/// Subscriptions, and requests on a bare client with no open store.
fn session(state: &mut ClientState, operation: &str, arguments: &[Value]) -> Result<Value, Value> {
    let long = |id: u64| success(Value::Long(id as i64));
    let id = match arg_value(arguments, 0) {
        Some(Value::Long(id)) => *id as u64,
        _ => 0,
    };
    Ok(match operation {
        "listen-db" => {
            let (db_id, db) = arg_value(arguments, 0)
                .and_then(|handle| handle_id(handle, "db"))
                .and_then(|id| Some((id, state.databases.get(&id)?)))
                .ok_or_else(|| closed("database"))?;
            let (sender, events) = channel();
            let subscription = db
                .on_change(move |event| {
                    let _ = sender.send(event);
                })
                .map_err(|error| facade_error(&error))?;
            let id = state.id();
            let queue = EventQueue {
                subscription,
                events,
            };
            state.subscriptions.insert(id, (db_id, queue));
            long(id)
        }
        "next-db-event" => {
            let (_, queue) = state
                .subscriptions
                .get(&id)
                .ok_or_else(|| closed("subscription"))?;
            let wait = match arg_value(arguments, 1) {
                Some(Value::Long(ms)) => Duration::from_millis(*ms as u64),
                _ => return Err(protocol_error("expected a wait in milliseconds")),
            };
            finish(Ok(queue
                .events
                .recv_timeout(wait)
                .map_or(datalevin::Value::Nil, event_value)))
        }
        "unlisten-db" => {
            let (_, queue) = state
                .subscriptions
                .remove(&id)
                .ok_or_else(|| closed("subscription"))?;
            queue.subscription.stop();
            success(Value::Null)
        }
        "new-client" => {
            let addr = arg_text(arguments, 0).ok_or_else(|| protocol_error("missing address"))?;
            let config = client_config(
                &addr,
                arg_text(arguments, 1),
                arg_text(arguments, 2),
                arg_value(arguments, 3),
            )?;
            let client = datalevin_client::Client::connect(config)
                .map_err(|error| facade_error(&error.into()))?;
            let id = state.id();
            state.clients.insert(id, client);
            long(id)
        }
        "normal-request" => {
            let client = state.clients.get(&id).ok_or_else(|| closed("client"))?;
            let (Some(Value::Keyword(kind)), Some(args)) =
                (arg_value(arguments, 1), arg_value(arguments, 2))
            else {
                return Err(protocol_error("a request needs a type and arguments"));
            };
            let request = datalevin_client::Request::new(kind.as_ref()).with("args", args.clone());
            match client.request(&request) {
                Ok(datalevin_client::Response::Complete(value)) => success(value),
                Ok(datalevin_client::Response::Error(error)) | Err(error) => {
                    facade_error(&error.into())
                }
                Ok(other) => protocol_error(&format!("unexpected response {other:?}")),
            }
        }
        _ => {
            if let Some(client) = state.clients.remove(&id) {
                client.close();
            }
            success(Value::Null)
        }
    })
}

/// Run one expression on the store a handle names. `Database` and
/// `Transaction` have the same read methods but no common type.
macro_rules! on_store {
    ($state:expr, $handle:expr, |$store:ident| $body:expr) => {{
        let in_tx = handle_kind($handle, "txn");
        match handle_id($handle, if in_tx { "id" } else { "db" }) {
            None => Err(protocol_error("invalid store handle")),
            Some(id) if in_tx => match $state.transactions.get(&id) {
                Some($store) => Ok($body),
                None => Err(closed("transaction")),
            },
            Some(id) => match $state.databases.get(&id) {
                Some($store) => Ok($body),
                None => Err(closed("database")),
            },
        }
    }};
}

fn public(arguments: &[Value], index: usize) -> Result<datalevin::Value, Value> {
    Ok(arg_public(arguments, index)?.unwrap_or(datalevin::Value::Nil))
}

/// `[handle index c1 c2 c3 n]`, every argument after the index optional.
fn scan(state: &ClientState, operation: &str, arguments: &[Value]) -> Result<Value, Value> {
    let handle = arg_value(arguments, 0).ok_or_else(|| protocol_error("scan needs a handle"))?;
    let index = match arg_value(arguments, 1) {
        Some(Value::Keyword(name)) if name.as_ref() == "eav" => Index::Eav,
        Some(Value::Keyword(name)) if name.as_ref() == "ave" => Index::Ave,
        _ => return Err(protocol_error("scan needs the :eav or :ave index")),
    };
    let components = (2..arguments.len().min(5))
        .map(|i| public(arguments, i))
        .collect::<Result<Vec<_>, _>>()?;
    let limit = match arg_value(arguments, 5) {
        None | Some(Value::Null) => None,
        Some(Value::Long(n)) if *n >= 0 => Some(*n as usize),
        Some(_) => return Err(protocol_error("scan limit must be a non-negative long")),
    };
    on_store!(state, handle, |store| finish(datoms(match operation {
        "datoms" => store.datoms(index, &components, limit),
        "seek-datoms" => store.seek_datoms(index, &components, limit),
        _ => store.rseek_datoms(index, &components, limit),
    })))
}

fn search(state: &ClientState, operation: &str, arguments: &[Value]) -> Result<Value, Value> {
    let id = arg_value(arguments, 0)
        .and_then(|handle| handle_id(handle, "id"))
        .ok_or_else(|| protocol_error("search needs an engine handle"))?;
    let (_, engine) = state
        .search_engines
        .get(&id)
        .ok_or_else(|| closed("search engine"))?;
    let nil = |()| datalevin::Value::Nil;
    Ok(finish(match operation {
        "search-add-doc" => {
            let text = arg_text(arguments, 2)
                .ok_or_else(|| protocol_error("a document needs its text"))?;
            engine.add_doc(&public(arguments, 1)?, &text).map(nil)
        }
        "search-remove-doc" => engine.remove_doc(&public(arguments, 1)?).map(nil),
        "search-clear-docs" => engine.clear_docs().map(nil),
        "search-doc-indexed" => engine
            .doc_indexed(&public(arguments, 1)?)
            .map(datalevin::Value::Bool),
        "search-doc-count" => engine.doc_count().map(datalevin::Value::Long),
        _ => engine
            .search(&public(arguments, 1)?, arg_public(arguments, 2)?.as_ref())
            .map(datalevin::Value::Vector),
    }))
}

/// Run one expression on the KV store or KV transaction of a handle.
macro_rules! on_kv {
    ($state:expr, $handle:expr, |$store:ident| $body:expr) => {{
        let id = handle_id($handle, "id").ok_or_else(|| protocol_error("invalid KV handle"))?;
        if handle_kind($handle, "kv-txn") {
            let $store = $state
                .kv_transactions
                .get(&id)
                .ok_or_else(|| closed("KV transaction"))?;
            $body
        } else {
            let $store = $state
                .kv_databases
                .get(&id)
                .ok_or_else(|| closed("KV store"))?;
            $body
        }
    }};
}

fn pair_value((key, value): (datalevin::Value, datalevin::Value)) -> datalevin::Value {
    datalevin::Value::Vector(vec![key, value])
}

fn pair_values(pairs: Vec<(datalevin::Value, datalevin::Value)>) -> datalevin::Value {
    datalevin::Value::Vector(pairs.into_iter().map(pair_value).collect())
}

fn number(n: u64) -> datalevin::Value {
    datalevin::Value::Long(n as i64)
}

/// `[handle dbi & args]`, with args in the order of the JVM function.
fn kv(state: &ClientState, operation: &str, arguments: &[Value]) -> Result<Value, Value> {
    let handle = arg_value(arguments, 0).ok_or_else(|| protocol_error("missing KV handle"))?;
    let dbi = arg_text(arguments, 1).ok_or_else(|| protocol_error("missing DBI name"))?;
    let dbi = dbi.as_str();
    let arg = |i| public(arguments, i);
    let range = |i| KvRange::try_from(&arg(i)?).map_err(|error| facade_error(&error));
    let size = |i| match arg_value(arguments, i) {
        Some(Value::Long(n)) if *n >= 0 => Ok(*n as usize),
        _ => Err(protocol_error("expected a non-negative long")),
    };
    let list = |i| match arg(i)? {
        datalevin::Value::Vector(items) | datalevin::Value::List(items) => Ok(items),
        _ => Err(protocol_error("expected a list of values")),
    };
    let nil = |()| datalevin::Value::Nil;
    Ok(finish(on_kv!(state, handle, |store| match operation {
        "kv-get-range" => store
            .range(dbi, &range(2)?, &arg(3)?, &arg(4)?)
            .map(pair_values),
        "kv-range-seq" => store
            .range_iter(dbi, range(2)?, &arg(3)?, &arg(4)?)
            .and_then(|pairs| pairs.batch_size(size(5).unwrap_or(100)).collect())
            .map(pair_values),
        "kv-get-first-n" => store
            .first_n(dbi, size(2)?, &range(3)?, &arg(4)?, &arg(5)?)
            .map(pair_values),
        "kv-get-values" => store
            .get_values(dbi, &list(2)?, &arg(3)?, &arg(4)?)
            .map(|values| datalevin::Value::Vector(values.into_iter().map(Into::into).collect())),
        "kv-key-range" => store
            .key_range(dbi, &range(2)?, &arg(3)?)
            .map(datalevin::Value::Vector),
        "kv-key-range-count" => store.key_range_count(dbi, &range(2)?, &arg(3)?).map(number),
        "kv-range-count" => store.range_count(dbi, &range(2)?, &arg(3)?).map(number),
        "kv-entries" => store.entries(dbi).map(number),
        "kv-put-list-items" => store
            .put_list_items(dbi, &arg(2)?, &list(3)?, &arg(4)?, &arg(5)?)
            .map(nil),
        "kv-del-list-items" => store
            .del_list_items(dbi, &arg(2)?, &list(3)?, &arg(4)?, &arg(5)?)
            .map(nil),
        "kv-get-list" => store
            .list(dbi, &arg(2)?, &arg(3)?, &arg(4)?)
            .map(datalevin::Value::Vector),
        "kv-list-count" => store.list_count(dbi, &arg(2)?, &arg(3)?).map(number),
        "kv-in-list" => store
            .in_list(dbi, &arg(2)?, &arg(3)?, &arg(4)?, &arg(5)?)
            .map(datalevin::Value::Bool),
        "kv-list-range" => store
            .list_range(dbi, &range(2)?, &arg(3)?, &range(4)?, &arg(5)?)
            .map(pair_values),
        "kv-list-range-first-n" => store
            .list_range_first_n(dbi, size(2)?, &range(3)?, &arg(4)?, &range(5)?, &arg(6)?)
            .map(pair_values),
        _ => {
            return Err(super::unsupported(
                operation,
                "Operation is not exposed by the Rust adapter",
            ));
        }
    })))
}

fn run(
    state: &mut ClientState,
    operation: &str,
    arguments: &[Value],
) -> Option<Result<Value, Value>> {
    let handle = arg_value(arguments, 0)?;
    Some(match operation {
        "datoms" | "seek-datoms" | "rseek-datoms" => scan(state, operation, arguments),
        "index-range" => (|| {
            let Some(Value::Keyword(attr)) = arg_value(arguments, 1) else {
                return Err(protocol_error("index-range needs an attribute"));
            };
            let attr = Keyword::from(attr.as_ref());
            let (start, end) = (public(arguments, 2)?, public(arguments, 3)?);
            on_store!(state, handle, |store| finish(datoms(
                store.index_range(&attr, &start, &end)
            )))
        })(),
        "entid" => public(arguments, 1).and_then(|entity| {
            on_store!(state, handle, |store| finish(
                store.entid(&entity).map(datalevin::Value::from)
            ))
        }),
        "pull-many" => (|| {
            let pattern = public(arguments, 1)?;
            let Some(Value::Vector(entities)) = arg_value(arguments, 2) else {
                return Err(protocol_error("pull-many needs a vector of entities"));
            };
            let entities = entities
                .iter()
                .map(to_public)
                .collect::<Result<Vec<_>, _>>()?;
            on_store!(state, handle, |store| finish(
                store
                    .pull_many(&pattern, &entities)
                    .map(datalevin::Value::Vector)
            ))
        })(),
        "explain" => (|| {
            let opts = public(arguments, 1)?;
            let query =
                arg_text(arguments, 2).ok_or_else(|| protocol_error("explain needs query text"))?;
            let db = handle_id(handle, "db")
                .and_then(|id| state.databases.get(&id))
                .ok_or_else(|| closed("database"))?;
            Ok(db
                .explain_wire(&query, &opts)
                .map_or_else(|error| facade_error(&error), success))
        })(),
        "new-search-engine" => (|| {
            let opts = arg_public(arguments, 1)?;
            let (kv_id, store) = handle_id(handle, "id")
                .and_then(|id| Some((id, state.kv_databases.get(&id)?)))
                .ok_or_else(|| closed("KV store"))?;
            match store.search_engine(opts.as_ref()) {
                Ok(engine) => {
                    let id = state.id();
                    state.search_engines.insert(id, (kv_id, engine));
                    Ok(success(super::map(vec![
                        ("kind", super::keyword("search-engine")),
                        ("id", Value::Long(id as i64)),
                    ])))
                }
                Err(error) => Ok(facade_error(&error)),
            }
        })(),
        "listen-db" | "next-db-event" | "unlisten-db" | "new-client" | "normal-request"
        | "disconnect" => session(state, operation, arguments),
        "kv-open-list-dbi" => (|| {
            let dbi = arg_text(arguments, 1).ok_or_else(|| protocol_error("missing DBI name"))?;
            let store = handle_id(handle, "id")
                .and_then(|id| state.kv_databases.get(&id))
                .ok_or_else(|| closed("KV store"))?;
            Ok(finish(
                store.open_list_dbi(&dbi).map(|()| datalevin::Value::Nil),
            ))
        })(),
        _ if operation.starts_with("kv-") => kv(state, operation, arguments),
        _ if operation.starts_with("search") => search(state, operation, arguments),
        _ => return None,
    })
}

/// Serve one operation, or return `None` when it is not one of these.
pub fn dispatch(state: &mut ClientState, operation: &str, arguments: &[Value]) -> Option<Value> {
    run(state, operation, arguments).map(|result| result.unwrap_or_else(|error| error))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(opts: &str) -> Result<datalevin::ClientConfig, Value> {
        let opts = datalevin_codec::edn::read_string(opts).expect("edn");
        let opts = Value::try_from(&opts).expect("nippy");
        client_config("host:1", None, None, Some(&opts))
    }

    #[test]
    fn client_options_reach_the_client_or_are_refused() {
        let set = config(
            "{:pool-size 1 :time-out 10000 :wire-compression :zstd
              :wire-compression-threshold 0 :wire-compression-level 5
              :max-message-size 4096}",
        )
        .expect("supported options");
        assert_eq!(set.pool_size, 1);
        assert_eq!(set.timeout, Duration::from_secs(10));
        assert!(set.wire.compression);
        assert_eq!(set.wire.compression_threshold, 0);
        assert_eq!(set.wire.compression_level, 5);
        assert_eq!(set.wire.max_message_size, 4096);
        assert!(
            !config("{:wire-compression :none}")
                .expect("none")
                .wire
                .compression
        );
        for refused in [
            "{:read-cache-limit 0}",
            "{:wire-compression :lz4}",
            "{:pool-size -1}",
            "{:time-out \"5\"}",
        ] {
            assert!(config(refused).is_err(), "{refused}");
        }
    }
}

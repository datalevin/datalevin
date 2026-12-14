//! Index reads, explain and full-text search for the client bundle,
//! each a direct call on the public facade.

use super::{
    ClientState, arg_public, arg_text, arg_value, facade_error, from_public, handle_id,
    handle_kind, java_error, protocol_error, success, to_public,
};
use datalevin::{Datom, Index, Keyword};
use datalevin_codec::nippy::Value;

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
    let engine = state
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

fn run(
    state: &mut ClientState,
    operation: &str,
    arguments: &[Value],
) -> Option<Result<Value, Value>> {
    let Some(handle) = arg_value(arguments, 0) else {
        return None;
    };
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
            Ok(finish(db.explain(&query, &opts)))
        })(),
        "new-search-engine" => (|| {
            let opts = arg_public(arguments, 1)?;
            let store = handle_id(handle, "id")
                .and_then(|id| state.kv_databases.get(&id))
                .ok_or_else(|| closed("KV store"))?;
            match store.search_engine(opts.as_ref()) {
                Ok(engine) => {
                    let id = state.id();
                    state.search_engines.insert(id, engine);
                    Ok(success(super::map(vec![
                        ("kind", super::keyword("search-engine")),
                        ("id", Value::Long(id as i64)),
                    ])))
                }
                Err(error) => Ok(facade_error(&error)),
            }
        })(),
        _ if operation.starts_with("search") => search(state, operation, arguments),
        _ => return None,
    })
}

/// Serve one operation, or return `None` when it is not one of these.
pub fn dispatch(state: &mut ClientState, operation: &str, arguments: &[Value]) -> Option<Value> {
    run(state, operation, arguments).map(|result| result.unwrap_or_else(|error| error))
}

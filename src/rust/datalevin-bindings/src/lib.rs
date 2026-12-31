//! What the Python and JavaScript bindings share on the native backend:
//! the rules that turn host values into Datalevin forms, ported from the
//! JVM bridge (`DatalevinForms.java`, `ClojureCodec.java`) so both
//! backends read the same input the same way.
//!
//! The host languages have no keyword type of their own, so the bindings
//! write a keyword as a string that starts with a colon (`":db/id"`), or
//! with an explicit `Keyword` object. Which strings are keywords depends
//! on where they appear. An attribute name is always one; a value in
//! transaction data never is, so `":literal"` stays a string there; a
//! schema property value is one when it starts with a colon. The host
//! converters therefore keep every string a string, and these functions
//! apply the rule of each place.

pub mod transaction;

use std::time::Duration;
use datalevin::{ClientConfig, Keyword, Symbol, Value};
use std::fmt;

/// Input the rules cannot read, for the host to raise as its own
/// argument error (`ValueError`, `TypeError`).
#[derive(Clone, Debug, PartialEq)]
pub struct InvalidInput(pub String);

impl fmt::Display for InvalidInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InvalidInput {}

pub type Result<T> = std::result::Result<T, InvalidInput>;

pub use datalevin_codec::edn::{read_string as read_edn, write_string as write_edn};

/// Read client options as the JVM client does (`:pool-size`,
/// `:time-out`, `:ha-write-retry-timeout-ms`, `:ha-write-retry-delay-ms`).
pub fn client_config(
    addr: String,
    username: Option<String>,
    password: Option<String>,
    opts: Value,
) -> Result<ClientConfig> {
    let mut config = ClientConfig {
        addr,
        username,
        password,
        ..ClientConfig::default()
    };
    let Value::Map(entries) = options(opts) else {
        return Ok(config);
    };
    for (key, value) in entries {
        let Value::Keyword(key) = key else { continue };
        let number = match value {
            Value::Long(n) if n >= 0 => n as u64,
            Value::Nil => continue,
            _ => {
                return Err(invalid(format!(
                    "client option :{key} must be a non-negative integer"
                )));
            }
        };
        match key.as_ref() {
            "pool-size" => config.pool_size = number as usize,
            "time-out" => config.timeout = Duration::from_millis(number),
            "ha-write-retry-timeout-ms" => {
                config.ha_retry_timeout = Some(Duration::from_millis(number))
            }
            "ha-write-retry-delay-ms" => config.ha_retry_delay = Duration::from_millis(number),
            _ => {}
        }
    }
    Ok(config)
}

/// A keyword from its printed form, with or without the colon.
pub fn keyword(text: &str) -> Value {
    Value::Keyword(Keyword::from(text.strip_prefix(':').unwrap_or(text)))
}

fn colon_keyword(value: &Value) -> Option<&str> {
    match value {
        Value::Keyword(k) => Some(k.as_ref()),
        Value::String(s) => s.strip_prefix(':'),
        _ => None,
    }
}

/// An attribute: a string names one, with or without the colon.
pub fn attr(value: Value) -> Value {
    match value {
        Value::String(s) => keyword(&s),
        other => other,
    }
}

/// An entity id or lookup ref: a two-item collection is `[attr value]`.
pub fn lookup_ref(value: Value) -> Value {
    match value {
        Value::Vector(mut items) | Value::List(mut items) if items.len() == 2 => {
            let v = items.pop().expect("two items");
            let a = items.pop().expect("two items");
            Value::Vector(vec![attr(a), v])
        }
        other => other,
    }
}

/// Query text, or a query written as data: colon strings are keywords,
/// and `?x` strings and `*`, `...`, `.`, `$`, `%`, `_` are symbols, as
/// the Python binding's `to_edn_form` reads them.
pub fn edn_form(value: Value) -> Value {
    match value {
        Value::String(s) if s.starts_with(':') => keyword(&s),
        Value::String(s)
            if s.starts_with('?') || matches!(s.as_str(), "*" | "..." | "." | "$" | "%" | "_") =>
        {
            Value::Symbol(Symbol::from(s))
        }
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(k, v)| (edn_form(k), edn_form(v)))
                .collect(),
        ),
        Value::Vector(items) => Value::Vector(items.into_iter().map(edn_form).collect()),
        Value::List(items) => Value::List(items.into_iter().map(edn_form).collect()),
        Value::Set(items) => Value::Set(items.into_iter().map(edn_form).collect()),
        other => other,
    }
}

/// Query text: a string is EDN to read, anything else is a form.
pub fn query_text(value: Value) -> String {
    match value {
        Value::String(text) => text,
        form => write_edn(&edn_form(form)),
    }
}

/// A query input: colon strings are keywords, other strings stay.
pub fn query_input(value: Value) -> Value {
    match value {
        Value::String(s) if s.starts_with(':') => keyword(&s),
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(k, v)| (query_input(k), query_input(v)))
                .collect(),
        ),
        Value::Vector(items) => Value::Vector(items.into_iter().map(query_input).collect()),
        Value::List(items) => Value::List(items.into_iter().map(query_input).collect()),
        Value::Set(items) => Value::Set(items.into_iter().map(query_input).collect()),
        other => other,
    }
}

/// A pull selector: EDN text, or a selector written as data.
pub fn pull_selector(value: Value) -> Result<Value> {
    match value {
        Value::String(text) => read_edn(&text).map_err(|e| invalid(format!("pull selector: {e}"))),
        form => Ok(edn_form(form)),
    }
}

/// A KV type name or a tuple of KV types.
pub fn kv_type(value: Value) -> Value {
    match value {
        Value::String(name) => keyword(&name),
        Value::Vector(items) | Value::List(items) => {
            Value::Vector(items.into_iter().map(kv_type).collect())
        }
        other => other,
    }
}

/// KV transactions preserve data strings and interpret operation names and
/// type positions as keywords.
pub fn kv_txs(value: Value, named_dbi: bool) -> Result<Value> {
    let rows = match value {
        Value::Vector(rows) | Value::List(rows) | Value::Set(rows) => rows,
        Value::Nil => return Ok(Value::Vector(Vec::new())),
        _ => {
            return Err(invalid("Expected a KV transaction collection.".into()));
        }
    };
    let mut txs = Vec::with_capacity(rows.len());
    for row in rows {
        let (Value::Vector(mut row) | Value::List(mut row)) = row else {
            return Err(invalid("Expected a KV transaction sequence.".into()));
        };
        let Some(op) = row.first_mut() else {
            return Err(invalid("Missing KV transaction operation.".into()));
        };
        *op = kv_type(std::mem::replace(op, Value::Nil));
        let delete = colon_keyword(op) == Some("del");
        if !named_dbi {
            let first_type = if delete { 3 } else { 4 };
            let type_count = if delete { 1 } else { 2 };
            for ty in row.iter_mut().skip(first_type).take(type_count) {
                *ty = kv_type(std::mem::replace(ty, Value::Nil));
            }
        }
        txs.push(Value::Vector(row));
    }
    Ok(Value::Vector(txs))
}

/// Schema: attribute names and property names are keywords, and so are
/// property values that start with a colon (`":db.type/string"`).
pub fn schema(value: Value) -> Value {
    keyword_map(value, true)
}

/// Open options: as a schema, except that the keys of the search,
/// vector and embedding domain maps are plain domain names, and
/// `:headers` values stay as written.
pub fn options(value: Value) -> Value {
    let Value::Map(entries) = value else {
        return keyword_value(value, true);
    };
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| {
                let key = attr(k);
                let name = colon_keyword(&key).unwrap_or_default().to_string();
                let value = if matches!(
                    name.as_str(),
                    "search-domains" | "vector-domains" | "embedding-domains"
                ) {
                    domain_options(v)
                } else if name == "headers" {
                    v
                } else {
                    keyword_value(v, true)
                };
                (key, value)
            })
            .collect(),
    )
}

fn domain_options(value: Value) -> Value {
    let Value::Map(entries) = value else {
        return keyword_value(value, true);
    };
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| {
                let name = match k {
                    Value::Keyword(k) => Value::String(k.to_string()),
                    other => other,
                };
                (name, keyword_value(v, true))
            })
            .collect(),
    )
}

fn keyword_map(value: Value, colon_values: bool) -> Value {
    let Value::Map(entries) = value else {
        return value;
    };
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| {
                let key = attr(k);
                let raw = colon_keyword(&key) == Some("headers");
                let value = if raw {
                    v
                } else {
                    keyword_value(v, colon_values)
                };
                (key, value)
            })
            .collect(),
    )
}

fn keyword_value(value: Value, colon_values: bool) -> Value {
    match value {
        Value::String(s) if colon_values && s.starts_with(':') => keyword(&s),
        map @ Value::Map(_) => keyword_map(map, colon_values),
        Value::Set(items) => Value::Set(
            items
                .into_iter()
                .map(|v| keyword_value(v, colon_values))
                .collect(),
        ),
        Value::Vector(items) | Value::List(items) => Value::Vector(
            items
                .into_iter()
                .map(|v| keyword_value(v, colon_values))
                .collect(),
        ),
        other => other,
    }
}

/// Transaction data: entity maps and `[op e a v]` vectors.
pub fn tx_data(value: Value) -> Result<Value> {
    match value {
        Value::Vector(items) | Value::List(items) | Value::Set(items) => {
            Ok(Value::Vector(items.into_iter().map(tx_item).collect()))
        }
        Value::Nil => Ok(Value::Nil),
        _ => Err(invalid("Transaction data must be a collection.".into())),
    }
}

/// Apply the same transaction conversion to a host function's result as
/// to a normal transact call. Preserve literal strings in data positions.
pub fn invoke_host(
    request: Value,
    invoke: impl FnOnce(Value) -> std::result::Result<Value, String>,
) -> std::result::Result<Value, String> {
    let transaction = matches!(&request, Value::Vector(items)
        if matches!(items.first(), Some(Value::Map(desc))
            if desc.iter().any(|(key, value)| {
                colon_keyword(key) == Some("udf/kind")
                    && colon_keyword(value) == Some("tx-fn")
            })));
    let reply = invoke(request)?;
    if transaction {
        tx_data(reply).map_err(|e| e.to_string())
    } else {
        Ok(reply)
    }
}

fn tx_item(item: Value) -> Value {
    match item {
        Value::Map(entries) => entity_map(entries),
        Value::Vector(items) | Value::List(items) => tx_vector(items),
        other => other,
    }
}

fn tx_vector(items: Vec<Value>) -> Value {
    let op = items.first().and_then(colon_keyword).map(str::to_string);
    let len = items.len();
    let attr_third = op.as_deref().is_some_and(|op| {
        len >= 3
            && matches!(
                op,
                "db/add" | "db/retract" | "db/retractAttribute" | "db.fn/retractAttribute"
            )
    });
    Value::Vector(
        items
            .into_iter()
            .enumerate()
            .map(|(i, value)| match (i, op.as_deref()) {
                (0, Some(op)) => keyword(op),
                (1, Some("db.fn/call" | "db/ensure")) => match colon_keyword(&value) {
                    Some(name) => keyword(name),
                    None => value,
                },
                (1, _) => lookup_ref(value),
                (2, _) if attr_third => attr(value),
                _ => value,
            })
            .collect(),
    )
}

fn entity_map(entries: Vec<(Value, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| (attr(k), entity_value(v)))
            .collect(),
    )
}

/// A nested map is an entity when one of its keys is keyword-like.
fn entity_value(value: Value) -> Value {
    match value {
        Value::Map(entries)
            if entries
                .iter()
                .any(|(k, _)| matches!(k, Value::Keyword(_)) || colon_keyword(k).is_some()) =>
        {
            entity_map(entries)
        }
        Value::Vector(items) | Value::List(items) | Value::Set(items) => {
            Value::Vector(items.into_iter().map(entity_value).collect())
        }
        other => other,
    }
}

/// The transaction of a datom given without one (the JVM's `tx0`).
pub const TX0: i64 = 1;

/// Datoms for a bulk load: 3, 4 or 5 item collections `[e a v tx
/// added]`, or maps with `:e`, `:a` and `:v`, and optionally `:tx` and
/// `:added`.
pub fn datoms(value: Value) -> Result<Vec<datalevin::Datom>> {
    match value {
        Value::Vector(items) | Value::List(items) | Value::Set(items) => {
            items.into_iter().map(datom).collect()
        }
        Value::Nil => Ok(Vec::new()),
        _ => Err(invalid("Datoms must be a collection.".into())),
    }
}

fn datom(value: Value) -> Result<datalevin::Datom> {
    let (e, a, v, tx, added) = match value {
        Value::Datom(datom) => return Ok(*datom),
        Value::Map(entries) => {
            let mut fields: [Option<Value>; 5] = Default::default();
            for (k, v) in entries {
                let name = match &k {
                    Value::Keyword(k) => k.to_string(),
                    Value::String(s) => s.strip_prefix(':').unwrap_or(s).to_string(),
                    _ => continue,
                };
                let slot = match name.as_str() {
                    "e" => 0,
                    "a" => 1,
                    "v" => 2,
                    "tx" => 3,
                    "added" => 4,
                    _ => continue,
                };
                fields[slot] = Some(v);
            }
            let [e, a, v, tx, added] = fields;
            let (Some(e), Some(a), Some(v)) = (e, a, v) else {
                return Err(invalid(
                    "Datom maps must contain :e, :a, and :v keys.".into(),
                ));
            };
            if added.is_some() && tx.is_none() {
                return Err(invalid(
                    "Datom maps with :added must also contain :tx.".into(),
                ));
            }
            (e, a, v, tx, added)
        }
        Value::Vector(items) | Value::List(items) => {
            let size = items.len();
            if !(3..=5).contains(&size) {
                return Err(invalid(format!(
                    "Datom collection values must have 3, 4, or 5 elements, got: {size}"
                )));
            }
            let mut items = items.into_iter();
            let (e, a, v) = (
                items.next().expect("3 items"),
                items.next().expect("3 items"),
                items.next().expect("3 items"),
            );
            (e, a, v, items.next(), items.next())
        }
        other => {
            return Err(invalid(format!(
                "Datom data must contain 3/4/5-element collections, or maps with :e/:a/:v keys, got: {}",
                write_edn(&other)
            )));
        }
    };
    let long = |value: Value, what: &str| match value {
        Value::Long(n) => Ok(n),
        other => Err(invalid(format!(
            "A datom's {what} must be an integer, got: {}",
            write_edn(&other)
        ))),
    };
    let e = long(e, "entity")?;
    let tx = match tx {
        None | Some(Value::Nil) => TX0,
        Some(tx) => long(tx, "tx")?,
    };
    let tx = match added {
        Some(Value::Bool(false)) => -tx,
        None | Some(Value::Bool(true)) => tx,
        Some(_) => return Err(invalid("A datom's :added must be a boolean.".into())),
    };
    Ok(datalevin::Datom {
        entity: e,
        attribute: attr(a),
        value: v,
        tx,
    })
}

/// A database type for `create-database`.
pub fn database_type(name: &str) -> Result<Value> {
    match name.strip_prefix(':').unwrap_or(name) {
        "datalog" => Ok(keyword("datalog")),
        "kv" | "key-value" => Ok(keyword("key-value")),
        _ => Err(invalid(format!("Unsupported database type: {name}"))),
    }
}

/// The target of a permission: a role is named by a keyword.
pub fn permission_target(object: &str, target: Value) -> Value {
    match target {
        Value::String(s)
            if object.strip_prefix(':').unwrap_or(object) == "datalevin.server/role" =>
        {
            keyword(&s)
        }
        other => other,
    }
}

fn invalid(message: String) -> InvalidInput {
    InvalidInput(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(text: &str) -> Value {
        Value::String(text.into())
    }

    fn map(entries: Vec<(Value, Value)>) -> Value {
        Value::Map(entries)
    }

    #[test]
    fn transaction_values_stay_strings_and_attributes_become_keywords() {
        let tx = Value::Vector(vec![
            map(vec![
                (s(":db/id"), Value::Long(-1)),
                (s(":name"), s(":literal")),
            ]),
            Value::Vector(vec![s(":db/add"), Value::Long(1), s(":name"), s(":x")]),
            Value::Vector(vec![
                s(":db/retractEntity"),
                Value::Vector(vec![s(":name"), s("Ada")]),
            ]),
        ]);
        let expected = Value::Vector(vec![
            map(vec![
                (keyword("db/id"), Value::Long(-1)),
                (keyword("name"), s(":literal")),
            ]),
            Value::Vector(vec![
                keyword("db/add"),
                Value::Long(1),
                keyword("name"),
                s(":x"),
            ]),
            Value::Vector(vec![
                keyword("db/retractEntity"),
                Value::Vector(vec![keyword("name"), s("Ada")]),
            ]),
        ]);
        assert_eq!(tx_data(tx).unwrap(), expected);
    }

    #[test]
    fn nested_entities_are_keyed_by_attributes() {
        let tx = Value::Vector(vec![map(vec![
            (s(":friend"), map(vec![(s(":name"), s("Bo"))])),
            (s(":data"), map(vec![(s("plain"), s(":kept"))])),
        ])]);
        let expected = Value::Vector(vec![map(vec![
            (keyword("friend"), map(vec![(keyword("name"), s("Bo"))])),
            (keyword("data"), map(vec![(s("plain"), s(":kept"))])),
        ])]);
        assert_eq!(tx_data(tx).unwrap(), expected);
    }

    #[test]
    fn schema_values_with_a_colon_are_keywords() {
        let input = map(vec![(
            s(":name"),
            map(vec![
                (s(":db/valueType"), s(":db.type/string")),
                (s(":db/doc"), s("a name")),
            ]),
        )]);
        let expected = map(vec![(
            keyword("name"),
            map(vec![
                (keyword("db/valueType"), keyword("db.type/string")),
                (keyword("db/doc"), s("a name")),
            ]),
        )]);
        assert_eq!(schema(input), expected);
    }

    #[test]
    fn options_keep_domain_names_and_headers() {
        let input = map(vec![
            (
                s(":search-domains"),
                map(vec![(s("docs"), map(vec![(s(":analyzer"), s(":en"))]))]),
            ),
            (s(":headers"), map(vec![(s("X-Key"), s(":raw"))])),
            (s(":wal?"), Value::Bool(true)),
        ]);
        let expected = map(vec![
            (
                keyword("search-domains"),
                map(vec![(
                    s("docs"),
                    map(vec![(keyword("analyzer"), keyword("en"))]),
                )]),
            ),
            (keyword("headers"), map(vec![(s("X-Key"), s(":raw"))])),
            (keyword("wal?"), Value::Bool(true)),
        ]);
        assert_eq!(options(input), expected);
    }

    #[test]
    fn query_forms_read_keywords_and_symbols() {
        let form = Value::Vector(vec![
            s(":find"),
            s("?e"),
            s("."),
            s(":where"),
            Value::Vector(vec![s("?e"), s(":name"), s("Ada")]),
        ]);
        assert_eq!(query_text(form), "[:find ?e . :where [?e :name \"Ada\"]]");
        assert_eq!(query_input(s(":name")), keyword("name"));
        assert_eq!(query_input(s("Ada")), s("Ada"));
    }

    #[test]
    fn datoms_from_collections_and_maps() {
        let input = Value::Vector(vec![
            Value::Vector(vec![Value::Long(1), s(":value"), s(":kept")]),
            Value::Vector(vec![
                Value::Long(2),
                s("value"),
                Value::Long(7),
                Value::Long(9),
                Value::Bool(false),
            ]),
            map(vec![
                (s(":e"), Value::Long(3)),
                (s(":a"), s(":value")),
                (s(":v"), Value::Long(1)),
            ]),
        ]);
        let got = datoms(input).unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!((got[0].entity, got[0].tx), (1, TX0));
        assert_eq!(got[0].attribute, keyword("value"));
        assert_eq!(got[0].value, s(":kept"));
        assert_eq!(
            (got[1].attribute.clone(), got[1].tx),
            (keyword("value"), -9)
        );
        assert_eq!(got[2].entity, 3);
        assert!(datoms(Value::Vector(vec![Value::Vector(vec![Value::Long(1)])])).is_err());
        let partial = map(vec![
            (s(":e"), Value::Long(1)),
            (s(":a"), s(":x")),
            (s(":v"), Value::Nil),
            (s(":added"), Value::Bool(true)),
        ]);
        assert!(datoms(Value::Vector(vec![partial])).is_err());
    }

    #[test]
    fn admin_arguments() {
        assert_eq!(database_type("datalog").unwrap(), keyword("datalog"));
        assert_eq!(database_type(":kv").unwrap(), keyword("key-value"));
        assert!(database_type("graph").is_err());
        assert_eq!(
            permission_target(":datalevin.server/role", s("admins")),
            keyword("admins")
        );
        assert_eq!(
            permission_target(":datalevin.server/database", s("db")),
            s("db")
        );
    }
}

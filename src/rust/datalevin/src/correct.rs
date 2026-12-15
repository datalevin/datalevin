//! Values of bulk-loaded datoms, corrected against the schema as the JVM
//! client's `pour` does (`prepare/correct-value-with-props`). The server
//! stores `:load-datoms` input as it arrives, so the client is the only
//! place a `1` becomes `1.0` under `:db.type/double`.
//!
//! The facade corrects the built-in scalar types and tuples. It refuses
//! idoc attributes and stores with `:validate-data?`, whose parsing and
//! validation exist only in the JVM, rather than store a value the JVM
//! client would have changed or rejected.

use crate::{Error, ErrorKind, Keyword, Result, Symbol, Value};
use datalevin_codec::edn;

fn key(name: &str) -> Value {
    Value::Keyword(Keyword::from(name))
}

fn get<'a>(map: &'a Value, name: &str) -> Option<&'a Value> {
    match map {
        Value::Map(entries) => {
            let k = key(name);
            entries.iter().find(|(key, _)| *key == k).map(|(_, v)| v)
        }
        _ => None,
    }
}

/// Fail unless loading into a store with these options can be done
/// without the JVM's validators.
pub(crate) fn check_opts(opts: &Value) -> Result<()> {
    match get(opts, "validate-data?") {
        None | Some(Value::Nil) | Some(Value::Bool(false)) => Ok(()),
        Some(_) => Err(Error::unsupported_feature(
            "bulk loading into a store with :validate-data?",
        )),
    }
}

/// The value `value` of attribute `attr`, as the store keeps it.
pub(crate) fn value(schema: &Value, attr: &Value, value: Value) -> Result<Value> {
    let Some(props) = get(schema, &attr_name(attr)) else {
        return Ok(value);
    };
    if get(props, "db/tupleType").is_some() && empty(&value) {
        return Err(invalid(
            attr,
            &value,
            "Cannot store an empty homogeneous tuple",
        ));
    }
    let value_type = match get(props, "db/valueType") {
        Some(Value::Keyword(k)) => k.to_string(),
        _ => return Ok(value),
    };
    coerce(&value_type, attr, value)
}

fn attr_name(attr: &Value) -> String {
    match attr {
        Value::Keyword(k) => k.to_string(),
        other => edn::write_string(other),
    }
}

fn empty(value: &Value) -> bool {
    match value {
        Value::Vector(items) | Value::List(items) | Value::Set(items) => items.is_empty(),
        Value::Map(entries) => entries.is_empty(),
        Value::String(s) => s.is_empty(),
        _ => false,
    }
}

/// `prepare/type-coercion`, for the inputs a host binding can produce.
fn coerce(value_type: &str, attr: &Value, value: Value) -> Result<Value> {
    let unable = |value: &Value| invalid(attr, value, &format!("Cannot coerce to :{value_type}"));
    Ok(match value_type {
        "db.type/string" => match value {
            Value::String(_) => value,
            Value::Nil => Value::String(String::new()),
            Value::Uuid(_) => {
                let text = edn::write_string(&value);
                Value::String(
                    text.trim_start_matches("#uuid ")
                        .trim_matches('"')
                        .to_string(),
                )
            }
            Value::Instant(_) | Value::Bytes(_) | Value::Datom(_) => return Err(unable(&value)),
            other => Value::String(edn::write_string(&other)),
        },
        "db.type/long" | "db.type/ref" => match value {
            Value::Long(_) => value,
            Value::Double(f) if f.is_finite() => Value::Long(f as i64),
            Value::Float(f) if f.is_finite() => Value::Long(f as i64),
            Value::BigInt(ref n) => match n.to_i64() {
                Some(n) => Value::Long(n),
                None => return Err(unable(&value)),
            },
            other => return Err(unable(&other)),
        },
        "db.type/double" => match value {
            Value::Double(_) => value,
            Value::Float(f) => Value::Double(f64::from(f)),
            Value::Long(n) => Value::Double(n as f64),
            other => return Err(unable(&other)),
        },
        "db.type/float" => match value {
            Value::Float(_) => value,
            Value::Double(f) => Value::Float(f as f32),
            Value::Long(n) => Value::Float(n as f32),
            other => return Err(unable(&other)),
        },
        "db.type/bigint" => match value {
            Value::BigInt(_) => value,
            Value::Long(n) => Value::BigInt(n.into()),
            other => return Err(unable(&other)),
        },
        "db.type/bigdec" => match value {
            Value::BigDec(_) => value,
            Value::Long(n) => edn::read_string(&format!("{n}M")).map_err(|_| unable(&value))?,
            other => return Err(unable(&other)),
        },
        "db.type/keyword" => match value {
            Value::Keyword(_) => value,
            // `(keyword s)` keeps the text whole, a leading colon too.
            Value::String(s) => Value::Keyword(Keyword::from(s.as_str())),
            Value::Symbol(s) => Value::Keyword(Keyword::from(s.as_str())),
            other => return Err(unable(&other)),
        },
        "db.type/symbol" => match value {
            Value::Symbol(_) => value,
            Value::String(s) => Value::Symbol(Symbol::new(s)),
            Value::Keyword(k) => Value::Symbol(Symbol::new(k.to_string())),
            other => return Err(unable(&other)),
        },
        "db.type/boolean" => match value {
            Value::Bool(_) => value,
            Value::Nil => Value::Bool(false),
            _ => Value::Bool(true),
        },
        "db.type/instant" => match value {
            Value::Instant(_) => value,
            Value::Long(ms) => Value::Instant(ms),
            other => return Err(unable(&other)),
        },
        "db.type/uuid" => match value {
            Value::Uuid(_) => value,
            Value::String(ref s) => match edn::read_string(&format!("#uuid \"{s}\"")) {
                Ok(uuid @ Value::Uuid(_)) => uuid,
                _ => return Err(invalid(attr, &value, "Unable to parse string to UUID")),
            },
            other => return Err(unable(&other)),
        },
        "db.type/bytes" => match value {
            Value::Bytes(_) => value,
            other => return Err(unable(&other)),
        },
        "db.type/tuple" => match value {
            Value::Vector(_) => value,
            Value::List(items) | Value::Set(items) => Value::Vector(items),
            other => return Err(unable(&other)),
        },
        "db.type/idoc" => {
            return Err(Error::unsupported_feature("bulk loading idoc attributes"));
        }
        _ => value,
    })
}

fn invalid(attr: &Value, value: &Value, reason: &str) -> Error {
    Error::new(
        ErrorKind::Server(Keyword::from("transact/syntax")),
        format!(
            "{reason} for attribute {}, got {}",
            edn::write_string(attr),
            edn::write_string(value)
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(attr: &str, value_type: &str) -> Value {
        Value::Map(vec![(
            key(attr),
            Value::Map(vec![(key("db/valueType"), key(value_type))]),
        )])
    }

    #[test]
    fn coerces_as_the_jvm_client() {
        let s = schema("v", "db.type/double");
        assert_eq!(
            value(&s, &key("v"), Value::Long(1)).unwrap(),
            Value::Double(1.0)
        );
        let s = schema("v", "db.type/long");
        assert_eq!(
            value(&s, &key("v"), Value::Double(2.7)).unwrap(),
            Value::Long(2)
        );
        assert!(value(&s, &key("v"), Value::String("1".into())).is_err());
        let s = schema("v", "db.type/keyword");
        assert_eq!(
            value(&s, &key("v"), Value::String("a".into())).unwrap(),
            Value::Keyword(Keyword::from("a"))
        );
        let s = schema("v", "db.type/string");
        assert_eq!(
            value(&s, &key("v"), Value::Long(3)).unwrap(),
            Value::String("3".into())
        );
        let s = schema("v", "db.type/uuid");
        assert!(matches!(
            value(
                &s,
                &key("v"),
                Value::String("6ba7b810-9dad-11d1-80b4-00c04fd430c8".into())
            )
            .unwrap(),
            Value::Uuid(_)
        ));
        // Untyped and unknown attributes keep the value.
        assert_eq!(
            value(&s, &key("other"), Value::Long(1)).unwrap(),
            Value::Long(1)
        );
    }

    #[test]
    fn refuses_what_needs_the_jvm() {
        let s = schema("doc", "db.type/idoc");
        let err = value(&s, &key("doc"), Value::Map(vec![])).unwrap_err();
        assert!(matches!(err.kind, ErrorKind::UnsupportedFeature { .. }));
        let opts = Value::Map(vec![(key("validate-data?"), Value::Bool(true))]);
        assert!(check_opts(&opts).is_err());
        assert!(check_opts(&Value::Map(vec![])).is_ok());
        let tuple = Value::Map(vec![(
            key("t"),
            Value::Map(vec![(key("db/tupleType"), key("db.type/long"))]),
        )]);
        assert!(value(&tuple, &key("t"), Value::Vector(vec![])).is_err());
    }
}

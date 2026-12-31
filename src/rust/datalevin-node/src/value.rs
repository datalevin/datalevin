//! Convert on the JavaScript thread. Only owned values enter libuv workers.
use datalevin::Value;
use datalevin_bindings as forms;
use napi::bindgen_prelude::{
    Buffer, FromNapiValue, Null, Object, ToNapiValue, Unknown,
};
use napi::{Env, Error, JsValue, Result, ValueType};

const MAX_SAFE: i64 = (1 << 53) - 1;

pub fn invalid(error: impl ToString) -> Error {
    Error::from_reason(error.to_string())
}

fn items(input: Unknown<'_>) -> Result<Vec<Value>> {
    Vec::<Unknown>::from_unknown(input)?
        .into_iter()
        .map(read)
        .collect()
}

pub fn read(input: Unknown<'_>) -> Result<Value> {
    Ok(match input.get_type()? {
        ValueType::Null => Value::Nil,
        ValueType::Boolean => Value::Bool(bool::from_unknown(input)?),
        ValueType::String => Value::String(String::from_unknown(input)?),
        ValueType::Number => {
            let n = f64::from_unknown(input)?;
            if n.fract() == 0.0 {
                if n.abs() > MAX_SAFE as f64 {
                    return Err(invalid("Unsafe integer, pass a BigInt"));
                }
                Value::Long(n as i64)
            } else {
                Value::Double(n)
            }
        }
        ValueType::Object if input.is_buffer()? => {
            Value::Bytes(Buffer::from_unknown(input)?.to_vec())
        }
        ValueType::Object if input.is_array()? => {
            Value::Vector(items(input)?)
        }
        ValueType::Object => {
            let obj = Object::from_unknown(input)?;
            let tag = obj
                .get::<String>("tag")?
                .ok_or_else(|| invalid("Missing tag"))?;
            let data = obj
                .get::<Unknown>("data")?
                .ok_or_else(|| invalid("Missing data"))?;
            match tag.as_str() {
                "native" => {
                    let mut pair = items(data)?;
                    match (pair.pop(), pair.pop()) {
                        (
                            Some(Value::Bytes(b)),
                            Some(Value::String(name)),
                        ) => Value::Native(name, b),
                        _ => return Err(invalid("Invalid native payload")),
                    }
                }
                "keyword" => forms::keyword(&String::from_unknown(data)?),
                "symbol" => Value::Symbol(String::from_unknown(data)?.into()),
                "instant" => Value::Instant(i64::from_unknown(data)?),
                "integer" | "uuid" => {
                    let text = String::from_unknown(data)?;
                    let edn = if tag == "integer" {
                        if let Ok(n) = text.parse::<i64>() {
                            return Ok(Value::Long(n));
                        }
                        format!("{text}N")
                    } else {
                        format!("#uuid \"{text}\"")
                    };
                    forms::read_edn(&edn).map_err(invalid)?
                }
                "list" => Value::List(items(data)?),
                "set" => Value::Set(items(data)?),
                "map" => {
                    let pairs = Vec::<Vec<Unknown>>::from_unknown(data)?;
                    let mut entries = Vec::with_capacity(pairs.len());
                    for pair in pairs {
                        let [k, v] = pair
                            .try_into()
                            .map_err(|_| invalid("Expected map entry"))?;
                        entries.push((read(k)?, read(v)?));
                    }
                    Value::Map(entries)
                }
                _ => return Err(invalid("Invalid Datalevin input tag")),
            }
        }
        _ => return Err(invalid("Unsupported Datalevin input")),
    })
}

fn tagged<'a>(
    env: &'a Env,
    tag: &str,
    data: impl ToNapiValue,
) -> Result<Unknown<'a>> {
    let mut object = Object::new(env)?;
    object.set("tag", tag)?;
    object.set("data", data)?;
    object.into_unknown(env)
}

pub fn write<'a>(env: &'a Env, value: Value) -> Result<Unknown<'a>> {
    convert(env, value, false)
}

pub fn convert<'a>(
    env: &'a Env,
    value: Value,
    typed: bool,
) -> Result<Unknown<'a>> {
    match value {
        Value::Nil => Null.into_unknown(env),
        Value::Bool(b) => b.into_unknown(env),
        Value::Long(n) if n.unsigned_abs() > MAX_SAFE as u64 => {
            tagged(env, "integer", n.to_string())
        }
        Value::Long(n) => n.into_unknown(env),
        Value::Float(n) => f64::from(n).into_unknown(env),
        Value::Double(n) => n.into_unknown(env),
        Value::Char(c) => c.to_string().into_unknown(env),
        Value::String(s) => s.into_unknown(env),
        Value::Keyword(k) if typed => tagged(env, "keyword", k.to_string()),
        Value::Symbol(s) if typed => tagged(env, "symbol", s.as_str()),
        Value::Keyword(k) => format!(":{k}").into_unknown(env),
        Value::Symbol(s) => s.as_str().into_unknown(env),
        Value::Native(name, b) => {
            let pair = vec![
                name.into_unknown(env)?,
                Buffer::from(b).into_unknown(env)?,
            ];
            tagged(env, "native", pair)
        }
        Value::Bytes(b) => Buffer::from(b).into_unknown(env),
        Value::Instant(ms) => tagged(env, "instant", ms),
        Value::Uuid(_) => {
            let text = forms::write_edn(&value);
            text.trim_start_matches("#uuid ")
                .trim_matches('"')
                .into_unknown(env)
        }
        Value::BigInt(_) => {
            let text = forms::write_edn(&value);
            tagged(env, "integer", text.trim_end_matches('N'))
        }
        Value::BigDec(_) => forms::write_edn(&value)
            .trim_end_matches('M')
            .into_unknown(env),
        Value::List(xs) | Value::Vector(xs) | Value::Set(xs) => xs
            .into_iter()
            .map(|v| convert(env, v, typed))
            .collect::<Result<Vec<_>>>()?
            .into_unknown(env),
        Value::Map(xs) => {
            let pairs = xs
                .into_iter()
                .map(|(k, v)| {
                    Ok(vec![convert(env, k, typed)?, convert(env, v, typed)?])
                })
                .collect::<Result<Vec<_>>>()?;
            tagged(env, "map", pairs)
        }
        Value::Datom(d) => write(
            env,
            Value::Map(vec![
                (forms::keyword("e"), Value::Long(d.entity)),
                (forms::keyword("a"), d.attribute),
                (forms::keyword("v"), d.value),
                (forms::keyword("tx"), Value::Long(d.tx.abs())),
                (forms::keyword("added"), Value::Bool(d.tx >= 0)),
            ]),
        ),
        other => forms::write_edn(&other).into_unknown(env),
    }
}

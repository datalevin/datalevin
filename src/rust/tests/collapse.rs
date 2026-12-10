//! Sets and maps whose elements are equal, or nearly so, by Clojure `=`
//! thaw as the JVM's Nippy thaws them, over the checked-in corpus generated
//! by `datalevin.test.codec.collapse-support/write-cases!` in `../dtlvtest`.

use datalevin_codec::edn;
use datalevin_codec::value::{self, Value};
#[allow(dead_code)]
#[path = "../examples/support/mod.rs"]
mod support;

/// Cases where the JVM's result depends on how Clojure's hash tree lays
/// out elements equal by `=` but hashed apart; Rust collapses them.
const HASH_LAYOUT: &[&str] = &["set/vectors-float-double", "set/many-zeros"];

/// The value with every datom's tx at the default, which the JVM omits
/// when it prints.
fn without_tx(value: &Value) -> Value {
    match value {
        Value::Datom(d) => {
            let mut d = d.clone();
            d.tx = 1;
            Value::Datom(d)
        }
        Value::Vector(items) => Value::Vector(items.iter().map(without_tx).collect()),
        Value::List(items) => Value::List(items.iter().map(without_tx).collect()),
        other => other.clone(),
    }
}

/// An element as the JVM generator describes it.
fn describe(value: &Value) -> String {
    let class = match value {
        Value::Long(_) => "Long",
        Value::Double(_) => "Double",
        Value::Float(_) => "Float",
        Value::BigInt(_) => "BigInt",
        Value::BigDec(_) => "BigDecimal",
        Value::Ratio(..) => "Ratio",
        _ => "-",
    };
    format!("{class} {}", edn::write_string(&without_tx(value)))
}

fn signature(value: &Value) -> String {
    let mut lines: Vec<String> = match value {
        Value::Set(items) => items.iter().map(describe).collect(),
        Value::Map(entries) => entries
            .iter()
            .map(|(k, v)| format!("{} => {}", describe(k), describe(v)))
            .collect(),
        other => panic!("not a collection: {other:?}"),
    };
    lines.sort();
    lines.join("\n")
}

#[test]
fn sets_and_maps_collapse_as_the_jvm_thaws_them() {
    let corpus = include_str!("../../../resources/datalevin/nippy/jvm-collapse.tsv");
    let mut failures = Vec::new();
    let mut count = 0;
    for line in corpus
        .lines()
        .filter(|l| !l.starts_with('#') && !l.is_empty())
    {
        let fields: Vec<&str> = line.split('\t').collect();
        let (id, input, jvm) = (fields[0], fields[1], fields[2]);
        let rust = value::fast_thaw(&support::unhex(input).unwrap());
        let expected = jvm
            .strip_prefix("ok:")
            .map(|hex| String::from_utf8(support::unhex(hex).unwrap()).unwrap());
        let ok = match (&expected, &rust) {
            (None, Err(_)) => true,
            (Some(sig), Ok(v)) => (signature(v) == *sig) != HASH_LAYOUT.contains(&id),
            _ => false,
        };
        if !ok {
            let rust = rust.as_ref().map(signature);
            failures.push(format!("{id}\n  jvm:  {expected:?}\n  rust: {rust:?}"));
        }
        // Writing the thawed value and thawing it again changes nothing.
        if let Ok(v) = &rust {
            let again = value::fast_thaw(&value::fast_freeze(v).unwrap()).unwrap();
            if signature(&again) != signature(v) {
                failures.push(format!("{id}: not stable through a round trip"));
            }
        }
        count += 1;
    }
    assert!(count > 30, "corpus has {count} cases");
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

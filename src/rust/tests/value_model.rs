//! Every checked-in JVM Nippy fixture either converts into the public data
//! model and round-trips by value, or is refused by name.

use datalevin_codec::edn;
use datalevin_codec::nippy::{Decoder, Limits};
use datalevin_codec::value::{self, Value, ValueError};
#[allow(dead_code)]
#[path = "../examples/support/mod.rs"]
mod support;

fn has_float(value: &Value) -> bool {
    match value {
        Value::Float(_) => true,
        Value::Vector(items) | Value::List(items) | Value::Set(items) => {
            items.iter().any(has_float)
        }
        Value::Map(entries) => entries.iter().any(|(k, v)| has_float(k) || has_float(v)),
        Value::Datom(d) => has_float(&d.attribute) || has_float(&d.value),
        _ => false,
    }
}

/// The EDN text of a converted value reads back as an equal value, except
/// that a `Float` reads back as a `Double` and a float array prints as an
/// unreadable `#object`, as on the JVM.
fn check_edn(id: &str, value: &Value) {
    let text = edn::write_string(value);
    if text.contains("#object[") {
        return;
    }
    let again = edn::read_string(&text).unwrap_or_else(|e| panic!("{id}: {text:?}: {e}"));
    if !has_float(value) {
        assert_eq!(&again, value, "EDN round trip: {id}: {text:?}");
    }
}

#[test]
fn jvm_fixtures_convert_or_refuse() {
    for corpus in [
        include_str!("../../../resources/datalevin/nippy/jvm-3.7.0-beta1.tsv"),
        include_str!("../../../resources/datalevin/nippy/jvm-3.9.0.tsv"),
    ] {
        let (mut converted, mut refused) = (0, 0);
        for line in corpus
            .lines()
            .filter(|l| !l.starts_with('#') && !l.is_empty())
        {
            let (id, hex) = line.split_once('\t').unwrap();
            let bytes = support::unhex(hex).unwrap();
            let nippy = Decoder::new(&bytes, Limits::default())
                .unwrap()
                .with_legacy_deftype("taoensso.nippy.StressType", 2)
                .read_value()
                .unwrap_or_else(|e| panic!("{id}: {e}"));
            match Value::try_from(nippy) {
                Ok(value) => {
                    let again = value::fast_thaw(&value::fast_freeze(&value).unwrap()).unwrap();
                    // Equality is Clojure `=`, with NaN equal to NaN.
                    assert_eq!(again, value, "round trip: {id}");
                    check_edn(id, &value);
                    converted += 1;
                }
                Err(ValueError::Refused { class }) => {
                    assert!(!class.is_empty(), "{id}");
                    refused += 1;
                }
                Err(ValueError::Invalid { reason }) => {
                    assert!(!reason.is_empty(), "{id}");
                    refused += 1;
                }
                Err(ValueError::Nippy(e)) => panic!("{id}: {e}"),
            }
        }
        assert_eq!(converted + refused, 121);
        assert!(
            converted > refused,
            "{converted} converted, {refused} refused"
        );
    }
}

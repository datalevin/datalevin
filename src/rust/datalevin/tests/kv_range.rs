#![cfg(feature = "client")]
//! KV range, paging and list operations against a live JVM server; see
//! `remote.rs` for how to run them.

use datalevin::{ClientConfig, Connection, ErrorKind, KvDatabase, KvRange, Value, WireOpts};
use datalevin_codec::nippy::Value as Nippy;
use std::time::Duration;

fn open(prefix: &str) -> KvDatabase {
    let addr = std::env::var("DATALEVIN_TEST_SERVER")
        .expect("DATALEVIN_TEST_SERVER must be set when running live tests with --ignored");
    let conn = Connection::connect_remote_with(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        Duration::from_secs(30),
    )
    .expect("connect");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    conn.kv_database(&format!("{prefix}-{nanos}"), None)
        .expect("open kv")
}

fn edn(text: &str) -> Value {
    datalevin_codec::edn::read_string(text).expect("edn")
}

fn long() -> Value {
    edn(":long")
}

fn fill(store: &KvDatabase, n: i64) {
    store.open_dbi("n", None).expect("open dbi");
    let txs = (0..n)
        .map(|i| Value::Vector(vec![edn(":put"), Value::Long(i), Value::Long(i * 10)]))
        .collect();
    store
        .transact(Some("n"), &Value::Vector(txs), &long(), &long())
        .expect("fill");
}

fn keys(pairs: impl IntoIterator<Item = datalevin::Result<(Value, Value)>>) -> Vec<i64> {
    pairs
        .into_iter()
        .map(|pair| i64::try_from(&pair.expect("pair").0).expect("long key"))
        .collect()
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn every_range_form_pages_like_one_read() {
    let store = open("range-forms");
    fill(&store, 12);
    for (form, expected) in [
        ("[:all]", (0..12).collect::<Vec<i64>>()),
        ("[:at-least 3]", (3..12).collect()),
        ("[:greater-than 3]", (4..12).collect()),
        ("[:at-most 8]", (0..9).collect()),
        ("[:less-than 8]", (0..8).collect()),
        ("[:closed 3 8]", (3..9).collect()),
        ("[:closed-open 3 8]", (3..8).collect()),
        ("[:open-closed 3 8]", (4..9).collect()),
        ("[:open 3 8]", (4..8).collect()),
        ("[:all-back]", (0..12).rev().collect()),
        ("[:at-least-back 3]", (3..12).rev().collect()),
        ("[:greater-than-back 3]", (4..12).rev().collect()),
        ("[:at-most-back 8]", (0..9).rev().collect()),
        ("[:less-than-back 8]", (0..8).rev().collect()),
        ("[:closed-back 8 3]", (3..9).rev().collect()),
        ("[:closed-open-back 8 3]", (4..9).rev().collect()),
        ("[:open-closed-back 8 3]", (3..8).rev().collect()),
        ("[:open-back 8 3]", (4..8).rev().collect()),
    ] {
        let range = KvRange::try_from(&edn(form)).expect("range");
        let whole = store.range("n", &range, &long(), &long()).expect("range");
        assert_eq!(keys(whole.into_iter().map(Ok)), expected, "{form}");
        for size in [1, 2, 3, 100] {
            let pages = store
                .range_iter("n", range.clone(), &long(), &long())
                .expect("iterator")
                .batch_size(size);
            assert_eq!(keys(pages), expected, "{form} by {size}");
        }
    }
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn pages_cross_long_lists_and_survive_removals() {
    let store = open("range-lists");
    let string = edn(":string");
    store.open_list_dbi("l").expect("open list dbi");
    let values: Vec<Value> = (0..25).map(Value::Long).collect();
    for key in ["a", "b"] {
        store
            .put_list_items("l", &key.into(), &values, &string, &long())
            .expect("put list");
    }
    let iter = |store: &KvDatabase, range: KvRange| -> Vec<(Value, Value)> {
        store
            .range_iter("l", range, &string, &long())
            .expect("iterator")
            .batch_size(4)
            .collect::<datalevin::Result<_>>()
            .expect("pages")
    };
    for range in [KvRange::all(), KvRange::all().backward()] {
        let whole = store.range("l", &range, &string, &long()).expect("range");
        assert_eq!(whole.len(), 50);
        assert_eq!(iter(&store, range), whole);
    }

    // Remove the last pair returned before its page is continued.
    let mut pages = store
        .range_iter("l", KvRange::only("a"), &string, &long())
        .expect("iterator")
        .batch_size(4);
    let mut seen: Vec<Value> = (&mut pages).take(4).map(|p| p.expect("pair").1).collect();
    store
        .del_list_items("l", &"a".into(), &[Value::Long(3)], &string, &long())
        .expect("delete");
    seen.extend(pages.map(|p| p.expect("pair").1));
    assert_eq!(seen, values);
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn point_reads_counts_and_dbi_commands() {
    let store = open("range-points");
    fill(&store, 1500);
    let asked: Vec<Value> = (0..1501).map(Value::Long).collect();
    let values = store
        .get_values("n", &asked, &long(), &long())
        .expect("get-values");
    assert_eq!(values.len(), 1501);
    assert_eq!(values[1499], Some(Value::Long(14990)));
    assert_eq!(values[1500], None);

    // More pairs than fit one reply frame's batch.
    let all = KvRange::all();
    assert_eq!(
        store
            .range("n", &all, &long(), &long())
            .expect("range")
            .len(),
        1500
    );
    assert_eq!(
        store.key_range("n", &all, &long()).expect("keys").len(),
        1500
    );
    assert_eq!(store.range_count("n", &all, &long()).expect("count"), 1500);
    assert_eq!(store.entries("n").expect("entries"), 1500);

    let rank = |key| store.rank("n", &Value::Long(key), &long()).expect("rank");
    assert_eq!(rank(7), Some(7));
    assert_eq!(rank(5000), None);
    let by_rank = |rank| store.by_rank("n", rank, &long(), &long()).expect("by rank");
    assert_eq!(by_rank(7), Some((Value::Long(7), Value::Long(70))));
    assert_eq!(by_rank(5000), None);

    assert_eq!(store.list_dbis().expect("list dbis"), ["n"]);
    store.clear_dbi("n").expect("clear");
    assert_eq!(store.entries("n").expect("entries"), 0);
    store.drop_dbi("n").expect("drop");
    assert!(store.list_dbis().expect("list dbis").is_empty());
    assert!(store.range("", &all, &long(), &long()).is_err());
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn a_kv_transaction_ranges_over_its_own_writes() {
    let store = open("range-tx");
    fill(&store, 3);
    let tx = store.open_transaction().expect("open transaction");
    tx.transact(Some("n"), &edn("[[:put 9 90]]"), &long(), &long())
        .expect("tx write");
    let inside = tx
        .range_iter("n", KvRange::all(), &long(), &long())
        .expect("iterator")
        .batch_size(2);
    assert_eq!(keys(inside), [0, 1, 2, 9]);
    assert_eq!(
        store
            .range_count("n", &KvRange::all(), &long())
            .expect("count"),
        3
    );
    tx.abort().expect("abort");
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn a_kv_transaction_refuses_to_open_a_dbi_and_stays_usable() {
    let store = open("tx-open-dbi");
    fill(&store, 1);
    let tx = store.open_transaction().expect("open transaction");
    let put = |key: i64| edn(&format!("[[:put {key} {key}]]"));
    tx.transact(Some("n"), &put(5), &long(), &long())
        .expect("write before");
    for dbi in ["n", "new"] {
        let error = tx.open_dbi(dbi, None).expect_err("refused");
        assert!(matches!(error.kind, ErrorKind::UnsupportedFeature { .. }));
    }
    tx.transact(Some("n"), &put(6), &long(), &long())
        .expect("write after");
    tx.commit().expect("commit");
    let all = store
        .key_range("n", &KvRange::all(), &long())
        .expect("keys");
    assert_eq!(all, [0, 5, 6].map(Value::Long));
    assert_eq!(store.list_dbis().expect("list dbis"), ["n"]);
}

/// Write `[key value]` pairs with the key types the JVM would send,
/// which the facade's `Value` cannot express.
fn put_wire_keys(store: &KvDatabase, keys: &[Nippy]) {
    let kw = |name: &str| Nippy::Keyword(datalevin::Keyword::from(name));
    let client = datalevin_client::Client::connect(datalevin::ClientConfig {
        addr: std::env::var("DATALEVIN_TEST_SERVER").expect("address"),
        username: Some("datalevin".into()),
        password: Some("datalevin".into()),
        ..datalevin::ClientConfig::default()
    })
    .expect("client");
    let txs = keys
        .iter()
        .enumerate()
        .map(|(i, key)| Nippy::Vector(vec![kw("put"), key.clone(), Nippy::Long(i as i64)]))
        .collect();
    let request = datalevin_client::Request::new("transact-kv")
        .with("mode", kw("request"))
        .with(
            "args",
            Nippy::Vector(vec![
                Nippy::Text(store.name().to_string()),
                Nippy::Text("d".into()),
                Nippy::Vector(txs),
                kw("data"),
                kw("data"),
            ]),
        );
    client.call(&request).expect("write keys");
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn pages_resume_at_the_stored_type_of_a_key() {
    use Nippy::{Integer, Long, Short};
    let data = edn(":data");
    for keys in [
        vec![
            Integer(1),
            Integer(2),
            Integer(3),
            Integer(4),
            Long(5),
            Long(6),
            Long(7),
        ],
        // Different keys that decode to the same `Value`.
        vec![Integer(1), Long(1), Short(1), Integer(2), Long(2), Short(2)],
        // Keys that contain the integers, instead of being one.
        (0..6)
            .map(|i| Nippy::Vector(vec![Integer(i), Long(i.into())]))
            .collect(),
    ] {
        let store = open("range-types");
        store.open_dbi("d", None).expect("open dbi");
        put_wire_keys(&store, &keys);
        for range in [KvRange::all(), KvRange::all().backward()] {
            let whole = store.range("d", &range, &data, &data).expect("range");
            assert_eq!(whole.len(), keys.len());
            for size in [1, 2, 3, 100] {
                // Bounded, because a wrong resume key can loop forever.
                let paged = store
                    .range_iter("d", range.clone(), &data, &data)
                    .expect("iterator")
                    .batch_size(size)
                    .take(50)
                    .collect::<datalevin::Result<Vec<_>>>()
                    .expect("pages");
                assert_eq!(paged, whole, "{keys:?} by {size}");
            }
        }
    }
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn pages_of_a_long_list_stay_within_the_message_limit() {
    let store = open("range-long-list");
    let string = edn(":string");
    store.open_list_dbi("l").expect("open list dbi");
    for (key, count) in [("a", 3), ("b", 2000), ("c", 8), ("d", 9), ("e", 1)] {
        let values: Vec<Value> = (0..count).map(Value::Long).collect();
        store
            .put_list_items("l", &key.into(), &values, &string, &long())
            .expect("put list");
    }
    let small = Connection::connect_with_config(ClientConfig {
        addr: std::env::var("DATALEVIN_TEST_SERVER").expect("address"),
        username: Some("datalevin".into()),
        password: Some("datalevin".into()),
        wire: WireOpts {
            max_message_size: 4096,
            ..WireOpts::default()
        },
        ..ClientConfig::default()
    })
    .expect("connect");
    let small = small
        .kv_database(store.name(), None)
        .expect("open kv with a small limit");
    let range = KvRange::all();
    assert!(small.range("l", &range, &string, &long()).is_err());
    for range in [range.clone(), range.backward()] {
        for v_type in [long(), edn(":ignore")] {
            let whole = store.range("l", &range, &string, &v_type).expect("range");
            assert_eq!(whole.len(), 2021);
            // Page ends fall inside, at the end of, and between lists.
            for size in [1, 3, 8, 9] {
                let paged = small
                    .range_iter("l", range.clone(), &string, &v_type)
                    .expect("iterator")
                    .batch_size(size)
                    .take(3000)
                    .collect::<datalevin::Result<Vec<_>>>()
                    .expect("pages");
                assert!(paged == whole, "{range:?} {v_type:?} by {size}");
            }
        }
    }
}

#![cfg(feature = "client")]
//! Index reads, explain and full-text search against a live JVM
//! server; see `remote.rs` for how to run them.

use datalevin::{Connection, Database, Datom, ErrorKind, Index, Keyword, Value};
use std::time::Duration;

fn connect() -> Connection {
    let addr = std::env::var("DATALEVIN_TEST_SERVER")
        .expect("DATALEVIN_TEST_SERVER must be set when running live tests with --ignored");
    Connection::connect_remote_with(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        Duration::from_secs(30),
    )
    .expect("connect")
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}-{nanos}")
}

fn edn(text: &str) -> Value {
    datalevin_codec::edn::read_string(text).expect("edn")
}

fn attr(name: &str) -> Keyword {
    Keyword::from(name)
}

fn open(conn: &Connection, prefix: &str) -> Database {
    let schema = edn(
        "{:id {:db/valueType :db.type/long :db/unique :db.unique/identity}
          :friend {:db/valueType :db.type/ref}
          :text {:db/valueType :db.type/string}
          :any {}
          :hidden {:db/valueType :db.type/long :db/noindex true}}",
    );
    conn.database_with_schema(&unique(prefix), Some(&schema), None)
        .expect("open")
}

fn entities(datoms: &[Datom]) -> Vec<i64> {
    datoms.iter().map(|datom| datom.entity).collect()
}

fn error_key(kind: &ErrorKind) -> &str {
    match kind {
        ErrorKind::Server(key) => key.as_ref(),
        other => panic!("unexpected error kind {other:?}"),
    }
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn scans_resolve_components_and_honor_limits() {
    let conn = connect();
    let db = open(&conn, "scan");
    db.transact(&edn("[{:db/id 1 :id 10 :friend 2} {:db/id 2 :id 20}
          {:db/id 3 :id 30 :friend 2 :hidden 5}]"))
        .expect("transact");
    let id = Value::Keyword(attr("id"));
    let friend = Value::Keyword(attr("friend"));

    let all = db.datoms(Index::Eav, &[], None).expect("eav");
    assert_eq!(entities(&all), [1, 1, 2, 3, 3, 3]);
    let some = db.datoms(Index::Eav, &[], Some(2)).expect("eav 2");
    assert_eq!(some, all[..2]);

    // An entity lookup ref, and one as a reference value.
    let ident = edn("[:id 20]");
    let of_two = db
        .datoms(Index::Eav, std::slice::from_ref(&ident), None)
        .expect("lookup ref");
    assert_eq!(entities(&of_two), [2]);
    let friends = db
        .datoms(Index::Ave, &[friend, ident.clone()], None)
        .expect("ref value");
    assert_eq!(entities(&friends), [1, 3]);

    let seek = |components: &[Value], limit| {
        entities(&db.seek_datoms(Index::Ave, components, limit).expect("seek"))
    };
    assert_eq!(seek(&[id.clone(), Value::Long(15)], None), [2, 3]);
    assert_eq!(seek(&[id.clone(), Value::Long(15)], Some(1)), [2]);
    let rseek = |components: &[Value], limit| {
        entities(
            &db.rseek_datoms(Index::Ave, components, limit)
                .expect("rseek"),
        )
    };
    assert_eq!(rseek(&[id.clone(), Value::Long(25)], None), [2, 1]);
    assert_eq!(rseek(std::slice::from_ref(&id), Some(1)), [3]);

    let range = |start, end| {
        entities(
            &db.index_range(&attr("id"), &start, &end)
                .expect("index range"),
        )
    };
    assert_eq!(range(Value::Long(10), Value::Long(20)), [1, 2]);
    assert_eq!(range(Value::Long(11), Value::Nil), [2, 3]);
    assert_eq!(range(Value::Nil, Value::Nil), [1, 2, 3]);

    let pulled = db
        .pull_many(&edn("[:id]"), &[ident, Value::Long(1)])
        .expect("pull-many");
    assert_eq!(pulled, [edn("{:id 20}"), edn("{:id 10}")]);
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn long_values_match_whole() {
    let conn = connect();
    let db = open(&conn, "scan-giant");
    // Longer than the index keeps, and equal up to that point.
    let prefix = "same-prefix-".repeat(200);
    let text = |suffix: &str| Value::String(format!("{prefix}{suffix}"));
    let wrapped = |suffix: &str| Value::Map(vec![(Value::Long(1), text(suffix))]);
    for (name, value) in [
        ("text", &text as &dyn Fn(&str) -> Value),
        ("any", &wrapped as &dyn Fn(&str) -> Value),
    ] {
        let a = Value::Keyword(attr(name));
        let tx = [(1, "a"), (2, "b"), (3, "b")]
            .map(|(e, v)| Value::Vector(vec![edn(":db/add"), Value::Long(e), a.clone(), value(v)]));
        db.transact(&Value::Vector(tx.to_vec())).expect("transact");
        let find = |suffix, limit| {
            let datoms = db
                .datoms(Index::Ave, &[a.clone(), value(suffix)], limit)
                .expect("datoms");
            assert!(datoms.iter().all(|datom| datom.value == value(suffix)));
            entities(&datoms)
        };
        assert_eq!(find("a", None), [1], "{name}");
        assert_eq!(find("b", None), [2, 3], "{name}");
        // The limit counts matches, not their neighbors.
        assert_eq!(find("b", Some(1)), [2], "{name}");
        assert!(find("missing", None).is_empty(), "{name}");
    }
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn entity_ids_resolve_as_on_the_jvm() {
    let conn = connect();
    let db = open(&conn, "scan-entid");
    db.transact(&edn("[{:db/id 1 :id 10 :db/ident :one}]"))
        .expect("transact");
    let entid = |text: &str| db.entid(&edn(text));
    assert_eq!(entid("7").expect("number"), Some(7));
    assert_eq!(entid("[:id 10]").expect("lookup"), Some(1));
    assert_eq!(entid(":one").expect("ident"), Some(1));
    assert_eq!(entid("[:id 11]").expect("missing"), None);
    assert_eq!(entid("[:id nil]").expect("nil value"), None);
    for (text, key, message) in [
        (
            "[:id]",
            "lookup-ref/syntax",
            "Lookup ref should contain 2 elements: [:id]",
        ),
        (
            "[:text \"x\"]",
            "lookup-ref/unique",
            "Lookup ref attribute should be marked as :db/unique: [:text \"x\"]",
        ),
        (
            "\"x\"",
            "entity-id/syntax",
            "Expected number or lookup ref for entity id, got x",
        ),
        (
            "-1",
            "entity-id/syntax",
            "Expected number or lookup ref for entity id, got -1",
        ),
    ] {
        let error = entid(text).expect_err(text);
        assert_eq!(error_key(&error.kind), key);
        assert_eq!(error.message, message);
    }

    let error = db
        .datoms(Index::Eav, &[edn("[:id 11]")], None)
        .expect_err("absent entity");
    assert_eq!(error_key(&error.kind), "entity-id/missing");
    assert_eq!(error.message, "Nothing found for entity id [:id 11]");
    let error = db
        .index_range(&attr("hidden"), &Value::Nil, &Value::Nil)
        .expect_err("unindexed attribute");
    assert_eq!(error_key(&error.kind), "query/unindexed-attribute");
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn a_transaction_scans_its_own_writes() {
    let conn = connect();
    let db = open(&conn, "scan-tx");
    db.transact(&edn("[{:db/id 1 :id 10}]")).expect("transact");
    let tx = db.open_transaction().expect("open transaction");
    tx.transact(&edn("[{:db/id 2 :id 20}]")).expect("tx write");
    let range = |reader: &dyn Fn() -> datalevin::Result<Vec<Datom>>| {
        entities(&reader().expect("index range"))
    };
    let id = attr("id");
    let nil = Value::Nil;
    assert_eq!(range(&|| tx.index_range(&id, &nil, &nil)), [1, 2]);
    assert_eq!(range(&|| db.index_range(&id, &nil, &nil)), [1]);
    assert_eq!(tx.entid(&edn("[:id 20]")).expect("entid"), Some(2));
    tx.abort().expect("abort");
    assert_eq!(range(&|| db.index_range(&id, &nil, &nil)), [1]);
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn explain_returns_the_plan() {
    let conn = connect();
    let db = open(&conn, "scan-explain");
    db.transact(&edn("[{:db/id 1 :id 10 :text \"a\"}]"))
        .expect("transact");
    let get = |map: &Value, key: &str| match map {
        Value::Map(entries) => entries
            .iter()
            .find(|(k, _)| *k == Value::Keyword(attr(key)))
            .map(|(_, v)| v.clone()),
        other => panic!("expected a map, got {other:?}"),
    };
    let query = "[:find ?t :where [?e :id ?i] [?e :text ?t]]";
    let ran = db.explain(query, &edn("{:run? true}")).expect("explain");
    assert_eq!(get(&ran, "actual-result-size"), Some(Value::Long(1)));
    // The plan is keyed by source, then holds records with a cost.
    let plan = datalevin_codec::edn::write_string(&get(&ran, "plan").expect("plan"));
    assert!(plan.contains(":steps") && plan.contains(":cost"), "{plan}");
    let planned = db.explain(query, &Value::Nil).expect("plan only");
    assert_eq!(get(&planned, "actual-result-size"), None);
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn full_text_search_over_kv() {
    let conn = connect();
    let store = conn.kv_database(&unique("search"), None).expect("open kv");
    let engine = store
        .search_engine(Some(&edn("{:index-position? true}")))
        .expect("engine");
    let one = Value::Long(1);
    engine.add_doc(&one, "the quick red fox").expect("add 1");
    engine
        .add_doc(&Value::Long(2), "fleece red as fire")
        .expect("add 2");
    assert_eq!(engine.doc_count().expect("count"), 2);
    assert!(engine.doc_indexed(&one).expect("indexed"));
    assert!(!engine.doc_indexed(&Value::Long(0)).expect("not indexed"));
    let query = |text: &str| engine.search(&Value::from(text), None).expect("search");
    assert_eq!(query("fox"), [Value::Long(1)]);
    assert_eq!(query("red").len(), 2);
    assert!(query("whale").is_empty());
    assert_eq!(
        engine
            .search(&Value::from("fox"), Some(&edn("{:display :offsets}")))
            .expect("offsets"),
        [edn("[1 [[\"fox\" [14]]]]")]
    );
    engine.remove_doc(&one).expect("remove");
    assert!(query("fox").is_empty());
    engine.clear_docs().expect("clear");
    assert_eq!(engine.doc_count().expect("count"), 0);
}

//! Facade integration test against a live JVM Datalevin server.
//! Runs only when DATALEVIN_TEST_SERVER is set (host:port of a JVM
//! server with the default datalevin/datalevin user).

use datalevin::{Connection, Keyword, Value};
use std::time::Duration;

fn kw(s: &str) -> Value {
    Value::Keyword(Keyword::from(s))
}

#[test]
fn remote_facade_end_to_end() {
    let Some(addr) = std::env::var("DATALEVIN_TEST_SERVER").ok() else {
        eprintln!("skipping: DATALEVIN_TEST_SERVER unset");
        return;
    };
    let conn = Connection::connect_remote_with(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        Duration::from_secs(30),
    )
    .expect("connect");
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_name = format!("r1a-facade-{unique}");
    let schema = Value::Map(vec![(
        kw("user/name"),
        Value::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    let db = conn
        .database_with_schema(&db_name, Some(&schema), None)
        .expect("open with schema");

    let tx1 = Value::Vector(vec![Value::Map(vec![
        (kw("db/id"), Value::Long(-1)),
        (kw("user/name"), Value::String("alice".into())),
    ])]);
    let report = db.transact(&tx1).expect("transact 1");
    assert!(matches!(report, Value::Map(_)), "{report:?}");

    // A second transact must not collide on the client-op id.
    let tx2 = Value::Vector(vec![Value::Map(vec![
        (kw("db/id"), Value::Long(-2)),
        (kw("user/name"), Value::String("bob".into())),
    ])]);
    db.transact(&tx2).expect("transact 2");

    let entity = db.entity(1).expect("entity");
    let alice = match &entity {
        Value::Map(entries) => entries
            .iter()
            .any(|(k, v)| *k == kw("user/name") && *v == Value::String("alice".into())),
        _ => false,
    };
    assert!(alice, "entity: {entity:?}");

    let datoms = db.e_datoms(1).expect("e-datoms");
    assert_eq!(datoms.len(), 1, "{datoms:?}");
    let av = db
        .av_datoms(&Keyword::from("user/name"), &Value::String("alice".into()))
        .expect("av-datoms");
    assert_eq!(av.len(), 1, "{av:?}");

    let rows = db
        .query("[:find ?n :where [_ :user/name ?n]]")
        .expect("query");
    let text = format!("{rows:?}");
    assert!(text.contains("alice") && text.contains("bob"), "{text}");

    let prepared = db
        .prepare("[:find ?n :where [_ :user/name ?n]]")
        .expect("prepare");
    for _ in 0..2 {
        let rows = prepared.execute(&[]).expect("prepared execute");
        let text = format!("{rows:?}");
        assert!(text.contains("alice"), "{text}");
    }

    // explain returns a JVM Plan object, outside the public model:
    // refused by name (plan section 6), never silently dropped.
    match db.explain("[:find ?n :where [_ :user/name ?n]]", &Value::Map(vec![])) {
        Err(e) => {
            let text = format!("{e:?}");
            assert!(text.contains("Plan"), "{text}");
        }
        Ok(plan) => panic!("expected named Plan refusal, got {plan:?}"),
    }

    let info = db.info().expect("db-info");
    assert!(matches!(info, Value::Map(_)), "{info:?}");

    let notice = db.listen(None, 0).expect("listen");
    assert!(matches!(notice, Value::Map(_)), "{notice:?}");

    // KV surface: open-kv, transact-kv put, get-value read.
    let kv_name = format!("r1a-kv-{unique}");
    let kv = conn.kv_database(&kv_name, None).expect("open-kv");
    kv.open_dbi("data", None).expect("open-dbi");
    kv.put(Some("data"), &Value::String("k1".into()), &Value::Long(42))
        .expect("kv put");
    let got = kv
        .get(Some("data"), &Value::String("k1".into()))
        .expect("kv get");
    assert_eq!(got, Some(Value::Long(42)), "{got:?}");
    let missing = kv
        .get(Some("data"), &Value::String("nope".into()))
        .expect("kv get missing");
    assert_eq!(missing, None, "{missing:?}");

    conn.close();
}

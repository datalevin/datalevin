#![cfg(feature = "client")]
//! Facade integration tests against a live JVM Datalevin server.
//! Marked `#[ignore]` so a plain `cargo test` reports them as
//! ignored (never silently passed); run explicitly with `--ignored`
//! and DATALEVIN_TEST_SERVER set to a running JVM server's
//! host:port (default datalevin/datalevin user).

use datalevin::{Connection, ErrorKind, Keyword, Value};
use std::time::Duration;

fn live_addr() -> String {
    std::env::var("DATALEVIN_TEST_SERVER").expect(
        "DATALEVIN_TEST_SERVER must be set when running live tests \
         with --ignored (start a JVM server first)",
    )
}

fn kw(s: &str) -> Value {
    Value::Keyword(Keyword::from(s))
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn remote_facade_end_to_end() {
    let addr = live_addr();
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

    // Missing entity: wildcard pull answers {:db/id 999} server-side;
    // entity() normalizes that absence to Value::Nil as documented.
    let missing = db.entity(999).expect("missing entity");
    assert_eq!(missing, Value::Nil, "{missing:?}");

    let datoms = db.e_datoms(1).expect("e-datoms");
    assert_eq!(datoms.len(), 1, "{datoms:?}");
    let av = db
        .av_datoms(&Keyword::from("user/name"), &Value::String("alice".into()))
        .expect("av-datoms");
    assert_eq!(av.len(), 1, "{av:?}");

    // Reverse-reference scan: `v-datoms` (ref attrs only) answers
    // with a seq (list), not a vector — both representations must
    // be accepted, with and without matches.
    let ref_schema = Value::Map(vec![
        (
            kw("user/name"),
            Value::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
        ),
        (
            kw("friend"),
            Value::Map(vec![(kw("db/valueType"), kw("db.type/ref"))]),
        ),
    ]);
    let ref_db_name = format!("r1a-ref-{unique}");
    let ref_db = conn
        .database_with_schema(&ref_db_name, Some(&ref_schema), None)
        .expect("open ref db");
    ref_db
        .transact(&Value::Vector(vec![
            Value::Map(vec![
                (kw("db/id"), Value::Long(-1)),
                (kw("user/name"), Value::String("alice".into())),
            ]),
            Value::Map(vec![
                (kw("db/id"), Value::Long(-2)),
                (kw("user/name"), Value::String("bob".into())),
                (kw("friend"), Value::Long(1)),
            ]),
        ]))
        .expect("ref tx");
    let rev = ref_db
        .v_datoms(&Value::Long(1))
        .expect("v-datoms with match");
    assert_eq!(rev.len(), 1, "{rev:?}");
    assert_eq!(rev[0].entity, 2, "{rev:?}");
    assert_eq!(rev[0].attribute, kw("friend"), "{rev:?}");
    let none = ref_db
        .v_datoms(&Value::Long(999))
        .expect("v-datoms without match");
    assert!(none.is_empty(), "{none:?}");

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

    // Plan records arrive as maps; `scan.rs` checks their contents.
    let plan = db
        .explain("[:find ?n :where [_ :user/name ?n]]", &Value::Map(vec![]))
        .expect("explain");
    assert!(matches!(plan, Value::Map(_)), "{plan:?}");

    let info = db.info().expect("db-info");
    assert!(matches!(info, Value::Map(_)), "{info:?}");

    let notice = db.listen(None, 0).expect("listen");
    assert!(matches!(notice, Value::Map(_)), "{notice:?}");

    // Large-result regression: >=1000 items make the server stream
    // the response as copy-out batches ending in :copy-done. The
    // client must assemble them (including tx tempids) and leave
    // the pooled connection aligned for subsequent requests.
    let bulk_tx = |prefix: &str, n: i64| {
        Value::Vector(
            (0..n)
                .map(|i| {
                    Value::Map(vec![
                        (kw("db/id"), Value::Long(-(i + 1))),
                        (kw("user/name"), Value::String(format!("{prefix}-{i}"))),
                    ])
                })
                .collect(),
        )
    };
    let row_count = |v: &Value| match v {
        Value::Set(rows) | Value::Vector(rows) => rows.len(),
        other => panic!("expected relation result, got {other:?}"),
    };

    let report = db.transact(&bulk_tx("bulk1050", 1050)).expect("bulk tx");
    let (tx_len, tempid_len) = match &report {
        Value::Map(entries) => {
            let get = |k: &str| entries.iter().find(|(ek, _)| *ek == kw(k));
            let tx_len = match get("tx-data") {
                Some((_, Value::Vector(d))) => d.len(),
                _ => panic!("tx-data missing in {report:?}"),
            };
            let tempid_len = match get("tempids") {
                Some((_, Value::Map(m))) => m.len(),
                _ => panic!("tempids missing in {report:?}"),
            };
            (tx_len, tempid_len)
        }
        other => panic!("expected tx report map, got {other:?}"),
    };
    // tempids carries the extra :db/current-tx entry; the server's
    // :max-eid moves into :db-info as on the JVM client.
    assert_eq!((tx_len, tempid_len), (1050, 1051));

    let all = db
        .query("[:find ?e ?n :where [?e :user/name ?n]]")
        .expect("query all");
    assert_eq!(row_count(&all), 1052, "{all:?}");

    // Subsequent requests on the pooled connection must not see
    // shifted leftover copy-out frames as their own results.
    let min = db
        .query("[:find (min ?e) :where [?e :user/name ?n]]")
        .expect(" subsequent min");
    let min_ok = match &min {
        Value::Long(1) => true,
        Value::Set(v) => matches!(v.as_slice(), [Value::Long(1)]),
        Value::List(v) => {
            matches!(v.as_slice(), [Value::Vector(inner)] if matches!(inner.as_slice(), [Value::Long(1)]))
        }
        Value::Vector(v) => {
            matches!(v.as_slice(), [Value::Long(1)])
                || matches!(v.as_slice(), [Value::Vector(inner)] if matches!(inner.as_slice(), [Value::Long(1)]))
        }
        _ => false,
    };
    assert!(min_ok, "min query after copy-out: {min:?}");
    let again = db
        .query("[:find ?e ?n :where [?e :user/name ?n]]")
        .expect("query again");
    assert_eq!(row_count(&again), 1052, "{again:?}");

    // A 600-entity tx (response also streams: 600 datoms + tempids
    // crosses the 1000-item threshold via tempid entries).
    let report600 = db.transact(&bulk_tx("bulk600", 600)).expect("bulk600 tx");
    assert!(matches!(report600, Value::Map(_)), "{report600:?}");
    let total = db
        .query("[:find ?e ?n :where [?e :user/name ?n]]")
        .expect("query total");
    assert_eq!(row_count(&total), 1652, "{total:?}");

    // Prepared queries stay bound to their original database: the
    // same prepared count query on two databases returns each
    // database's own count (fields are private; handles cannot be
    // re-pointed at another database).
    let db2_name = format!("r1a-prepared-b-{unique}");
    let db2 = conn
        .database_with_schema(&db2_name, Some(&schema), None)
        .expect("open db2");
    db2.transact(&bulk_tx("other600", 600))
        .expect("db2 bulk tx");

    let count_query = "[:find ?e :where [?e :user/name ?n]]";
    let prepared_a = db.prepare(count_query).expect("prepare on A");
    let prepared_b = db2.prepare(count_query).expect("prepare on B");
    assert_ne!(prepared_a.id(), prepared_b.id());
    assert_eq!(prepared_a.db().name(), db.name());
    assert_eq!(prepared_b.db().name(), db2.name());

    let rows_a = prepared_a.execute(&[]).expect("prepared A");
    assert_eq!(row_count(&rows_a), 1652, "{rows_a:?}");
    let rows_b = prepared_b.execute(&[]).expect("prepared B");
    assert_eq!(row_count(&rows_b), 600, "{rows_b:?}");
    // Second executions take the execute-prepared path and must
    // still answer from their own registered bindings.
    let rows_a2 = prepared_a.execute(&[]).expect("prepared A again");
    assert_eq!(row_count(&rows_a2), 1652, "{rows_a2:?}");
    let rows_b2 = prepared_b.execute(&[]).expect("prepared B again");
    assert_eq!(row_count(&rows_b2), 600, "{rows_b2:?}");

    // KV surface: open-kv, transact-kv put, get-value read.
    let kv_name = format!("r1a-kv-{unique}");
    let kv = conn.kv_database(&kv_name, None).expect("open-kv");
    // An empty DBI name is rejected client-side, before any wire use.
    let empty_err = kv
        .put("", &Value::String("k1".into()), &Value::Long(1))
        .expect_err("empty DBI name must be rejected");
    assert!(
        empty_err.message.contains("DBI name must not be empty"),
        "{empty_err:?}"
    );
    assert!(
        matches!(empty_err.kind, datalevin::ErrorKind::Protocol(_)),
        "{empty_err:?}"
    );

    kv.open_dbi("data", None).expect("open-dbi");
    kv.put("data", &Value::String("k1".into()), &Value::Long(42))
        .expect("kv put");
    let got = kv.get("data", &Value::String("k1".into())).expect("kv get");
    assert_eq!(got, Some(Value::Long(42)), "{got:?}");
    let missing = kv
        .get("data", &Value::String("nope".into()))
        .expect("kv get missing");
    assert_eq!(missing, None, "{missing:?}");

    conn.close();
}

/// Lost-reply regression: a proxy drops the transaction response
/// after the server commits, then refuses the client's reconnect.
/// The transact must surface `WriteIndeterminate` carrying the
/// original client-op id (not the raw connection error), and
/// retrying with that id must return the recorded outcome exactly
/// once.
#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn lost_tx_reply_preserves_write_uncertainty() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let addr = live_addr();

    let drop_armed = Arc::new(AtomicBool::new(false));
    let refuse_next = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let drop_armed = drop_armed.clone();
        let refuse_next = refuse_next.clone();
        let target = addr.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let refused =
                    refuse_next.try_update(Ordering::SeqCst, Ordering::SeqCst, |n: usize| {
                        n.checked_sub(1)
                    });
                if refused.is_ok() {
                    drop(client);
                    continue;
                }
                let Ok(mut upstream) = std::net::TcpStream::connect(&target) else {
                    continue;
                };
                let drop_this = Arc::new(AtomicBool::new(false));
                let mut c2s_stream = client.try_clone().unwrap();
                let mut s2c_up = upstream.try_clone().unwrap();
                let (d1, a1) = (drop_this.clone(), drop_armed.clone());
                std::thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match c2s_stream.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                let chunk = &buf[..n];
                                let needle = b"tx-data+db-info";
                                if a1.swap(false, Ordering::SeqCst)
                                    && chunk.windows(needle.len()).any(|w| w == needle)
                                {
                                    d1.store(true, Ordering::SeqCst);
                                }
                                if s2c_up.write_all(chunk).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = s2c_up.shutdown(std::net::Shutdown::Both);
                });
                std::thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match upstream.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if drop_this.load(Ordering::SeqCst) {
                                    // The commit already happened
                                    // server-side; swallow the reply.
                                    let _ = upstream.shutdown(std::net::Shutdown::Both);
                                    let _ = client.shutdown(std::net::Shutdown::Both);
                                    break;
                                }
                                if client.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = client.shutdown(std::net::Shutdown::Both);
                });
            }
        });
    }

    let conn = Connection::connect_remote_with(
        &proxy_addr,
        Some("datalevin"),
        Some("datalevin"),
        Duration::from_secs(30),
    )
    .expect("connect via proxy");
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_name = format!("r1a-lost-reply-{unique}");
    let schema = Value::Map(vec![(
        kw("user/name"),
        Value::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    let db = conn
        .database_with_schema(&db_name, Some(&schema), None)
        .expect("open via proxy");

    let tx = Value::Vector(vec![Value::Map(vec![
        (kw("db/id"), Value::Long(-1)),
        (kw("user/name"), Value::String("lost-alice".into())),
    ])]);

    // Arm the drop for the tx response, and refuse the pool's first
    // reconnect attempt afterwards.
    drop_armed.store(true, Ordering::SeqCst);
    refuse_next.store(1, Ordering::SeqCst);
    let err = db.transact(&tx).expect_err("lost reply must not succeed");
    assert_eq!(
        err.kind,
        datalevin::ErrorKind::WriteIndeterminate,
        "{err:?}"
    );
    let op_id = err
        .client_op_id()
        .expect("indeterminate error preserves client-op id");

    // The write committed server-side. Retrying with the preserved
    // operation id returns the recorded outcome, exactly once.
    let report = db
        .transact_with_op(&tx, op_id)
        .expect("retry with preserved op id");
    assert!(matches!(report, Value::Map(_)), "{report:?}");
    let rows = db
        .query("[:find ?e :where [?e :user/name \"lost-alice\"]]")
        .expect("count lost-alice");
    let count = match &rows {
        Value::Set(v) | Value::Vector(v) | Value::List(v) => v.len(),
        other => panic!("expected relation, got {other:?}"),
    };
    assert_eq!(count, 1, "write applied exactly once: {rows:?}");

    conn.close();
}

/// Anonymous (credential-less) connect must fail fast with an
/// authentication error, mirroring the JVM client — never loop on
/// `:reconnect` until the request timeout.
#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn anonymous_connect_remote_fails_fast() {
    let addr = live_addr();
    let started = std::time::Instant::now();
    let err = Connection::connect_remote_with(&addr, None, None, Duration::from_secs(10))
        .expect_err("anonymous connect must be rejected");
    assert!(started.elapsed() < Duration::from_secs(8), "{err:?}");
    assert!(
        !matches!(err.kind, datalevin::ErrorKind::Timeout { .. }),
        "{err:?}"
    );
    assert!(err.message.contains("Authentication failure"), "{err:?}");
}

/// Uncertainty-preservation regression: the relay drops the
/// committed transaction's response, then answers the retry with a
/// simulated non-retryable `:server/busy` error without forwarding
/// it. The client must still surface `WriteIndeterminate` carrying
/// the original operation id — the busy error on the retry does not
/// establish the original outcome (the write had committed).
#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn lost_reply_then_error_response_preserves_indeterminate() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn read_raw_frame(stream: &mut std::net::TcpStream) -> Option<Vec<u8>> {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).ok()?;
        let total = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        if total < 5 {
            return None;
        }
        let mut frame = header.to_vec();
        let mut rest = vec![0u8; total - 5];
        stream.read_exact(&mut rest).ok()?;
        frame.extend_from_slice(&rest);
        Some(frame)
    }

    fn busy_error_frame() -> Vec<u8> {
        let err = Value::Map(vec![
            (kw("type"), kw("error-response")),
            (
                kw("message"),
                Value::String("Database writer is busy; retry the request later".into()),
            ),
            (
                kw("err-data"),
                Value::Map(vec![
                    (kw("error"), kw("server/busy")),
                    (kw("retryable?"), Value::Bool(false)),
                ]),
            ),
        ]);
        let payload = datalevin::fast_freeze(&err).expect("freeze busy error");
        let mut frame = vec![0x02u8]; // nippy, uncompressed
        frame.extend_from_slice(&((payload.len() + 5) as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        frame
    }

    let addr = live_addr();
    let tx_seen = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let tx_seen = tx_seen.clone();
        let target = addr.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let Ok(mut upstream) = std::net::TcpStream::connect(&target) else {
                    continue;
                };
                let drop_this = Arc::new(AtomicBool::new(false));
                let mut c2s_in = client.try_clone().unwrap();
                let mut c2s_out = upstream.try_clone().unwrap();
                let mut s2c_in = upstream.try_clone().unwrap();
                let mut s2c_out = client.try_clone().unwrap();
                let mut busy_out = client.try_clone().unwrap();
                let (seen1, drop1) = (tx_seen.clone(), drop_this.clone());
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut c2s_in) {
                        let is_tx = frame
                            .windows(b"tx-data+db-info".len())
                            .any(|w| w == b"tx-data+db-info");
                        if is_tx {
                            let n = seen1.fetch_add(1, Ordering::SeqCst);
                            if n == 0 {
                                // First attempt: forward, drop reply.
                                drop1.store(true, Ordering::SeqCst);
                            } else if n == 1 {
                                // Retry: simulate a non-retryable
                                // busy error locally; never forward.
                                // Write BEFORE any shutdown: closing
                                // the upstream first lets the s2c pump
                                // EOF and shut the client socket before
                                // the busy frame lands.
                                let _ = busy_out.write_all(&busy_error_frame());
                                let _ = busy_out.flush();
                                let _ = busy_out.shutdown(std::net::Shutdown::Write);
                                let _ = c2s_out.shutdown(std::net::Shutdown::Both);
                                return;
                            }
                        }
                        if c2s_out.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = c2s_out.shutdown(std::net::Shutdown::Both);
                });
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut s2c_in) {
                        eprintln!(
                            "relay: s2c frame len={} drop={}",
                            frame.len(),
                            drop_this.load(Ordering::SeqCst)
                        );
                        if drop_this.load(Ordering::SeqCst) {
                            let _ = s2c_in.shutdown(std::net::Shutdown::Both);
                            let _ = s2c_out.shutdown(std::net::Shutdown::Both);
                            return;
                        }
                        if s2c_out.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = s2c_out.shutdown(std::net::Shutdown::Both);
                });
                let _ = &mut client;
                let _ = &mut upstream;
            }
        });
    }

    let conn = Connection::connect_remote_with(
        &proxy_addr,
        Some("datalevin"),
        Some("datalevin"),
        Duration::from_secs(30),
    )
    .expect("connect via relay");
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_name = format!("r1a-busy-retry-{unique}");
    let schema = Value::Map(vec![(
        kw("user/name"),
        Value::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    let db = conn
        .database_with_schema(&db_name, Some(&schema), None)
        .expect("open via relay");

    let tx = Value::Vector(vec![Value::Map(vec![
        (kw("db/id"), Value::Long(-1)),
        (kw("user/name"), Value::String("busy-alice".into())),
    ])]);
    let err = db
        .transact(&tx)
        .expect_err("lost reply + busy retry must not succeed");
    assert_eq!(
        err.kind,
        datalevin::ErrorKind::WriteIndeterminate,
        "{err:?}"
    );
    let op_id = err
        .client_op_id()
        .expect("indeterminate preserves original operation id");
    let error_key = err
        .data
        .iter()
        .find(|(k, _)| k.as_ref() == "error")
        .map(|(_, v)| v.clone());
    assert_eq!(
        error_key,
        Some(Value::Keyword(Keyword::from("ha/write-indeterminate"))),
        "{err:?}"
    );

    // The write committed on the first attempt. Retrying with the
    // preserved operation id returns the recorded outcome, and the
    // entity exists exactly once.
    db.transact_with_op(&tx, op_id)
        .expect("retry with preserved op id");
    let rows = db
        .query("[:find ?e :where [?e :user/name \"busy-alice\"]]")
        .expect("count busy-alice");
    let count = match &rows {
        Value::Set(v) | Value::Vector(v) | Value::List(v) => v.len(),
        other => panic!("expected relation, got {other:?}"),
    };
    assert_eq!(count, 1, "write applied exactly once: {rows:?}");

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn transaction_reports_repeat_no_keys() {
    fn check(value: &Value) {
        match value {
            Value::Map(entries) => {
                for (i, (key, value)) in entries.iter().enumerate() {
                    let repeated = entries[..i].iter().any(|(earlier, _)| earlier == key);
                    assert!(!repeated, "repeated {key:?} in {entries:?}");
                    check(value);
                }
            }
            Value::Vector(items) | Value::List(items) => items.iter().for_each(check),
            _ => {}
        }
    }
    fn get<'a>(map: &'a Value, name: &str) -> Option<&'a Value> {
        match map {
            Value::Map(entries) => entries
                .iter()
                .find(|(key, _)| *key == kw(name))
                .map(|(_, value)| value),
            other => panic!("expected a map, got {other:?}"),
        }
    }
    let conn = Connection::connect_remote_with(
        &live_addr(),
        Some("datalevin"),
        Some("datalevin"),
        Duration::from_secs(30),
    )
    .expect("connect");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let db = conn.database(&format!("report-{nanos}")).expect("open");
    let add = |name: &str| {
        Value::Vector(vec![Value::Map(vec![
            (kw("db/id"), Value::Long(-1)),
            (kw("name"), Value::String(name.into())),
        ])])
    };
    let check_report = |report: &Value, max_eid: i64| {
        check(report);
        let info = get(report, "db-info").expect("db-info");
        assert_eq!(get(info, "max-eid"), Some(&Value::Long(max_eid)));
        let tempids = get(report, "tempids").expect("tempids");
        assert_eq!(get(tempids, "max-eid"), None);
    };
    check_report(&db.transact(&add("a")).expect("transact"), 1);
    let tx = db.open_transaction().expect("open transaction");
    check_report(&tx.transact(&add("b")).expect("transact in tx"), 2);
    check_report(&tx.transact(&add("c")).expect("transact in tx"), 3);
    tx.commit().expect("commit");
    check_report(&db.transact(&add("d")).expect("transact"), 4);
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn a_closed_connection_starts_no_transactions() {
    let connect = || {
        Connection::connect_remote_with(
            &live_addr(),
            Some("datalevin"),
            Some("datalevin"),
            Duration::from_secs(30),
        )
        .expect("connect")
    };
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let (db_name, kv_name) = (format!("closed-dl-{nanos}"), format!("closed-kv-{nanos}"));
    let conn = connect();
    let db = conn.database(&db_name).expect("open");
    let kv = conn.kv_database(&kv_name, None).expect("open kv");
    let open_before = db.open_transaction().expect("open transaction");

    // Closing one clone closes the connection the handles share.
    conn.clone().close();
    let error = db.open_transaction().err().expect("datalog refused");
    assert_eq!(error.kind, ErrorKind::Closed);
    let error = kv.open_transaction().err().expect("kv refused");
    assert_eq!(error.kind, ErrorKind::Closed);

    let tx = Value::Vector(vec![Value::Map(vec![
        (kw("db/id"), Value::Long(1)),
        (kw("name"), Value::String("kept".into())),
    ])]);
    open_before.transact(&tx).expect("write");
    open_before.commit().expect("commit");

    // The refusals left no writer slot held on either store.
    let conn = connect();
    let db = conn.database(&db_name).expect("reopen");
    assert_eq!(
        db.query("[:find ?n . :where [1 :name ?n]]").expect("query"),
        Value::from("kept")
    );
    db.open_transaction()
        .expect("reopen tx")
        .abort()
        .expect("abort");
    let kv = conn.kv_database(&kv_name, None).expect("reopen kv");
    kv.open_transaction()
        .expect("reopen tx")
        .abort()
        .expect("abort");
}

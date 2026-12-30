//! C ABI surface tests (in-process calls through the exported
//! functions). Live-server tests are `#[ignore]`d like the other
//! crates': run with `--ignored` and DATALEVIN_TEST_SERVER set.

use datalevin::Value;
use datalevin_ffi::*;
use std::ffi::{CStr, CString};

// Safe test wrappers: the pointer arguments below are all
// test-controlled (CStrings/out-params owned by the test), which is
// exactly the caller contract the unsafe exports require.
fn connect_remote(
    addr: *const std::os::raw::c_char,
    user: *const std::os::raw::c_char,
    pass: *const std::os::raw::c_char,
    timeout_ms: u64,
    out: *mut *mut datalevin_connection,
) -> DatalevinStatus {
    unsafe { datalevin_connect_remote(addr, user, pass, timeout_ms, out) }
}

fn connection_free(conn: *mut datalevin_connection) {
    unsafe { datalevin_connection_free(conn) }
}

fn database_open(
    conn: *mut datalevin_connection,
    name: *const std::os::raw::c_char,
    schema: *const u8,
    schema_len: usize,
    out: *mut *mut datalevin_database,
) -> DatalevinStatus {
    unsafe { datalevin_database_open(conn, name, schema, schema_len, out) }
}

fn database_free(db: *mut datalevin_database) {
    unsafe { datalevin_database_free(db) }
}

fn db_transact(
    db: *mut datalevin_database,
    tx: *const u8,
    tx_len: usize,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    unsafe { datalevin_db_transact(db, tx, tx_len, out) }
}

fn db_query(
    db: *mut datalevin_database,
    query: *const std::os::raw::c_char,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    unsafe { datalevin_db_query(db, query, out) }
}

fn db_entity(
    db: *mut datalevin_database,
    entity: i64,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    unsafe { datalevin_db_entity(db, entity, out) }
}

fn db_transact_with_op(
    db: *mut datalevin_database,
    tx: *const u8,
    tx_len: usize,
    op_id: *const u8,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    unsafe { datalevin_db_transact_with_op(db, tx, tx_len, op_id, out) }
}

fn last_error_client_op_id(out: *mut u8) -> DatalevinStatus {
    unsafe { datalevin_last_error_client_op_id(out) }
}

fn free_bytes(ptr: *mut u8, len: usize) {
    unsafe { datalevin_free_bytes(ptr, len) }
}

fn last_error() -> (u32, String, String) {
    let err = datalevin_last_error();
    assert!(!err.is_null());
    let code = unsafe { (*err).code };
    let kind = unsafe { CStr::from_ptr((*err).kind) }
        .to_string_lossy()
        .into_owned();
    let message = unsafe { CStr::from_ptr((*err).message) }
        .to_string_lossy()
        .into_owned();
    (code, kind, message)
}

#[test]
fn abi_version_and_error_slot_basics() {
    assert_eq!(datalevin_abi_version(), (1 << 16) | 2);
    let (code, kind, _) = last_error();
    assert_eq!(code, 0);
    assert_eq!(kind, "");
}

#[test]
fn null_and_invalid_arguments_are_rejected_without_crashing() {
    // Null addr.
    let status = connect_remote(
        std::ptr::null(),
        std::ptr::null(),
        std::ptr::null(),
        1000,
        std::ptr::null_mut(),
    );
    assert_eq!(status, DatalevinStatus::InvalidArgument);
    let (code, _, _) = last_error();
    assert_eq!(code, DatalevinStatus::InvalidArgument as u32);

    // Null out-pointer (with a valid addr string).
    let addr = CString::new("127.0.0.1:8898").unwrap();
    let status = connect_remote(
        addr.as_ptr(),
        std::ptr::null(),
        std::ptr::null(),
        1000,
        std::ptr::null_mut(),
    );
    assert_eq!(status, DatalevinStatus::InvalidArgument);

    // Null-handle frees are no-ops.
    connection_free(std::ptr::null_mut());
    database_free(std::ptr::null_mut());
    free_bytes(std::ptr::null_mut(), 0);

    // Null database on a database call.
    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    let status = db_query(std::ptr::null_mut(), addr.as_ptr(), &mut out);
    assert_eq!(status, DatalevinStatus::InvalidArgument);
}

#[test]
fn refused_connect_reports_transport_error() {
    let addr = CString::new("127.0.0.1:1").unwrap();
    let user = CString::new("datalevin").unwrap();
    let pass = CString::new("datalevin").unwrap();
    let mut conn: *mut datalevin_connection = std::ptr::null_mut();
    let status = connect_remote(addr.as_ptr(), user.as_ptr(), pass.as_ptr(), 2000, &mut conn);
    assert_eq!(status, DatalevinStatus::Error);
    assert!(conn.is_null());
    let (code, kind, message) = last_error();
    assert_eq!(code, DatalevinStatus::Error as u32);
    assert_eq!(kind, "transport", "{message}");

    // No preserved operation id on an ordinary transport error.
    let mut buf = [0u8; 16];
    assert_eq!(
        last_error_client_op_id(buf.as_mut_ptr()),
        DatalevinStatus::Error
    );
    // Null out is invalid argument (checked before absence).
    assert_eq!(
        last_error_client_op_id(std::ptr::null_mut()),
        DatalevinStatus::InvalidArgument
    );
}

fn thaw_out(out: &DatalevinBytes) -> Value {
    let bytes = if out.ptr.is_null() {
        &[][..]
    } else {
        unsafe { std::slice::from_raw_parts(out.ptr, out.len) }
    };
    datalevin::fast_thaw(bytes).expect("thaw output")
}

fn assert_report(report: Value) {
    fn get<'a>(map: &'a Value, key: &str) -> Option<&'a Value> {
        let Value::Map(entries) = map else {
            panic!("{map:?}")
        };
        let key = Value::Keyword(key.into());
        entries.iter().find(|(k, _)| k == &key).map(|(_, v)| v)
    }
    assert!(matches!(get(&report, "tx-data"), Some(Value::Vector(_))));
    let tempids = get(&report, "tempids").unwrap();
    assert_eq!(get(tempids, "max-eid"), None);
    assert!(get(tempids, "db/current-tx").is_some());
    let info = get(&report, "db-info").unwrap();
    for key in ["max-eid", "max-tx", "last-modified", "schema-revision"] {
        assert!(matches!(get(info, key), Some(Value::Long(_))), "{report:?}");
    }
    assert_eq!(get(info, "max-eid"), Some(&Value::Long(1)));
    assert_eq!(get(info, "opts"), None);
}

fn assert_query_inputs(db: *mut datalevin_database, attr: &str, name: &str) {
    let query = CString::new(format!(
        "[:find ?n . :in $ ?e ?n :where [?e :{attr} ?n]]"
    ))
    .unwrap();
    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    let mut run = |input: Value| {
        let bytes = datalevin::fast_freeze(&input).unwrap();
        unsafe {
            datalevin_db_query_with_inputs(
                db,
                query.as_ptr(),
                bytes.as_ptr(),
                bytes.len(),
                &mut out,
            )
        }
    };
    let name = Value::String(name.into());
    assert_eq!(run(name.clone()), DatalevinStatus::InvalidArgument);
    let args = Value::Vector(vec![Value::Long(1), name.clone()]);
    assert_eq!(run(args), DatalevinStatus::Ok, "{:?}", last_error());
    assert_eq!(thaw_out(&out), name);
    free_bytes(out.ptr, out.len);
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn remote_round_trip_through_c_abi() {
    let addr = std::env::var("DATALEVIN_TEST_SERVER")
        .expect("DATALEVIN_TEST_SERVER must be set with --ignored");
    let addr_c = CString::new(addr).unwrap();
    let user = CString::new("datalevin").unwrap();
    let pass = CString::new("datalevin").unwrap();
    let mut conn: *mut datalevin_connection = std::ptr::null_mut();
    assert_eq!(
        connect_remote(
            addr_c.as_ptr(),
            user.as_ptr(),
            pass.as_ptr(),
            30_000,
            &mut conn,
        ),
        DatalevinStatus::Ok
    );

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_name = CString::new(format!("ffi-live-{unique}")).unwrap();
    let schema = Value::Map(vec![(
        Value::Keyword(datalevin::Keyword::from("user/name")),
        Value::Map(vec![(
            Value::Keyword(datalevin::Keyword::from("db/valueType")),
            Value::Keyword(datalevin::Keyword::from("db.type/string")),
        )]),
    )]);
    let schema_bytes = datalevin::fast_freeze(&schema).unwrap();
    let mut db: *mut datalevin_database = std::ptr::null_mut();
    assert_eq!(
        database_open(
            conn,
            db_name.as_ptr(),
            schema_bytes.as_ptr(),
            schema_bytes.len(),
            &mut db,
        ),
        DatalevinStatus::Ok
    );

    let tx = Value::Vector(vec![Value::Map(vec![
        (
            Value::Keyword(datalevin::Keyword::from("db/id")),
            Value::Long(-1),
        ),
        (
            Value::Keyword(datalevin::Keyword::from("user/name")),
            Value::String("alice".into()),
        ),
    ])]);
    let tx_bytes = datalevin::fast_freeze(&tx).unwrap();
    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    assert_eq!(
        db_transact(db, tx_bytes.as_ptr(), tx_bytes.len(), &mut out),
        DatalevinStatus::Ok
    );
    assert_report(thaw_out(&out));
    free_bytes(out.ptr, out.len);
    assert_query_inputs(db, "user/name", "alice");

    let query = CString::new("[:find ?n :where [_ :user/name ?n]]").unwrap();
    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    assert_eq!(db_query(db, query.as_ptr(), &mut out), DatalevinStatus::Ok);
    let rows = thaw_out(&out);
    assert!(format!("{rows:?}").contains("alice"), "{rows:?}");
    free_bytes(out.ptr, out.len);

    // Missing entity -> Nil through the ABI.
    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    assert_eq!(db_entity(db, 999, &mut out), DatalevinStatus::Ok);
    assert_eq!(thaw_out(&out), Value::Nil);
    free_bytes(out.ptr, out.len);

    database_free(db);
    connection_free(conn);
}

/// Lost-reply recovery through the C ABI: the relay drops the
/// committed transaction's response and refuses the reconnect; the
/// FFI caller recovers the preserved operation id from the
/// indeterminate error and retries with it, getting the recorded
/// outcome exactly once.
#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn lost_reply_recovery_through_c_abi() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let addr = std::env::var("DATALEVIN_TEST_SERVER")
        .expect("DATALEVIN_TEST_SERVER must be set with --ignored");

    let drop_armed = Arc::new(AtomicBool::new(false));
    let refuse_next = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let (drop0, refuse0) = (drop_armed.clone(), refuse_next.clone());
        let target = addr.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let refused = refuse0.try_update(Ordering::SeqCst, Ordering::SeqCst, |n: usize| {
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
                let mut c2s_in = client.try_clone().unwrap();
                let mut c2s_out = upstream.try_clone().unwrap();
                let (d1, a1) = (drop_this.clone(), drop0.clone());
                std::thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match c2s_in.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                let chunk = &buf[..n];
                                let needle = b"tx-data+db-info";
                                if a1.swap(false, Ordering::SeqCst)
                                    && chunk.windows(needle.len()).any(|w| w == needle)
                                {
                                    d1.store(true, Ordering::SeqCst);
                                }
                                if c2s_out.write_all(chunk).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = c2s_out.shutdown(std::net::Shutdown::Both);
                });
                std::thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match upstream.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if drop_this.load(Ordering::SeqCst) {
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

    let addr_c = CString::new(proxy_addr).unwrap();
    let user = CString::new("datalevin").unwrap();
    let pass = CString::new("datalevin").unwrap();
    let mut conn: *mut datalevin_connection = std::ptr::null_mut();
    assert_eq!(
        connect_remote(
            addr_c.as_ptr(),
            user.as_ptr(),
            pass.as_ptr(),
            30_000,
            &mut conn
        ),
        DatalevinStatus::Ok
    );
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_name = CString::new(format!("ffi-lost-{unique}")).unwrap();
    let schema = Value::Map(vec![(
        Value::Keyword(datalevin::Keyword::from("user/name")),
        Value::Map(vec![(
            Value::Keyword(datalevin::Keyword::from("db/valueType")),
            Value::Keyword(datalevin::Keyword::from("db.type/string")),
        )]),
    )]);
    let schema_bytes = datalevin::fast_freeze(&schema).unwrap();
    let mut db: *mut datalevin_database = std::ptr::null_mut();
    assert_eq!(
        database_open(
            conn,
            db_name.as_ptr(),
            schema_bytes.as_ptr(),
            schema_bytes.len(),
            &mut db,
        ),
        DatalevinStatus::Ok
    );

    let tx = Value::Vector(vec![Value::Map(vec![
        (
            Value::Keyword(datalevin::Keyword::from("db/id")),
            Value::Long(-1),
        ),
        (
            Value::Keyword(datalevin::Keyword::from("user/name")),
            Value::String("alice".into()),
        ),
    ])]);
    let tx_bytes = datalevin::fast_freeze(&tx).unwrap();

    drop_armed.store(true, Ordering::SeqCst);
    refuse_next.store(1, Ordering::SeqCst);
    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    let status = db_transact(db, tx_bytes.as_ptr(), tx_bytes.len(), &mut out);
    assert_eq!(status, DatalevinStatus::Error, "lost reply must error");
    let (_, kind, _) = last_error();
    assert_eq!(kind, "ha/write-indeterminate", "{kind}");

    let mut op_id = [0u8; 16];
    assert_eq!(
        last_error_client_op_id(op_id.as_mut_ptr()),
        DatalevinStatus::Ok,
        "indeterminate error must preserve the operation id"
    );

    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    assert_eq!(
        db_transact_with_op(
            db,
            tx_bytes.as_ptr(),
            tx_bytes.len(),
            op_id.as_ptr(),
            &mut out
        ),
        DatalevinStatus::Ok,
        "retry with preserved id returns recorded outcome"
    );
    let report = thaw_out(&out);
    assert!(matches!(report, Value::Map(_)), "{report:?}");
    free_bytes(out.ptr, out.len);

    // Find entities, not names: results are sets, so a second "alice"
    // from a repeated write would not add a row of names.
    let query = CString::new("[:find ?e ?n :where [?e :user/name ?n]]").unwrap();
    let mut out = DatalevinBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    assert_eq!(db_query(db, query.as_ptr(), &mut out), DatalevinStatus::Ok);
    let rows = thaw_out(&out);
    let count = match &rows {
        Value::Set(v) | Value::Vector(v) | Value::List(v) => v.len(),
        other => panic!("expected relation, got {other:?}"),
    };
    assert_eq!(count, 1, "write applied exactly once: {rows:?}");
    free_bytes(out.ptr, out.len);

    database_free(db);
    connection_free(conn);
}

#[test]
fn embedded_arguments() {
    let mut conn = std::ptr::null_mut();
    unsafe {
        assert_eq!(
            datalevin_open_embedded(std::ptr::null(), &mut conn),
            DatalevinStatus::InvalidArgument
        );
        assert_eq!(
            datalevin_open_embedded(c".".as_ptr(), std::ptr::null_mut()),
            DatalevinStatus::InvalidArgument
        );
        #[cfg(not(feature = "graal"))]
        assert_eq!(
            datalevin_open_embedded(c".".as_ptr(), &mut conn),
            DatalevinStatus::Unsupported
        );
    }
    assert!(conn.is_null());
}

#[cfg(feature = "graal")]
fn person_tx() -> Value {
    Value::Vector(vec![Value::Map(vec![
        (Value::Keyword("db/id".into()), Value::Long(1)),
        (Value::Keyword("name".into()), Value::String("Mira".into())),
    ])])
}

#[cfg(feature = "graal")]
#[test]
#[ignore = "requires DATALEVIN_GRAAL_LIBRARY"]
fn embedded_ffi_reopen() {
    let root = tempfile::tempdir().unwrap();
    let path = CString::new(root.path().to_str().unwrap()).unwrap();
    let kw = |s: &str| Value::Keyword(s.into());
    let name = Value::String("Mira".into());
    let tx = datalevin::fast_freeze(&person_tx()).unwrap();
    let schema = Value::Map(vec![(
        kw("name"),
        Value::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    let schema = datalevin::fast_freeze(&schema).unwrap();
    let pattern = Value::Vector(vec![kw("name")]);
    let pattern = datalevin::fast_freeze(&pattern).unwrap();
    let ok =
        |status| assert_eq!(status, DatalevinStatus::Ok, "{:?}", last_error());
    let query = c"[:find ?n . :where [1 :name ?n]]";

    for i in 0..3 {
        let mut conn = std::ptr::null_mut();
        let mut db = std::ptr::null_mut();
        let mut out = DatalevinBytes {
            ptr: std::ptr::null_mut(),
            len: 0,
        };
        ok(unsafe { datalevin_open_embedded(path.as_ptr(), &mut conn) });
        ok(database_open(
            conn,
            c".".as_ptr(),
            schema.as_ptr(),
            schema.len(),
            &mut db,
        ));
        if i == 0 {
            ok(db_transact(db, tx.as_ptr(), tx.len(), &mut out));
            assert_report(thaw_out(&out));
            free_bytes(out.ptr, out.len);
            assert_query_inputs(db, "name", "Mira");
        }
        let unsupported = c"[:find ?n :where [1 :name ?n] [(missing-fn ?n)]]";
        assert_eq!(
            db_query(db, unsupported.as_ptr(), &mut out),
            DatalevinStatus::Unsupported,
            "{:?}",
            last_error()
        );
        assert_eq!(last_error().1, "embedded/no-eval");
        let bad = c"[:find ?missing :where [1 :name ?n]]";
        assert_eq!(
            db_query(db, bad.as_ptr(), &mut out),
            DatalevinStatus::Error
        );
        assert!(last_error().2.contains("?missing"));
        ok(db_query(db, query.as_ptr(), &mut out));
        assert_eq!(thaw_out(&out), name);
        free_bytes(out.ptr, out.len);
        ok(unsafe {
            datalevin_db_pull(db, pattern.as_ptr(), pattern.len(), 1, &mut out)
        });
        assert_eq!(
            thaw_out(&out),
            Value::Map(vec![(kw("name"), name.clone())])
        );
        free_bytes(out.ptr, out.len);
        ok(db_entity(db, 999, &mut out));
        assert_eq!(thaw_out(&out), Value::Nil);
        free_bytes(out.ptr, out.len);
        connection_free(conn);
        assert_eq!(
            db_query(db, query.as_ptr(), &mut out),
            DatalevinStatus::Error
        );
        assert_eq!(last_error().1, "client/closed");
        database_free(db);
    }
}

#[cfg(feature = "graal")]
#[test]
#[ignore = "requires DATALEVIN_GRAAL_LIBRARY"]
fn embedded_facade_threads() {
    use datalevin::{Connection, ErrorKind};
    let root = tempfile::tempdir().unwrap();
    let conn =
        Connection::open_embedded(root.path().to_str().unwrap()).unwrap();
    assert!(conn.database("../other").is_err());
    let db = conn.database("people").unwrap();
    let name = Value::String("Mira".into());
    db.transact_ack(&person_tx()).unwrap();
    assert!(matches!(
        db.open_transaction().err().unwrap().kind,
        ErrorKind::UnsupportedFeature { .. }
    ));
    let query = "[:find ?e . :in $ ?n :where [?e :name ?n]]";
    let start = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                start.wait();
                for _ in 0..8 {
                    let inputs = std::slice::from_ref(&name);
                    assert_eq!(
                        db.query_with_inputs(query, inputs).unwrap(),
                        Value::Long(1)
                    );
                }
            });
        }
    });
    // Exercise the image's compression path for giant datoms.
    let large = Value::String("z".repeat(1 << 20));
    let tx = Value::Vector(vec![Value::Map(vec![
        (Value::Keyword("db/id".into()), Value::Long(2)),
        (Value::Keyword("name".into()), large.clone()),
    ])]);
    db.transact_ack(&tx).unwrap();
    let result = db.query("[:find ?n . :where [2 :name ?n]]").unwrap();
    assert!(result == large, "giant datom round trip failed");
    let other = conn.database("other").unwrap();
    assert_eq!(other.entity(1).unwrap(), Value::Nil);
    drop(other);
    conn.clone().close();
    assert!(conn.is_closed());
    assert_eq!(db.entity(1).unwrap_err().kind, ErrorKind::Closed);
    assert_eq!(conn.database("other").unwrap_err().kind, ErrorKind::Closed);
}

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
    assert_eq!(datalevin_abi_version(), 1 << 16);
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
}

fn thaw_out(out: &DatalevinBytes) -> Value {
    let bytes = if out.ptr.is_null() {
        &[][..]
    } else {
        unsafe { std::slice::from_raw_parts(out.ptr, out.len) }
    };
    datalevin::fast_thaw(bytes).expect("thaw output")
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
    let report = thaw_out(&out);
    assert!(matches!(report, Value::Map(_)), "{report:?}");
    free_bytes(out.ptr, out.len);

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

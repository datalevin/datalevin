//! C ABI for Datalevin, built on the `datalevin` facade API (never on
//! lower crates directly), following the conventions in
//! `doc/rust-api.md`:
//!
//! - functions are prefixed `datalevin_`; `datalevin_abi_version`
//!   returns `(major << 16) | minor`;
//! - handles are opaque owned pointers released exactly once with
//!   the matching free call; `NULL` is rejected, never dereferenced;
//! - fallible calls return a [`DatalevinStatus`]; after a non-OK
//!   return, [`datalevin_last_error`] yields this thread's error
//!   `{ code, kind, message }` (kind is the `:error` keyword name,
//!   message the JVM message text), valid until the next call on
//!   the same thread;
//! - text is UTF-8 `*const c_char`; byte arrays are `(ptr, len)`
//!   pairs; borrowed inputs are copied during the call;
//! - allocating calls write `{ptr, len}` out-parameters owned by the
//!   caller, released with [`datalevin_free_bytes`] exactly once;
//! - values cross the boundary as headerless Nippy bytes
//!   (`datalevin::fast_freeze`/`fast_thaw` public-model exchange);
//! - no Rust panic crosses the boundary.
//!
//! The header shipped with this crate (`datalevin.h`) declares the
//! same surface for C/C++/other-language callers.
//!
//! # Safety
//!
//! Pointer-consuming exports are `unsafe extern "C" fn` (same C
//! calling convention; Rust callers via the shipped rlib must use
//! `unsafe` blocks). The caller must guarantee, for every such call:
//!
//! - string pointers are null or point to a valid NUL-terminated
//!   UTF-8 string that lives for the whole call;
//! - byte inputs (`ptr` with `len > 0`) point to readable,
//!   initialized bytes of at least `len`;
//! - out-parameter pointers are non-null, aligned, and writable;
//! - handles are live pointers previously returned by this ABI,
//!   used only while owned, freed exactly once with the matching
//!   free call, and never used after being freed;
//! - `datalevin_free_bytes` receives a `(ptr, len)` pair produced
//!   by a single allocating call of this ABI.
//!
//! Null checks inside the exports reject nulls but cannot establish
//! validity, alignment, ownership, or lifetime — those remain the
//! caller's obligation, as in any C ABI.

use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use datalevin::{Connection, Database, Error as FacadeError, ErrorKind, Value};

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DatalevinStatus {
    Ok = 0,
    Error = 1,
    Unsupported = 2,
    InvalidArgument = 3,
}

#[repr(C)]
pub struct DatalevinError {
    pub code: u32,
    pub kind: *const c_char,
    pub message: *const c_char,
}

#[repr(C)]
pub struct DatalevinBytes {
    pub ptr: *mut u8,
    pub len: usize,
}

#[repr(C)]
pub struct datalevin_connection {
    _private: [u8; 0],
}

#[repr(C)]
pub struct datalevin_database {
    _private: [u8; 0],
}

/// Owned storage behind the `view` pointers handed out by
/// `datalevin_last_error`; the CStrings are read only through those
/// raw pointers, never as fields.
#[allow(dead_code)]
struct LastErrorInner {
    kind: CString,
    message: CString,
    view: DatalevinError,
    client_op_id: Option<[u8; 16]>,
}

thread_local! {
    static LAST_ERROR: RefCell<Option<Box<LastErrorInner>>> =
        const { RefCell::new(None) };
}

thread_local! {
    static EMPTY_ERROR: DatalevinError = const {
        DatalevinError {
            code: 0,
            kind: c"".as_ptr(),
            message: c"".as_ptr(),
        }
    };
}

fn cstring_lossy(text: &str) -> CString {
    CString::new(text.replace('\0', "?")).unwrap_or_else(|_| CString::new("").unwrap())
}

fn set_last_error(
    status: DatalevinStatus,
    kind: &str,
    message: &str,
    client_op_id: Option<[u8; 16]>,
) {
    let kind_c = cstring_lossy(kind);
    let message_c = cstring_lossy(message);
    let view = DatalevinError {
        code: status as u32,
        kind: kind_c.as_ptr(),
        message: message_c.as_ptr(),
    };
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(LastErrorInner {
            kind: kind_c,
            message: message_c,
            view,
            client_op_id,
        }));
    });
}

fn clear_last_error() {
    LAST_ERROR.with(|slot| *slot.borrow_mut() = None);
}

fn kind_string(error: &FacadeError) -> String {
    if let Some(keyword) = error.kind.keyword() {
        return keyword.as_ref().to_string();
    }
    match &error.kind {
        ErrorKind::UnsupportedFeature { .. } => "unsupported-feature".into(),
        ErrorKind::UnsupportedValue { .. } => "unsupported-value".into(),
        ErrorKind::Transport(_) => "transport".into(),
        ErrorKind::Protocol(_) => "protocol".into(),
        ErrorKind::Unknown(keyword) => keyword.as_ref().to_string(),
        _ => "error".into(),
    }
}

fn fail(error: FacadeError) -> DatalevinStatus {
    let status = match error.kind {
        ErrorKind::UnsupportedFeature { .. } => DatalevinStatus::Unsupported,
        ErrorKind::UnsupportedValue { .. } => DatalevinStatus::Unsupported,
        _ => DatalevinStatus::Error,
    };
    let client_op_id = error.client_op_id();
    // Preserve the offending class in the message: callers must be
    // able to tell WHICH JVM type was refused (normalize-or-refuse).
    let message = match &error.kind {
        ErrorKind::UnsupportedValue { class } if !error.message.contains(class.as_str()) => {
            format!("{}: {class}", error.message)
        }
        _ => error.message.clone(),
    };
    set_last_error(status, &kind_string(&error), &message, client_op_id);
    status
}

fn invalid(message: &str) -> DatalevinStatus {
    set_last_error(
        DatalevinStatus::InvalidArgument,
        "invalid-argument",
        message,
        None,
    );
    DatalevinStatus::InvalidArgument
}

/// Run `f` behind the panic boundary, clearing the thread-local
/// error slot first.
fn guard<F: FnOnce() -> DatalevinStatus>(f: F) -> DatalevinStatus {
    clear_last_error();
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(status) => status,
        Err(_) => {
            set_last_error(
                DatalevinStatus::Error,
                "internal",
                "internal panic across FFI boundary",
                None,
            );
            DatalevinStatus::Error
        }
    }
}

fn cstr_required(ptr: *const c_char, what: &str) -> Result<String, DatalevinStatus> {
    if ptr.is_null() {
        return Err(invalid(&format!("{what} must not be null")));
    }
    match unsafe { CStr::from_ptr(ptr) }.to_str() {
        Ok(s) => Ok(s.to_string()),
        Err(_) => Err(invalid(&format!("{what} is not valid UTF-8"))),
    }
}

fn cstr_optional(ptr: *const c_char, what: &str) -> Result<Option<String>, DatalevinStatus> {
    if ptr.is_null() {
        Ok(None)
    } else {
        Ok(Some(cstr_required(ptr, what)?))
    }
}

fn bytes_in<'a>(ptr: *const u8, len: usize) -> Result<&'a [u8], DatalevinStatus> {
    if ptr.is_null() {
        if len == 0 {
            Ok(&[])
        } else {
            Err(invalid("byte input pointer is null with nonzero length"))
        }
    } else {
        Ok(unsafe { std::slice::from_raw_parts(ptr, len) })
    }
}

fn write_bytes(out: *mut DatalevinBytes, value: &Value) -> DatalevinStatus {
    if out.is_null() {
        return invalid("output bytes pointer must not be null");
    }
    match datalevin::fast_freeze(value) {
        Ok(bytes) => {
            // Transfer ownership as an exact-size boxed slice: the
            // allocation size is `len`, which is all the C caller
            // (ptr, len) carries to datalevin_free_bytes. A raw Vec
            // would lose its spare capacity (len < capacity for small
            // payloads) and reconstructing it with capacity = len
            // would deallocate with the wrong layout (UB).
            let boxed = bytes.into_boxed_slice();
            let len = boxed.len();
            let ptr = Box::into_raw(boxed).cast::<u8>();
            unsafe {
                (*out).ptr = ptr;
                (*out).len = len;
            }
            DatalevinStatus::Ok
        }
        Err(e) => fail(FacadeError::from(e)),
    }
}

fn thaw_input(ptr: *const u8, len: usize) -> Result<Value, DatalevinStatus> {
    let bytes = bytes_in(ptr, len)?;
    datalevin::fast_thaw(bytes).map_err(|e| fail(FacadeError::from(e)))
}

/// `(major << 16) | minor` of this ABI. Callers refuse a major they
/// do not support.
#[unsafe(no_mangle)]
pub extern "C" fn datalevin_abi_version() -> u32 {
    (1 << 16) | 2
}

/// This thread's last error, valid until the next FFI call on the
/// same thread. Never null.
#[unsafe(no_mangle)]
pub extern "C" fn datalevin_last_error() -> *const DatalevinError {
    LAST_ERROR.with(|slot| match &*slot.borrow() {
        Some(inner) => &inner.view as *const DatalevinError,
        None => EMPTY_ERROR.with(|e| e as *const DatalevinError),
    })
}

/// Copy the client-operation UUID preserved in this thread's last
/// error (see [`datalevin_db_transact_with_op`]) into `out` (16
/// bytes). Returns `Ok` only when the last error carries one — the
/// `ha/write-indeterminate` case. This accessor does not clear the
/// slot on success.
///
/// # Safety
/// `out` must be non-null and writable for 16 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn datalevin_last_error_client_op_id(out: *mut u8) -> DatalevinStatus {
    // Snapshot BEFORE anything can clear the slot; this accessor
    // intentionally bypasses guard()'s clear-on-entry.
    let preserved =
        LAST_ERROR.with(|slot| slot.borrow().as_ref().and_then(|inner| inner.client_op_id));
    match catch_unwind(AssertUnwindSafe(|| match preserved {
        _ if out.is_null() => invalid("output buffer must not be null"),
        Some(id) => {
            unsafe { std::ptr::copy_nonoverlapping(id.as_ptr(), out, 16) };
            DatalevinStatus::Ok
        }
        None => {
            set_last_error(
                DatalevinStatus::Error,
                "client-op-id-absent",
                "last error carries no client operation id",
                None,
            );
            DatalevinStatus::Error
        }
    })) {
        Ok(status) => status,
        Err(_) => {
            set_last_error(
                DatalevinStatus::Error,
                "internal",
                "internal panic across FFI boundary",
                None,
            );
            DatalevinStatus::Error
        }
    }
}

/// Release bytes produced by an allocating call. `ptr` must come
/// from such a call with its exact `len`; null/zero is a no-op.
#[unsafe(no_mangle)]
///
/// # Safety
/// `ptr`/`len` must come from one allocating call of this ABI and be freed exactly once (null/0 is a no-op).
pub unsafe extern "C" fn datalevin_free_bytes(ptr: *mut u8, len: usize) {
    let _ = guard(|| {
        if !ptr.is_null() && len > 0 {
            // Mirror of write_bytes: reconstruct the exact-size
            // boxed slice (allocation size = len, align 1).
            drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) });
        }
        DatalevinStatus::Ok
    });
}

/// Connect to a Datalevin server. `username`/`password` may be null
/// (the server then rejects authentication, like the JVM client).
/// On success `*out` owns the connection handle; release it with
/// [`datalevin_connection_free`].
#[unsafe(no_mangle)]
///
/// # Safety
/// `addr`/`username`/`password` must be null or valid NUL-terminated UTF-8 living for the call; `out` must be non-null and writable.
pub unsafe extern "C" fn datalevin_connect_remote(
    addr: *const c_char,
    username: *const c_char,
    password: *const c_char,
    timeout_ms: u64,
    out: *mut *mut datalevin_connection,
) -> DatalevinStatus {
    guard(|| {
        if out.is_null() {
            return invalid("output connection pointer must not be null");
        }
        let addr = match cstr_required(addr, "addr") {
            Ok(v) => v,
            Err(s) => return s,
        };
        let username = match cstr_optional(username, "username") {
            Ok(v) => v,
            Err(s) => return s,
        };
        let password = match cstr_optional(password, "password") {
            Ok(v) => v,
            Err(s) => return s,
        };
        let conn = Connection::connect_remote_with(
            &addr,
            username.as_deref(),
            password.as_deref(),
            Duration::from_millis(timeout_ms),
        );
        write_connection(out, conn)
    })
}

fn write_connection(
    out: *mut *mut datalevin_connection,
    result: datalevin::Result<Connection>,
) -> DatalevinStatus {
    match result {
        Ok(conn) => {
            unsafe { *out = Box::into_raw(Box::new(conn)).cast() };
            DatalevinStatus::Ok
        }
        Err(e) => fail(e),
    }
}

/// Create an embedded connection rooted at a local directory.
/// Open "." or a named child with [`datalevin_database_open`].
///
/// # Safety
/// `dir` must be a valid UTF-8 C string and `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn datalevin_open_embedded(
    dir: *const c_char,
    out: *mut *mut datalevin_connection,
) -> DatalevinStatus {
    guard(|| {
        if out.is_null() {
            return invalid("output connection pointer must not be null");
        }
        let dir = match cstr_required(dir, "dir") {
            Ok(dir) => dir,
            Err(status) => return status,
        };
        write_connection(out, Connection::open_embedded(&dir))
    })
}

/// Close the connection and release the handle. Null is a no-op.
#[unsafe(no_mangle)]
///
/// # Safety
/// The connection must be null or live. Free each handle exactly once.
pub unsafe extern "C" fn datalevin_connection_free(conn: *mut datalevin_connection) {
    let _ = guard(|| {
        if !conn.is_null() {
            let boxed = unsafe { Box::from_raw(conn.cast::<Connection>()) };
            boxed.close();
            drop(boxed);
        }
        DatalevinStatus::Ok
    });
}

/// Open (creating if absent) a datalog database on this connection.
/// `schema_nippy`/`schema_len` optionally carry the schema as
/// headerless Nippy bytes of the public value model (both null/0
/// for no schema). On success `*out` owns the database handle.
#[unsafe(no_mangle)]
///
/// # Safety
/// `conn` must be a live handle; `name` valid NUL-terminated UTF-8; schema bytes readable for `schema_len` (or both null/0); `out` non-null and writable.
pub unsafe extern "C" fn datalevin_database_open(
    conn: *mut datalevin_connection,
    name: *const c_char,
    schema_nippy: *const u8,
    schema_len: usize,
    out: *mut *mut datalevin_database,
) -> DatalevinStatus {
    guard(|| {
        if conn.is_null() {
            return invalid("connection must not be null");
        }
        if out.is_null() {
            return invalid("output database pointer must not be null");
        }
        let name = match cstr_required(name, "name") {
            Ok(v) => v,
            Err(s) => return s,
        };
        let schema = if schema_nippy.is_null() && schema_len == 0 {
            Ok(None)
        } else {
            thaw_input(schema_nippy, schema_len).map(Some)
        };
        let schema = match schema {
            Ok(v) => v,
            Err(s) => return s,
        };
        let conn_ref = unsafe { &*conn.cast::<Connection>() };
        match conn_ref.database_with_schema(&name, schema.as_ref(), None) {
            Ok(db) => {
                let boxed = Box::new(db);
                unsafe {
                    *out = Box::into_raw(boxed).cast::<datalevin_database>();
                }
                DatalevinStatus::Ok
            }
            Err(e) => fail(e),
        }
    })
}

/// Release a database handle. Null is a no-op. The connection it
/// came from stays alive and owns the session.
#[unsafe(no_mangle)]
///
/// # Safety
/// `db` must be null or a live handle from `datalevin_database_open`, freed exactly once and never used afterwards.
pub unsafe extern "C" fn datalevin_database_free(db: *mut datalevin_database) {
    let _ = guard(|| {
        if !db.is_null() {
            drop(unsafe { Box::from_raw(db.cast::<Database>()) });
        }
        DatalevinStatus::Ok
    });
}

/// Transact tx-data (headerless Nippy bytes of the public model);
/// the report is written to `out` as owned bytes.
#[unsafe(no_mangle)]
///
/// # Safety
/// `db` must be a live handle; tx bytes readable for `tx_len`; `out` non-null and writable.
pub unsafe extern "C" fn datalevin_db_transact(
    db: *mut datalevin_database,
    tx_nippy: *const u8,
    tx_len: usize,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    guard(|| {
        if db.is_null() {
            return invalid("database must not be null");
        }
        if out.is_null() {
            return invalid("output bytes pointer must not be null");
        }
        let tx_data = match thaw_input(tx_nippy, tx_len) {
            Ok(v) => v,
            Err(s) => return s,
        };
        let db_ref = unsafe { &*db.cast::<Database>() };
        match db_ref.transact(&tx_data) {
            Ok(report) => write_bytes(out, &report),
            Err(e) => fail(e),
        }
    })
}

/// Transact tx-data with a caller-provided client-operation UUID
/// (16 bytes at `client_op_id`). Retry with the SAME id and tx data
/// after an indeterminate failure (recover it via
/// [`datalevin_last_error_client_op_id`]): the server returns the
/// recorded outcome exactly once instead of duplicating the write.
/// Reusing an id with different tx data is rejected server-side
/// (hash mismatch).
///
/// # Safety
/// `db` must be a live handle; tx bytes readable for `tx_len`;
/// `client_op_id` must point to 16 readable bytes; `out` non-null
/// and writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn datalevin_db_transact_with_op(
    db: *mut datalevin_database,
    tx_nippy: *const u8,
    tx_len: usize,
    client_op_id: *const u8,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    guard(|| {
        if db.is_null() {
            return invalid("database must not be null");
        }
        if out.is_null() {
            return invalid("output bytes pointer must not be null");
        }
        if client_op_id.is_null() {
            return invalid("client_op_id must not be null");
        }
        let op_id: [u8; 16] = unsafe { std::ptr::read(client_op_id.cast::<[u8; 16]>()) };
        let tx_data = match thaw_input(tx_nippy, tx_len) {
            Ok(v) => v,
            Err(s) => return s,
        };
        let db_ref = unsafe { &*db.cast::<Database>() };
        match db_ref.transact_with_op(&tx_data, op_id) {
            Ok(report) => write_bytes(out, &report),
            Err(e) => fail(e),
        }
    })
}

/// Run a Datalog query (text) whose only source is this
/// database. Write the result to `out` as owned bytes.
///
/// # Safety
/// `db` must be live, `query` NUL-terminated UTF-8 and `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn datalevin_db_query(
    db: *mut datalevin_database,
    query: *const c_char,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    // SAFETY: same caller contract, with no additional inputs.
    unsafe {
        datalevin_db_query_with_inputs(db, query, std::ptr::null(), 0, out)
    }
}

/// Run a query with a headerless Nippy vector of inputs after the database.
///
/// # Safety
/// `db` must be live, `query` NUL-terminated UTF-8, `inputs` readable
/// for `inputs_len` bytes and `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn datalevin_db_query_with_inputs(
    db: *mut datalevin_database,
    query: *const c_char,
    inputs: *const u8,
    inputs_len: usize,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    guard(|| {
        if db.is_null() {
            return invalid("database must not be null");
        }
        if out.is_null() {
            return invalid("output bytes pointer must not be null");
        }
        let query = match cstr_required(query, "query") {
            Ok(v) => v,
            Err(s) => return s,
        };
        let inputs = if inputs.is_null() && inputs_len == 0 {
            Vec::new()
        } else {
            match thaw_input(inputs, inputs_len) {
                Ok(Value::Vector(values)) => values,
                Ok(_) => return invalid("query inputs must be a vector"),
                Err(status) => return status,
            }
        };
        let db_ref = unsafe { &*db.cast::<Database>() };
        match db_ref.query_with_inputs(&query, &inputs) {
            Ok(result) => write_bytes(out, &result),
            Err(e) => fail(e),
        }
    })
}

/// Pull an entity using a headerless Nippy pattern.
///
/// # Safety
/// `db` must be live, `pattern` readable for `len` bytes and `out` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn datalevin_db_pull(
    db: *mut datalevin_database,
    pattern: *const u8,
    len: usize,
    entity: i64,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    guard(|| {
        if db.is_null() || out.is_null() {
            return invalid("database and output pointers must not be null");
        }
        let pattern = match thaw_input(pattern, len) {
            Ok(v) => v,
            Err(status) => return status,
        };
        let db = unsafe { &*db.cast::<Database>() };
        match db.pull(&pattern, entity) {
            Ok(result) => write_bytes(out, &result),
            Err(e) => fail(e),
        }
    })
}

/// Pull one entity by id (`[*]` pattern); a missing entity yields
/// the Nippy encoding of `Value::Nil`. Result written to `out`.
#[unsafe(no_mangle)]
///
/// # Safety
/// `db` must be a live handle; `out` non-null and writable.
pub unsafe extern "C" fn datalevin_db_entity(
    db: *mut datalevin_database,
    entity: i64,
    out: *mut DatalevinBytes,
) -> DatalevinStatus {
    guard(|| {
        if db.is_null() {
            return invalid("database must not be null");
        }
        if out.is_null() {
            return invalid("output bytes pointer must not be null");
        }
        let db_ref = unsafe { &*db.cast::<Database>() };
        match db_ref.entity(entity) {
            Ok(result) => write_bytes(out, &result),
            Err(e) => fail(e),
        }
    })
}

#[cfg(test)]
mod error_message_tests {
    use super::*;
    use datalevin::{ErrorKind as FacadeKind, ValueError};

    #[test]
    fn unsupported_value_preserves_class_in_message() {
        // Direct construction with a generic message: fail() must
        // append the class so C callers can identify the JVM type.
        let err = FacadeError::new(
            FacadeKind::UnsupportedValue {
                class: "com.example.Widget".into(),
            },
            "value outside the public data model",
        );
        assert_eq!(fail(err), DatalevinStatus::Unsupported);
        let view = datalevin_last_error();
        assert!(!view.is_null());
        let kind = unsafe { CStr::from_ptr((*view).kind) }.to_string_lossy();
        let message = unsafe { CStr::from_ptr((*view).message) }.to_string_lossy();
        assert_eq!(kind, "unsupported-value");
        assert!(
            message.contains("com.example.Widget"),
            "class lost from message: {message}"
        );

        // Facade conversion also carries the class in its message.
        let converted = FacadeError::from(ValueError::Refused {
            class: "com.example.Widget".into(),
        });
        assert!(
            converted.message.contains("com.example.Widget"),
            "{}",
            converted.message
        );
        assert_eq!(fail(converted), DatalevinStatus::Unsupported);
        let view = datalevin_last_error();
        let message = unsafe { CStr::from_ptr((*view).message) }.to_string_lossy();
        assert!(message.contains("com.example.Widget"), "{message}");
        // No duplication when the message already names the class.
        assert_eq!(message.matches("com.example.Widget").count(), 1);
    }
}

//! One trusted trampoline per isolate. Only the registry owning a
//! callback keeps it alive. Drop the table lock before calling the host.
use super::{N, Ptr, Runtime, Value, check, nippy, protocol, to_nippy};
use crate::Result;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, Weak};

pub type HostFn =
    dyn Fn(Value) -> std::result::Result<Value, String> + Send + Sync;

static HOSTS: LazyLock<Mutex<HashMap<i64, Weak<HostFn>>>> =
    LazyLock::new(Default::default);

type Invoke = unsafe extern "C" fn(i64, *const u8, i32, *mut *mut u8) -> i32;
type Free = unsafe extern "C" fn(*mut u8, i32);
pub(super) type Install = unsafe extern "C" fn(Ptr, Invoke, Free) -> i32;

pub(super) fn install(thread: Ptr, install: Install) -> Result<()> {
    // SAFETY: both callbacks outlive the process-wide isolate.
    check(
        unsafe { install(thread, invoke, free) },
        "install host callbacks",
    )
}

fn call(id: i64, bytes: &[u8]) -> std::result::Result<Value, String> {
    let host = HOSTS
        .lock()
        .unwrap()
        .get(&id)
        .and_then(Weak::upgrade)
        .ok_or("UDF registry is closed")?;
    let args = nippy::fast_thaw(bytes).map_err(|e| e.to_string())?;
    host(Value::try_from(args).map_err(|e| e.to_string())?)
}

unsafe extern "C" fn invoke(
    id: i64,
    input: *const u8,
    len: i32,
    output: *mut *mut u8,
) -> i32 {
    std::panic::catch_unwind(|| {
        if len <= 0 || input.is_null() || output.is_null() {
            return -1;
        }
        // SAFETY: EmbeddedEntry pins the request through this call.
        let bytes =
            unsafe { std::slice::from_raw_parts(input, len as usize) };
        let result = call(id, bytes)
            .and_then(|v| to_nippy(&v).map_err(|e| e.to_string()));
        let fields = match result {
            Ok(v) => vec![N::Bool(true), v],
            Err(msg) => vec![N::Bool(false), N::Text(msg)],
        };
        let Ok(buf) = nippy::fast_freeze(&N::Vector(fields)) else {
            return -1;
        };
        let Ok(size) = i32::try_from(buf.len()) else {
            return -1;
        };
        // SAFETY: EmbeddedEntry owns the response until free is called.
        unsafe { output.write(Box::into_raw(buf.into_boxed_slice()).cast()) };
        size
    })
    .unwrap_or(-1)
}

unsafe extern "C" fn free(ptr: *mut u8, len: i32) {
    let raw = std::ptr::slice_from_raw_parts_mut(ptr, len as usize);
    // SAFETY: Java returns the exact pointer and size from invoke once.
    drop(unsafe { Box::from_raw(raw) });
}

pub struct EmbeddedService {
    runtime: &'static Runtime,
    id: i64,
    callback: Option<Arc<HostFn>>,
}

impl EmbeddedService {
    pub fn open(
        library: Option<&str>,
        kind: &str,
        options: &Value,
        callback: Option<Arc<HostFn>>,
    ) -> Result<Self> {
        let runtime = Runtime::get(library)?;
        let args = [N::Keyword(kind.into()), to_nippy(options)?];
        let N::Long(id) = runtime.request("service-open", args)? else {
            return Err(protocol("Missing embedded service handle"));
        };
        if let Some(f) = &callback {
            HOSTS.lock().unwrap().insert(id, Arc::downgrade(f));
        }
        Ok(Self {
            runtime,
            id,
            callback,
        })
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn call(&self, op: &str, args: &[Value]) -> Result<Value> {
        let args = args.iter().map(to_nippy).collect::<Result<Vec<_>>>()?;
        let req =
            [N::Long(self.id()), N::Keyword(op.into()), N::Vector(args)];
        Ok(Value::try_from(self.runtime.request("service", req)?)?)
    }
}

impl Drop for EmbeddedService {
    fn drop(&mut self) {
        if self.callback.is_some() {
            HOSTS.lock().unwrap().remove(&self.id());
        }
        if let Err(error) = self.call("close", &[]) {
            eprintln!("Failed to close embedded service: {error}");
        }
    }
}

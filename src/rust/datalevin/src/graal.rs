//! Optional embedded Datalog engine. The image owns connections and
//! returns headerless Nippy. Only this module knows the private ABI.

use super::{Error, ErrorKind, Result, Value, to_nippy};
use datalevin_codec::nippy::{self, Value as N};
use libloading::Library;
use std::cell::OnceCell;
use std::collections::HashMap;
use std::ffi::c_void;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::ptr::null_mut;
use std::sync::{Arc, Mutex, OnceLock};

#[path = "graal_host.rs"]
pub(super) mod host;

// Engine release, independent of the facade crate's version.
const VERSION: &str = env!("DATALEVIN_ENGINE_VERSION");

type Ptr = *mut c_void;
type Create = unsafe extern "C" fn(Ptr, *mut Ptr, *mut Ptr) -> i32;
type Attach = unsafe extern "C" fn(Ptr, *mut Ptr) -> i32;
type Current = unsafe extern "C" fn(Ptr) -> Ptr;
type Detach = unsafe extern "C" fn(Ptr) -> i32;
type Call = unsafe extern "C" fn(Ptr, *const u8, i32, *mut *mut u8) -> i32;
type Release = unsafe extern "C" fn(Ptr, *mut u8);

struct Runtime {
    isolate: Ptr,
    current: Current,
    attach: Attach,
    detach: Detach,
    call: Call,
    release: Release,
    install: host::Install,
}

// SAFETY: the process-lifetime isolate is shared by design. Only the
// isolate pointer crosses threads. Each call obtains its own thread.
unsafe impl Send for Runtime {}
unsafe impl Sync for Runtime {}

fn protocol(message: impl ToString) -> Error {
    let message = message.to_string();
    Error::new(ErrorKind::Protocol(message.clone()), message)
}

fn check(status: i32, op: &str) -> Result<()> {
    if status == 0 {
        Ok(())
    } else {
        Err(protocol(format!("{op} failed with status {status}")))
    }
}

fn check_version(version: N) -> Result<()> {
    match version {
        N::Text(v) if v == VERSION => Ok(()),
        N::Text(v) => {
            Err(protocol(format!("Expected Datalevin {VERSION}, got {v}")))
        }
        _ => Err(protocol("Missing Datalevin engine version")),
    }
}

impl Runtime {
    fn get(bundled: Option<&str>) -> Result<&'static Self> {
        Self::get_or_load(|| {
            std::env::var_os("DATALEVIN_GRAAL_LIBRARY")
                .map(PathBuf::from)
                .or_else(|| bundled.map(PathBuf::from))
        })
    }

    fn get_or_load(
        path: impl FnOnce() -> Option<PathBuf>,
    ) -> Result<&'static Self> {
        static RUNTIME: OnceLock<Result<Runtime>> = OnceLock::new();
        static INIT: Mutex<()> = Mutex::new(());
        if let Some(result) = RUNTIME.get() {
            return result.as_ref().map_err(Clone::clone);
        }
        let _guard = INIT.lock().unwrap();
        if let Some(result) = RUNTIME.get() {
            return result.as_ref().map_err(Clone::clone);
        }
        // Pre-isolate failures are retryable. After creation even a failed
        // handshake must prevent a second isolate in this process.
        let (runtime, thread) = Self::load(path())?;
        RUNTIME
            .get_or_init(|| {
                let initial = Attachment {
                    runtime: &runtime,
                    thread,
                    owned: true,
                };
                host::install(thread, runtime.install)?;
                let version =
                    initial.invoke(vec![N::Keyword("version".into())])?;
                drop(initial);
                check_version(version)?;
                Ok(runtime)
            })
            .as_ref()
            .map_err(Clone::clone)
    }

    fn load(path: Option<PathBuf>) -> Result<(Self, Ptr)> {
        let path = path.filter(|p| p.is_absolute()).ok_or_else(|| {
            protocol(
                "Set DATALEVIN_GRAAL_LIBRARY to an absolute library path",
            )
        })?;

        // SAFETY: this is an explicitly configured, trusted engine library.
        // Signatures match graal_isolate.h and EmbeddedEntry.java. Resolve
        // every symbol before creating the process's only isolate.
        unsafe {
            let lib = Library::new(path).map_err(protocol)?;
            let create = *lib
                .get::<Create>(b"graal_create_isolate")
                .map_err(protocol)?;
            let mut runtime = Self {
                isolate: null_mut(),
                current: *lib
                    .get(b"graal_get_current_thread")
                    .map_err(protocol)?,
                attach: *lib.get(b"graal_attach_thread").map_err(protocol)?,
                detach: *lib.get(b"graal_detach_thread").map_err(protocol)?,
                call: *lib.get(b"dtlv_graal_call_v1").map_err(protocol)?,
                install: *lib.get(b"dtlv_graal_host_v1").map_err(protocol)?,
                release: *lib
                    .get(b"dtlv_graal_release_v1")
                    .map_err(protocol)?,
            };
            let mut thread = null_mut();
            check(
                create(null_mut(), &mut runtime.isolate, &mut thread),
                "graal_create_isolate",
            )?;
            // Unloading after isolate creation is unsafe, even on a
            // version mismatch. JavaCPP initialization is process-wide.
            std::mem::forget(lib);
            Ok((runtime, thread))
        }
    }

    fn request(
        &'static self,
        op: &str,
        args: impl IntoIterator<Item = N>,
    ) -> Result<N> {
        let mut request = vec![N::Keyword(op.into())];
        request.extend(args);
        // SAFETY: current/attach both operate on the calling thread. A
        // nested call borrows the attachment owned by its outer caller.
        let mut thread = unsafe { (self.current)(self.isolate) };
        let mut owned = thread.is_null();
        if owned {
            check(
                unsafe { (self.attach)(self.isolate, &mut thread) },
                "graal_attach_thread",
            )?;
            // Keep our attachment until thread exit. A store dropped during
            // TLS teardown may need a final, call-scoped attachment instead.
            thread_local! {
                static LOCAL: OnceCell<Attachment<'static>> =
                    const { OnceCell::new() };
            }
            owned = LOCAL
                .try_with(|slot| {
                    slot.get_or_init(|| Attachment {
                        runtime: self,
                        thread,
                        owned: true,
                    });
                })
                .is_err();
        }
        Attachment {
            runtime: self,
            thread,
            owned,
        }
        .invoke(request)
    }
}

struct Attachment<'a> {
    runtime: &'a Runtime,
    thread: Ptr,
    owned: bool,
}

impl Drop for Attachment<'_> {
    fn drop(&mut self) {
        if self.owned {
            // SAFETY: we attached this thread and no call is still active.
            unsafe { (self.runtime.detach)(self.thread) };
        }
    }
}

struct Response<'a> {
    owner: &'a Attachment<'a>,
    ptr: *mut u8,
}

impl Drop for Response<'_> {
    fn drop(&mut self) {
        // SAFETY: exactly one release before the thread detaches.
        unsafe { (self.owner.runtime.release)(self.owner.thread, self.ptr) };
    }
}

impl Attachment<'_> {
    fn invoke(&self, request: Vec<N>) -> Result<N> {
        let bytes =
            nippy::fast_freeze(&N::Vector(request)).map_err(protocol)?;
        let size = i32::try_from(bytes.len())
            .map_err(|_| protocol("Embedded request too large"))?;
        let mut ptr = null_mut();
        // SAFETY: the entry point copies the input and writes one owned
        // response pointer only on success. Both arguments live through it.
        let len = unsafe {
            (self.runtime.call)(self.thread, bytes.as_ptr(), size, &mut ptr)
        };
        if len <= 0 || ptr.is_null() {
            return Err(protocol(format!(
                "Embedded bridge failed with status {len}"
            )));
        }
        let response = Response { owner: self, ptr };
        // SAFETY: len is the size of the allocation owned by response.
        let bytes =
            unsafe { std::slice::from_raw_parts(response.ptr, len as usize) };
        decode(nippy::fast_thaw(bytes).map_err(protocol)?)
    }
}

pub(super) fn unsupported(kind: &str) -> bool {
    matches!(
        kind,
        "query-source/unsupported"
            | "embedded/unsupported"
            | "embedded/no-eval"
            | "embedded/unsupported-value"
            | "unsupported-value"
            | "value/refused"
            | "custom-type/remote-unsupported"
            | "udf/not-found"
    )
}

fn decode(response: N) -> Result<N> {
    if let N::Vector(mut fields) = response {
        match fields.as_slice() {
            [N::Keyword(tag), _] if tag.as_ref() == "ok" => {
                return Ok(fields.swap_remove(1));
            }
            [N::Keyword(tag), N::Keyword(kind), N::Text(message)]
                if tag.as_ref() == "error" =>
            {
                let kind = if kind.as_ref() == "embedded/closed" {
                    ErrorKind::Closed
                } else if unsupported(kind.as_ref()) {
                    ErrorKind::UnsupportedFeature {
                        feature: kind.as_ref().to_owned(),
                    }
                } else {
                    ErrorKind::Unknown(kind.clone())
                };
                return Err(Error::new(kind, message));
            }
            _ => {}
        }
    }
    Err(protocol("Invalid embedded response"))
}

fn closed() -> Error {
    Error::new(ErrorKind::Closed, "Embedded connection is closed")
}

pub(super) struct Session {
    runtime: &'static Runtime,
    root: Option<PathBuf>,
    stores: Mutex<Option<HashMap<i64, Arc<Store>>>>,
}

impl Session {
    pub(super) fn new(dir: &str, bundled: Option<&str>) -> Result<Arc<Self>> {
        if dir.is_empty() || dir.starts_with("dtlv://") || dir.contains('\0')
        {
            return Err(protocol("Expected a local database directory"));
        }
        Ok(Arc::new(Self {
            root: Some(std::path::absolute(dir).map_err(protocol)?),
            runtime: Runtime::get(bundled)?,
            stores: Mutex::new(Some(HashMap::new())),
        }))
    }

    pub(super) fn callback() -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            runtime: Runtime::get(None)?,
            root: None,
            stores: Mutex::new(Some(HashMap::new())),
        }))
    }

    pub(super) fn open(
        self: &Arc<Self>,
        op: &str,
        name: &str,
        datoms: Option<&[super::Datom]>,
        schema: Option<&Value>,
        opts: Option<&Value>,
    ) -> Result<Arc<Database>> {
        let root = self.root.as_ref().ok_or_else(|| {
            Error::unsupported_feature("opening stores from a callback view")
        })?;
        let path = if name == "." {
            root.clone()
        } else if Path::new(name).file_name() == Some(name.as_ref())
            && !name.contains('\0')
        {
            root.join(name)
        } else {
            return Err(protocol("Expected a single database name or '.'"));
        };
        if self.is_closed() {
            return Err(closed());
        }
        let arg = |v: Option<&Value>| to_nippy(v.unwrap_or(&Value::Nil));
        let path = path
            .into_os_string()
            .into_string()
            .map_err(|_| protocol("Non-UTF8 database path"))?;
        let mut args = vec![N::Text(path), arg(schema)?, arg(opts)?];
        if let Some(rows) = datoms {
            args.push(encode_datoms(rows)?);
        }
        let result = self.runtime.request(op, args)?;
        let N::Long(id) = result else {
            return Err(protocol("Invalid embedded handle"));
        };
        self.register(id, None)
    }

    pub(super) fn borrow_view(self: &Arc<Self>, token: i64) -> Result<Arc<Database>> {
        self.register(token, None)
    }

    fn register(
        self: &Arc<Self>,
        id: i64,
        parent: Option<Arc<Store>>,
    ) -> Result<Arc<Database>> {
        let store = Arc::new(Store {
            runtime: self.runtime,
            id,
            _parent: parent,
        });
        // Close may have raced the open. In that case drop the new store
        // after releasing the registry lock.
        let mut guard = self.stores.lock().unwrap();
        guard.as_mut().ok_or_else(closed)?.insert(id, store);
        Ok(Arc::new(Database {
            session: self.clone(),
            id,
        }))
    }

    pub(super) fn close(&self) {
        let stores = self.stores.lock().unwrap().take();
        drop(stores);
    }

    pub(super) fn is_closed(&self) -> bool {
        self.stores.lock().unwrap().is_none()
    }
}

// Removing a handle prevents new calls. Each in-flight call owns an Arc
// until it returns, so close never races a read or waits on a callback.
struct Store {
    // An in-flight read of a simulated view pins its backing store.
    _parent: Option<Arc<Store>>,
    runtime: &'static Runtime,
    id: i64,
}

impl Drop for Store {
    fn drop(&mut self) {
        // Borrowed views expire in the engine as the callback returns.
        if self.id < 0 {
            return;
        }
        if let Err(error) = self.runtime.request("close", [N::Long(self.id)])
        {
            let _ = writeln!(
                std::io::stderr(),
                "Failed to close embedded store {}: {error}",
                self.id
            );
        }
    }
}

pub(super) struct Database {
    session: Arc<Session>,
    id: i64,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("EmbeddedDatabase").field(&self.id).finish()
    }
}

impl Database {
    fn pin(&self) -> Result<Arc<Store>> {
        self.session
            .stores
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|s| s.get(&self.id))
            .cloned()
            .ok_or_else(closed)
    }

    pub(super) fn begin(&self, op: &str) -> Result<Arc<Self>> {
        let parent = self.pin()?;
        let reply = parent.runtime.request(op, [N::Long(self.id)])?;
        let N::Long(id) = reply else {
            return Err(protocol("Missing transaction handle"));
        };
        self.session.register(id, Some(parent))
    }

    pub(super) fn query_sources(
        &self,
        query: N,
        inputs: &[Value],
        sources: &[(usize, super::Database)],
        options: Option<&Value>,
    ) -> Result<N> {
        let mut pins = Vec::with_capacity(sources.len());
        let mut refs = Vec::with_capacity(sources.len());
        for (index, source) in sources {
            let db = source.local.as_ref().ok_or_else(|| {
                Error::unsupported_feature("remote source in local query")
            })?;
            pins.push(db.pin()?);
            refs.push((N::Long(*index as i64), N::Long(db.id)));
        }
        let inputs = inputs.iter().map(to_nippy).collect::<Result<_>>()?;
        let bound = N::Vector(vec![N::Vector(inputs), N::Map(refs)]);
        let opts = to_nippy(options.unwrap_or(&Value::Nil))?;
        self.call("sources", [query, bound, opts])
    }

    pub(super) fn simulate(
        &self,
        data: &Value,
    ) -> Result<(Arc<Database>, Value)> {
        let parent = self.pin()?;
        let response = parent
            .runtime
            .request("simulate", [N::Long(self.id), to_nippy(data)?])?;
        let N::Vector(mut parts) = response else {
            return Err(protocol("Expected a simulated report"));
        };
        let (Some(report), Some(N::Long(id))) = (parts.pop(), parts.pop())
        else {
            return Err(protocol("Missing simulated database"));
        };
        let view = self.session.register(id, Some(parent))?;
        Ok((view, Value::try_from(report)?))
    }

    pub(super) fn call(
        &self,
        op: &str,
        args: impl IntoIterator<Item = N>,
    ) -> Result<N> {
        let store = self.pin()?;
        store
            .runtime
            .request(op, std::iter::once(N::Long(self.id)).chain(args))
    }
}

pub(super) fn encode_datoms(rows: &[super::Datom]) -> Result<N> {
    rows.iter()
        .map(|d| to_nippy(&Value::Datom(Box::new(d.clone()))))
        .collect::<Result<Vec<_>>>()
        .map(N::Vector)
}

impl Drop for Database {
    fn drop(&mut self) {
        self.close();
    }
}

impl Database {
    pub(super) fn kv(&self, op: &str, args: &[&Value]) -> Result<Value> {
        self.operation("kv", op, args)
    }

    pub(super) fn operation(
        &self,
        target: &str,
        op: &str,
        args: &[&Value],
    ) -> Result<Value> {
        let args = args.iter().map(|v| to_nippy(v)).collect::<Result<_>>()?;
        let result =
            self.call(target, [N::Keyword(op.into()), N::Vector(args)])?;
        Ok(Value::try_from(result)?)
    }

    pub(super) fn close(&self) {
        let store = self
            .session
            .stores
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|s| s.remove(&self.id));
        drop(store);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preflight_failures_do_not_poison_the_runtime() {
        let missing = Runtime::get_or_load(|| None).err().unwrap();
        assert!(missing.message.contains("DATALEVIN_GRAAL_LIBRARY"));
        let path = std::env::current_exe().unwrap().join("not-an-image");
        let invalid = Runtime::get_or_load(|| Some(path)).err().unwrap();
        assert_ne!(invalid.message, missing.message);
        assert_eq!(Runtime::get_or_load(|| None).err(), Some(missing));
    }

    #[test]
    fn version_must_match_the_engine_release() {
        let constants =
            include_str!("../../../../src/datalevin/constants.clj");
        let (_, definition) = constants.split_once("(def version").unwrap();
        let value = definition.split_once(')').unwrap().0;
        assert!(value.trim_end().ends_with(&format!("\"{VERSION}\"")));
        check_version(N::Text(VERSION.into())).unwrap();
        assert!(check_version(N::Text("other".into())).is_err());
        assert!(check_version(N::Null).is_err());
    }

    #[test]
    fn preserves_engine_errors_and_rejects_bad_envelopes() {
        let decode_error = |kind: &str| {
            decode(N::Vector(vec![
                N::Keyword("error".into()),
                N::Keyword(kind.into()),
                N::Text("Engine message".into()),
            ]))
            .unwrap_err()
        };
        for kind in [
            "query-source/unsupported",
            "embedded/no-eval",
            "embedded/unsupported",
            "value/refused",
            "udf/not-found",
        ] {
            let error = decode_error(kind);
            assert!(matches!(
                error.kind,
                ErrorKind::UnsupportedFeature { .. }
            ));
            assert_eq!(error.kind.keyword(), Some(kind.into()));
            assert_eq!(error.message, "Engine message");
        }
        assert_eq!(
            decode_error("query/where").kind,
            ErrorKind::Unknown("query/where".into())
        );
        assert_eq!(decode_error("embedded/closed").kind, ErrorKind::Closed);
        let truncated = N::Vector(vec![N::Keyword("ok".into())]);
        assert!(matches!(
            decode(truncated).unwrap_err().kind,
            ErrorKind::Protocol(_)
        ));
    }
}

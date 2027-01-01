//! A writer can wait for JavaScript while other requests wait for that
//! writer. Keep libuv free, and never queue an active transaction behind
//! competing writers. Each borrowed view can also make independent reads,
//! including from a nested host function.
use super::{Reply, Value, invalid};
use napi::bindgen_prelude::{Object, ToNapiValue};
use napi::{Env, Result, sys};
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, LazyLock, Mutex, mpsc};
use std::thread;

pub(super) type Task = Box<dyn FnOnce() + Send>;
type Output = datalevin::Result<Reply>;
const WORKERS: usize = 4;

#[derive(Default)]
struct State {
    queue: VecDeque<Task>,
    workers: usize,
    busy: usize,
    callbacks: usize,
}

#[derive(Default)]
struct Pool {
    state: Mutex<State>,
    ready: Condvar,
}

static READS: LazyLock<Pool> = LazyLock::new(Pool::default);
static CONTROL: LazyLock<Pool> = LazyLock::new(Pool::default);
static TRANSACTIONS: LazyLock<Pool> = LazyLock::new(Pool::default);

impl Pool {
    fn submit(&'static self, task: Task) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.queue.push_back(task);
        if let Err(error) = self.schedule(&mut state) {
            state.queue.pop_back();
            return Err(error);
        }
        Ok(())
    }

    fn schedule(&'static self, state: &mut State) -> Result<()> {
        if state.queue.len() > state.workers - state.busy
            && state.workers < WORKERS + state.callbacks
        {
            thread::Builder::new()
                .name("datalevin-node".into())
                .spawn(|| self.run())
                .map_err(invalid)?;
            state.workers += 1;
        }
        self.ready.notify_one();
        Ok(())
    }

    fn run(&self) {
        let mut state = self.state.lock().unwrap();
        loop {
            if state.workers > WORKERS + state.callbacks {
                state.workers -= 1;
                return;
            }
            if let Some(run) = state.queue.pop_front() {
                state.busy += 1;
                drop(state);
                run();
                state = self.state.lock().unwrap();
                state.busy -= 1;
            } else {
                state = self.ready.wait(state).unwrap();
            }
        }
    }
}

// A query UDF can itself await a read on another handle. Allow an extra
// reader for each outstanding callback, including callbacks dispatched
// from an engine-owned thread. Retire excess workers on return.
#[cfg(feature = "graal")]
pub(super) struct HostWait;

#[cfg(feature = "graal")]
impl HostWait {
    pub(super) fn start() -> std::result::Result<Self, String> {
        let mut state = READS.state.lock().unwrap();
        state.callbacks += 1;
        if let Err(error) = READS.schedule(&mut state) {
            state.callbacks -= 1;
            return Err(error.to_string());
        }
        Ok(Self)
    }
}

#[cfg(feature = "graal")]
impl Drop for HostWait {
    fn drop(&mut self) {
        let mut state = READS.state.lock().unwrap();
        state.callbacks -= 1;
        if state.workers > WORKERS + state.callbacks {
            READS.ready.notify_one();
        }
    }
}

// One FIFO per open store, shared with its Datalog KV view. Start the
// worker on the first write and let it exit when the last sender drops.
// A blocked engine lock then consumes no capacity on any other store.
type StoreQueue = LazyLock<std::io::Result<mpsc::Sender<Task>>>;

#[derive(Clone)]
pub(super) enum Lane {
    Control,
    Store(Arc<StoreQueue>),
    Read,
    Transaction,
    #[cfg(feature = "graal")]
    Callback(mpsc::Sender<super::service::Event>),
}

impl Lane {
    pub fn store() -> Self {
        Self::Store(Arc::new(LazyLock::new(|| {
            let (send, receive) = mpsc::channel::<Task>();
            thread::Builder::new()
                .name("datalevin-writer".into())
                .spawn(move || {
                    for run in receive {
                        run();
                    }
                })?;
            Ok(send)
        })))
    }

    fn submit(&self, task: Task) -> Result<()> {
        match self {
            Self::Control => CONTROL.submit(task),
            Self::Store(queue) => LazyLock::force(queue)
                .as_ref()
                .map_err(invalid)?
                .send(task)
                .map_err(|_| invalid("Store worker stopped")),
            Self::Read => READS.submit(task),
            Self::Transaction => TRANSACTIONS.submit(task),
            #[cfg(feature = "graal")]
            Self::Callback(sender) => sender
                .send(super::service::Event::Read(task))
                .map_err(|_| invalid("Callback has ended")),
        }
    }

    pub fn read(&self) -> &Self {
        match self {
            Self::Store(_) => &Self::Read,
            other => other,
        }
    }

    // Require an explicit lane for each new operation. Silently treating a
    // read as a write can deadlock a caller holding the transaction open.
    pub fn operation(&self, op: &str, args: &[Value]) -> Result<&Self> {
        let read = match op {
            "index-range" | "cardinality" | "entid" | "count-datoms"
            | "datoms" | "seek-datoms" | "rseek-datoms" | "search-datoms"
            | "fulltext-datoms" | "pull-many" | "list-dbis" | "entries"
            | "get-value" | "get-rank" | "get-by-rank" | "get-range"
            | "get-first" | "get-first-n" | "key-range" | "key-range-count"
            | "range-count" | "sample-kv" | "get-list" | "in-list?"
            | "list-count" | "list-range" | "list-range-first"
            | "list-range-first-n" | "list-range-count" | "stat"
            | "get-env-flags" | "txlog-watermarks" | "open-tx-log"
            | "list-snapshots" => true,
            "datalog-index-cache-limit" => args.is_empty(),
            "register-type" | "clear" | "update-schema" | "index-attr"
            | "analyze" | "sync" | "copy" | "set-env-flags"
            | "create-snapshot" | "gc-txlog-segments" | "clear-dbi"
            | "drop-dbi" | "open-dbi" | "transact-kv" | "put-list-items"
            | "del-list-items" => false,
            "index" => {
                let Some(Value::Keyword(k)) = args.get(1) else {
                    return Err(invalid("Missing index operation"));
                };
                match k.as_ref() {
                    "indexed" | "count" | "search" | "info" | "state" => true,
                    "open" | "close" | "re-index" | "write" | "commit"
                    | "add" | "remove" | "checkpoint" | "clear" => false,
                    _ => {
                        return Err(invalid(format!(
                            "Unknown index operation {k}"
                        )));
                    }
                }
            }
            _ => return Err(invalid(format!("Unknown operation {op}"))),
        };
        Ok(if read { self.read() } else { self })
    }

    pub fn work(&self, run: impl FnOnce() -> Output + Send + 'static) -> Work {
        Work(self.clone(), Box::new(run))
    }
}

pub fn work(run: impl FnOnce() -> Output + Send + 'static) -> Work {
    Lane::Control.work(run)
}

pub struct Work(Lane, Box<dyn FnOnce() -> Output + Send>);
struct Outcome(Output);

impl ToNapiValue for Work {
    unsafe fn to_napi_value(
        raw: sys::napi_env,
        Work(lane, run): Self,
    ) -> Result<sys::napi_value> {
        let env = Env::from_raw(raw);
        let (deferred, promise) = env.create_deferred()?;
        lane.submit(Box::new(move || {
            match catch_unwind(AssertUnwindSafe(run)) {
                Ok(result) => deferred.resolve(move |_| Ok(Outcome(result))),
                Err(_) => deferred.reject(invalid("Native worker panicked")),
            }
        }))?;
        // SAFETY: the promise was created on this JS thread in this env.
        unsafe { Object::to_napi_value(raw, promise) }
    }
}

impl ToNapiValue for Outcome {
    unsafe fn to_napi_value(
        raw: sys::napi_env,
        Outcome(result): Self,
    ) -> Result<sys::napi_value> {
        let env = Env::from_raw(raw);
        let reply = super::resolve(&env, result)?;
        // SAFETY: resolve creates the array in the receiving JS env.
        unsafe { ToNapiValue::to_napi_value(raw, reply) }
    }
}

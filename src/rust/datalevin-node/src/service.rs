use super::*;
use datalevin::{EmbeddedService, HostFn};
use napi::bindgen_prelude::{Function, ToNapiValue};
use napi::threadsafe_function::ThreadsafeFunctionCallMode;
use napi::{Status, sys};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

type Answer = std::result::Result<Value, String>;

pub(super) enum Event {
    Read(executor::Task),
    Answer(Answer),
}

struct Invocation(Value, mpsc::Sender<Event>, Option<Handle>);

impl ToNapiValue for Invocation {
    unsafe fn to_napi_value(
        env: sys::napi_env,
        input: Self,
    ) -> Result<sys::napi_value> {
        let env = Env::from_raw(env);
        let Invocation(args, send, view) = input;
        let mut pair = env.create_array(2)?;
        pair.set(0, write(&env, args)?)?;
        let finish = env.create_function_from_closure::<(), (), _>(
            "answer",
            move |ctx| {
                let answer = match ctx.get::<bool>(0)? {
                    true => {
                        ctx.get(1).and_then(read).map_err(|e| e.to_string())
                    }
                    false => Err(ctx.get::<String>(1)?),
                };
                let _ = send.send(Event::Answer(answer));
                Ok(())
            },
        )?;
        pair.set(1, finish)?;
        if let Some(view) = view {
            pair.set(2, view)?;
        }
        // SAFETY: all values were created on the receiving JS thread.
        unsafe { Array::to_napi_value(env.raw(), pair) }
    }
}

fn host(callback: Function<'_, (), ()>) -> Result<Arc<HostFn>> {
    let dispatch = callback
        .build_threadsafe_function::<Invocation>()
        .callee_handled::<false>()
        .weak::<true>()
        .build_callback(|ctx| Ok(ctx.value))?;
    Ok(Arc::new(move |args| {
        forms::invoke_host(args, |args| {
            let (send, receive) = mpsc::channel();
            let view = match &args {
                Value::Vector(items) => match items.get(2) {
                    Some(Value::Long(token)) => {
                        let (conn, db) = Database::callback_view(*token)
                            .map_err(|e| e.to_string())?;
                        Some(Handle {
                            conn,
                            db,
                            transaction: None,
                            lane: Lane::Callback(send.clone()),
                        })
                    }
                    _ => None,
                },
                _ => None,
            };
            let _waiting = executor::HostWait::start()?;
            let status = dispatch.call(
                Invocation(args, send, view),
                ThreadsafeFunctionCallMode::NonBlocking,
            );
            if status != Status::Ok {
                return Err(format!("Cannot schedule UDF: {status}"));
            }
            // Re-enter the engine on the thread lending the view. This
            // preserves the transaction context and never needs a spare
            // worker. A nested callback gets its own channel.
            let end = Instant::now() + Duration::from_secs(60);
            loop {
                let remaining = end
                    .checked_duration_since(Instant::now())
                    .ok_or("JavaScript UDF timed out")?;
                match receive
                    .recv_timeout(remaining)
                    .map_err(|e| format!("Missing JavaScript UDF reply: {e}"))?
                {
                    Event::Read(read) => read(),
                    Event::Answer(result) => return result,
                }
            }
        })
    }))
}

#[napi]
pub struct Service(Mutex<Option<Arc<EmbeddedService>>>);

#[napi]
pub fn service(
    kind: String,
    opts: Unknown,
    library: Option<String>,
    callback: Option<Function<'_, (), ()>>,
) -> Result<Work> {
    let opts = forms::options(read(opts)?);
    let callback = callback.map(host).transpose()?;
    Ok(work(move || {
        let service =
            EmbeddedService::open(library.as_deref(), &kind, &opts, callback)?;
        Ok(Reply::Service(Service(Mutex::new(Some(Arc::new(service))))))
    }))
}

impl Service {
    fn pin(&self) -> Result<Arc<EmbeddedService>> {
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| invalid("Closed service"))
    }
}

#[napi]
impl Service {
    #[napi]
    pub fn id(&self) -> Result<i64> {
        Ok(self.pin()?.id())
    }

    #[napi]
    pub fn call(&self, op: String, args: Vec<Unknown>) -> Result<Work> {
        let args = args.into_iter().map(read).collect::<Result<Vec<_>>>()?;
        let service = self.pin()?;
        Ok(work(move || service.call(&op, &args).map(Reply::Data)))
    }

    #[napi]
    pub fn close(&self) -> Work {
        let service = self.0.lock().unwrap().take();
        work(move || {
            drop(service);
            Ok(Reply::Data(Value::Nil))
        })
    }
}

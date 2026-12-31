//! Node-API adapter for the Datalevin facade. No JVM or JS references
//! are retained by an asynchronous database operation.
#[cfg(feature = "graal")]
mod service;
mod value;

use datalevin::{Connection, Database, KvDatabase, Value};
use datalevin_bindings as forms;
use napi::bindgen_prelude::{Array, AsyncTask, Unknown};
use napi::{Env, Result, ScopedTask};
use napi_derive::napi;

use datalevin::{Error, Transaction};
use forms::transaction::{KvScope, TransactionSlot};
use std::sync::Arc;
use value::{invalid, read, write};

macro_rules! scoped {
    ($owner:expr, $field:ident, |$db:ident| $body:expr) => {{
        let ordinary = $owner.$field.clone();
        let transaction = $owner.transaction.clone();
        work(move || match transaction {
            Some(tx) => tx.borrow().run(|$db| $body),
            None => {
                let $db = &ordinary;
                $body
            }
        })
    }};
}

#[derive(Clone)]
struct Writer(Arc<TransactionSlot<Transaction>>);

impl Writer {
    fn borrow(&self) -> &TransactionSlot<Transaction> {
        &self.0
    }
}

#[napi]
pub struct Handle {
    conn: Connection,
    db: Database,
    transaction: Option<Writer>,
}

pub enum Reply {
    #[cfg(feature = "graal")]
    Service(service::Service),
    Open(Handle),
    Simulated(Handle, Value),
    Store(Store),
    Client(Client),
    Data(Value),
}

type Job = Box<dyn FnOnce() -> datalevin::Result<Reply> + Send>;

pub struct Work(Option<Job>);

fn work(
    job: impl FnOnce() -> datalevin::Result<Reply> + Send + 'static,
) -> AsyncTask<Work> {
    AsyncTask::new(Work(Some(Box::new(job))))
}

impl<'a> ScopedTask<'a> for Work {
    type Output = datalevin::Result<Reply>;
    type JsValue = Array<'a>;

    fn compute(&mut self) -> Result<Self::Output> {
        let run = self.0.take().ok_or_else(|| invalid("Job already ran"))?;
        Ok(run())
    }

    fn resolve(
        &mut self,
        env: &'a Env,
        result: Self::Output,
    ) -> Result<Array<'a>> {
        // A one-element reply holds the result. Preserve engine error
        // keywords separately from the message on failure.
        let mut reply = env.create_array(1)?;
        match result {
            #[cfg(feature = "graal")]
            Ok(Reply::Service(service)) => reply.set(0, service)?,
            Ok(Reply::Store(store)) => reply.set(0, store)?,
            Ok(Reply::Client(client)) => reply.set(0, client)?,
            Ok(Reply::Simulated(handle, report)) => {
                let mut view = env.create_array(2)?;
                view.set(0, handle)?;
                view.set(1, write(env, report)?)?;
                reply.set(0, view)?;
            }
            Ok(Reply::Open(handle)) => reply.set(0, handle)?,
            Ok(Reply::Data(value)) => reply.set(0, write(env, value)?)?,
            Err(error) => {
                let kind = error.kind.keyword().map(|k| format!(":{k}"));
                reply.set(0, kind)?;
                reply.set(1, error.message)?;
            }
        }
        Ok(reply)
    }
}

#[napi]
pub fn read_edn<'a>(env: &'a Env, text: String) -> Result<Unknown<'a>> {
    value::convert(env, forms::read_edn(&text).map_err(invalid)?, true)
}

#[napi]
pub fn query_text(form: Unknown) -> Result<String> {
    Ok(forms::query_text(read(form)?))
}

#[napi]
pub fn write_edn(data: Unknown) -> Result<String> {
    Ok(forms::write_edn(&read(data)?))
}

#[napi(object)]
pub struct Server {
    pub addr: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[napi]
pub fn open(
    kind: String,
    name: String,
    schema: Option<Unknown>,
    options: Option<Unknown>,
    server: Option<Server>,
    client_options: Option<Unknown>,
    datoms: Option<Unknown>,
    library: Option<String>,
) -> Result<AsyncTask<Work>> {
    let rows = datoms
        .map(read)
        .transpose()?
        .map(forms::datoms)
        .transpose()
        .map_err(invalid)?;
    let schema = schema.map(read).transpose()?.map(forms::schema);
    let opts = options.map(read).transpose()?.map(forms::options);
    let config = if let Some(server) = server {
        let opts =
            client_options.map(read).transpose()?.unwrap_or(Value::Nil);
        Some(
            forms::client_config(
                server.addr,
                server.username,
                server.password,
                opts,
            )
            .map_err(invalid)?,
        )
    } else {
        None
    };
    Ok(work(move || {
        let (conn, name) = if let Some(config) = config {
            (Connection::connect_with_config(config)?, name.as_str())
        } else {
            (
                Connection::open_embedded_with_library(
                    &name,
                    library.as_deref(),
                )?,
                ".",
            )
        };
        if kind == "client" {
            return Ok(Reply::Client(Client { conn }));
        }
        if kind == "kv" {
            let store = conn.kv_database(name, opts.as_ref())?;
            return Ok(Reply::Store(Store {
                conn: Some(conn),
                transaction: None,
                store,
            }));
        }
        let db = match rows {
            Some(rows) => conn.database_from_datoms(
                name,
                &rows,
                schema.as_ref(),
                opts.as_ref(),
            )?,
            None => conn.database_with_schema(
                name,
                schema.as_ref(),
                opts.as_ref(),
            )?,
        };
        Ok(Reply::Open(Handle {
            conn,
            db,
            transaction: None,
        }))
    }))
}

#[napi]
impl Handle {
    #[napi]
    pub fn begin(&self) -> AsyncTask<Work> {
        let conn = self.conn.clone();
        let handle = self.db.clone();
        let nested = self.transaction.is_some();
        work(move || {
            if nested {
                return Err(Error::unsupported_feature(
                    "nested transactions",
                ));
            }
            let (db, transaction) = if handle.is_embedded() {
                (handle.begin_embedded()?, None)
            } else {
                let tx = handle.open_transaction()?;
                (handle, Some(Writer(TransactionSlot::new(tx))))
            };
            Ok(Reply::Open(Handle {
                conn,
                db,
                transaction,
            }))
        })
    }

    #[napi]
    pub fn finish(&self, commit: bool) -> AsyncTask<Work> {
        let handle = self.db.clone();
        let transaction = self.transaction.clone();
        work(move || {
            match transaction {
                Some(Writer(tx)) => {
                    tx.finish(
                        |tx| if commit { tx.commit() } else { tx.abort() },
                    )?
                }

                None => handle.finish_embedded(commit)?,
            }
            Ok(Reply::Data(forms::keyword(if commit {
                "committed"
            } else {
                "aborted"
            })))
        })
    }

    #[napi]
    pub fn embedded(
        &self,
        op: String,
        args: Vec<Unknown>,
    ) -> Result<AsyncTask<Work>> {
        let args = args.into_iter().map(read).collect::<Result<Vec<_>>>()?;
        Ok(scoped!(self, db, |handle| {
            handle.binding_operation(&op, &args).map(Reply::Data)
        }))
    }

    #[napi]
    pub fn close(&self) -> AsyncTask<Work> {
        let conn = self.conn.clone();
        work(move || {
            conn.close();
            Ok(Reply::Data(Value::Nil))
        })
    }

    #[napi]
    pub fn query(
        &self,
        form: Unknown,
        args: Vec<Unknown>,
        typed: bool,
        explain: Option<Unknown>,
        positions: Vec<u32>,
        sources: Vec<napi::bindgen_prelude::ClassInstance<Handle>>,
    ) -> Result<AsyncTask<Work>> {
        let sources = positions
            .into_iter()
            .zip(sources)
            .map(|(i, source)| (i as usize, source.db.clone()))
            .collect::<Vec<_>>();
        let opts = explain.map(read).transpose()?.map(forms::options);
        let query = read(form)?;
        let text = if typed {
            forms::write_edn(&query)
        } else {
            forms::query_text(query)
        };
        let inputs = args
            .into_iter()
            .map(|arg| {
                let v = read(arg)?;
                Ok(if typed { v } else { forms::query_input(v) })
            })
            .collect::<Result<Vec<_>>>()?;
        let db = self.db.clone();
        let transaction = self.transaction.clone();
        Ok(work(move || {
            if let Some(tx) = transaction {
                if opts.is_some() || !sources.is_empty() {
                    return Err(Error::unsupported_feature(
                        "transaction explain or multiple sources",
                    ));
                }
                return tx
                    .0
                    .run(|tx| tx.query_with_inputs(&text, &inputs))
                    .map(Reply::Data);
            }
            db.binding_query(&text, &inputs, &sources, opts.as_ref())
                .map(Reply::Data)
        }))
    }

    #[napi]
    pub fn simulate(&self, data: Unknown) -> Result<AsyncTask<Work>> {
        let data = forms::tx_data(read(data)?).map_err(invalid)?;
        let db = self.db.clone();
        let conn = self.conn.clone();
        Ok(work(move || {
            let (db, report) = db.simulate(&data)?;
            Ok(Reply::Simulated(
                Handle {
                    db,
                    conn,
                    transaction: None,
                },
                report,
            ))
        }))
    }

    #[napi]
    pub fn transact(
        &self,
        tx: Unknown,
        ack: bool,
    ) -> Result<AsyncTask<Work>> {
        let tx = forms::tx_data(read(tx)?).map_err(invalid)?;
        Ok(scoped!(self, db, |db| {
            if ack {
                db.transact_ack(&tx)?;
                Ok(Reply::Data(forms::keyword("transacted")))
            } else {
                db.transact(&tx).map(Reply::Data)
            }
        }))
    }

    #[napi]
    pub fn pull(
        &self,
        pattern: Unknown,
        eid: Unknown,
    ) -> Result<AsyncTask<Work>> {
        let pattern =
            forms::pull_selector(read(pattern)?).map_err(invalid)?;
        let entity = forms::lookup_ref(read(eid)?);
        Ok(scoped!(self, db, |db| {
            db.pull_value(&pattern, &entity).map(Reply::Data)
        }))
    }

    #[napi]
    pub fn entity_map(&self, eid: Unknown) -> Result<AsyncTask<Work>> {
        let entity = forms::lookup_ref(read(eid)?);
        Ok(scoped!(self, db, |db| db
            .entity_value(&entity)
            .map(Reply::Data)))
    }
    #[napi]
    pub fn info(&self) -> AsyncTask<Work> {
        scoped!(self, db, |db| db.info().map(Reply::Data))
    }

    #[napi]
    pub fn schema(&self) -> AsyncTask<Work> {
        scoped!(self, db, |db| db.schema().map(Reply::Data))
    }

    #[napi]
    pub fn fill(&self, rows: Unknown) -> Result<AsyncTask<Work>> {
        let rows = forms::datoms(read(rows)?).map_err(invalid)?;
        Ok(scoped!(self, db, |db| {
            db.load_datoms(&rows)?;
            Ok(Reply::Data(Value::Nil))
        }))
    }

    #[napi]
    pub fn datalog_kv(&self) -> AsyncTask<Work> {
        let db = self.db.clone();
        let transaction = self
            .transaction
            .as_ref()
            .map(|tx| KvScope::Datalog(Arc::downgrade(&tx.0)));
        work(move || {
            Ok(Reply::Store(Store {
                store: db.datalog_kv()?,
                transaction,
                conn: None,
            }))
        })
    }
}

#[napi]
pub struct Store {
    conn: Option<Connection>,
    store: KvDatabase,
    transaction: Option<KvScope>,
}

fn kv_type(arg: Option<Unknown>) -> Result<Value> {
    Ok(arg
        .map(read)
        .transpose()?
        .map(forms::kv_type)
        .unwrap_or_else(|| forms::keyword("data")))
}

#[napi]
impl Store {
    #[napi]
    pub fn begin(&self) -> AsyncTask<Work> {
        let conn = self.conn.clone();
        let handle = self.store.clone();
        let nested = self.transaction.is_some();
        work(move || {
            if nested {
                return Err(Error::unsupported_feature(
                    "nested transactions",
                ));
            }
            let (store, transaction) = if handle.is_embedded() {
                (handle.begin_embedded()?, None)
            } else {
                let tx = handle.open_transaction()?;
                (handle, Some(KvScope::Standalone(TransactionSlot::new(tx))))
            };
            Ok(Reply::Store(Store {
                conn,
                store,
                transaction,
            }))
        })
    }

    #[napi]
    pub fn finish(&self, commit: bool) -> AsyncTask<Work> {
        let handle = self.store.clone();
        let transaction = self.transaction.clone();
        work(move || {
            match transaction {
                Some(KvScope::Standalone(tx)) => {
                    tx.finish(
                        |tx| if commit { tx.commit() } else { tx.abort() },
                    )?
                }
                Some(KvScope::Datalog(_)) => {
                    return Err(Error::unsupported_feature(
                        "finishing a borrowed view",
                    ));
                }
                None => handle.finish_embedded(commit)?,
            }
            Ok(Reply::Data(forms::keyword(if commit {
                "committed"
            } else {
                "aborted"
            })))
        })
    }

    #[napi]
    pub fn embedded(
        &self,
        op: String,
        args: Vec<Unknown>,
    ) -> Result<AsyncTask<Work>> {
        let args = args.into_iter().map(read).collect::<Result<Vec<_>>>()?;
        Ok(scoped!(self, store, |handle| {
            handle.binding_operation(&op, &args).map(Reply::Data)
        }))
    }

    #[napi]
    pub fn close(&self) -> AsyncTask<Work> {
        let conn = self.conn.clone();
        let store = self.store.clone();
        work(move || {
            let result = store.close();
            if let Some(conn) = conn {
                conn.close();
            }
            result.map(Reply::Data)
        })
    }

    #[napi]
    pub fn open_dbi(
        &self,
        name: String,
        opts: Option<Unknown>,
    ) -> Result<AsyncTask<Work>> {
        if self.transaction.is_some() {
            return Err(invalid("Open DBIs before starting the transaction"));
        }
        let store = self.store.clone();
        let opts = opts.map(read).transpose()?.map(forms::options);
        Ok(work(move || {
            store.open_dbi(&name, opts.as_ref()).map(Reply::Data)
        }))
    }

    #[napi]
    pub fn entries(&self, name: String) -> AsyncTask<Work> {
        scoped!(self, store, |store| {
            Ok(Reply::Data(Value::Long(store.entries(&name)? as i64)))
        })
    }

    #[napi]
    pub fn list_dbis(&self) -> AsyncTask<Work> {
        scoped!(self, store, |store| {
            let names =
                store.list_dbis()?.into_iter().map(Value::String).collect();
            Ok(Reply::Data(Value::Vector(names)))
        })
    }

    #[napi]
    pub fn transact(
        &self,
        txs: Unknown,
        name: Option<String>,
        kt: Option<Unknown>,
        vt: Option<Unknown>,
    ) -> Result<AsyncTask<Work>> {
        let txs =
            forms::kv_txs(read(txs)?, name.is_some()).map_err(invalid)?;
        let (kt, vt) = (kv_type(kt)?, kv_type(vt)?);
        Ok(scoped!(self, store, |store| {
            store
                .transact(name.as_deref(), &txs, &kt, &vt)
                .map(Reply::Data)
        }))
    }

    #[napi]
    pub fn get_value(
        &self,
        name: String,
        key: Unknown,
        ignore_key: bool,
        kt: Option<Unknown>,
        vt: Option<Unknown>,
    ) -> Result<AsyncTask<Work>> {
        let key = read(key)?;
        let (kt, vt) = (kv_type(kt)?, kv_type(vt)?);
        Ok(scoped!(self, store, |store| {
            let value = store.get_value(&name, &key, &kt, &vt, ignore_key)?;
            Ok(Reply::Data(value.unwrap_or(Value::Nil)))
        }))
    }
}

#[napi]
pub struct Client {
    conn: Connection,
}

#[napi]
impl Client {
    #[napi]
    pub fn open_database(
        &self,
        name: String,
        info: bool,
        schema: Option<Unknown>,
        opts: Option<Unknown>,
    ) -> Result<AsyncTask<Work>> {
        let schema = schema.map(read).transpose()?.map(forms::schema);
        let opts = opts.map(read).transpose()?.map(forms::options);
        let conn = self.conn.clone();
        Ok(work(move || {
            let db = conn.database_with_schema(
                &name,
                schema.as_ref(),
                opts.as_ref(),
            )?;
            Ok(Reply::Data(if info { db.info()? } else { Value::Nil }))
        }))
    }

    #[napi]
    pub fn close(&self) -> AsyncTask<Work> {
        let conn = self.conn.clone();
        work(move || {
            conn.close();
            Ok(Reply::Data(Value::Nil))
        })
    }

    #[napi]
    pub fn request(
        &self,
        op: String,
        args: Vec<Unknown>,
    ) -> Result<AsyncTask<Work>> {
        let conn = self.conn.clone();
        let args = args.into_iter().map(read).collect::<Result<Vec<_>>>()?;
        Ok(work(move || {
            if op == "client-id" {
                return conn.client_id().map(Reply::Data);
            }
            conn.request(&op, &args).map(Reply::Data)
        }))
    }
}

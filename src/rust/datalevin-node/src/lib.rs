//! Node-API adapter for the Datalevin facade. No JVM or JS references
//! are retained by an asynchronous database operation.
mod executor;
#[cfg(feature = "graal")]
mod service;
mod value;
use executor::{Lane, Work, work};

use datalevin::{Connection, Database, KvDatabase, Value};
use datalevin_bindings as forms;
use napi::bindgen_prelude::{Array, Unknown};
use napi::{Env, Result};
use napi_derive::napi;

use datalevin::{Error, Transaction};
use forms::transaction::{KvScope, TransactionSlot};
use std::sync::Arc;
use value::{invalid, read, write};

macro_rules! scoped {
    ($owner:expr, $field:ident, $lane:expr, |$db:ident| $body:expr) => {{
        let ordinary = $owner.$field.clone();
        let transaction = $owner.transaction.clone();
        $lane.work(move || match transaction {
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
    lane: Lane,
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

fn resolve<'a>(
    env: &'a Env,
    result: datalevin::Result<Reply>,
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
pub struct Server<'env> {
    pub addr: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub client_options: Option<Unknown<'env>>,
}

#[napi]
pub fn open(
    kind: String,
    name: String,
    schema: Option<Unknown>,
    options: Option<Unknown>,
    server: Option<Server>,
    datoms: Option<Unknown>,
    library: Option<String>,
) -> Result<Work> {
    let rows = datoms
        .map(read)
        .transpose()?
        .map(forms::datoms)
        .transpose()
        .map_err(invalid)?;
    let schema = schema.map(read).transpose()?.map(forms::schema);
    let opts = options.map(read).transpose()?.map(forms::options);
    let config = if let Some(server) = server {
        let opts = server
            .client_options
            .map(read)
            .transpose()?
            .unwrap_or(Value::Nil);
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
                lane: Lane::store(),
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
            None => {
                conn.database_with_schema(name, schema.as_ref(), opts.as_ref())?
            }
        };
        Ok(Reply::Open(Handle {
            conn,
            db,
            transaction: None,
            lane: Lane::store(),
        }))
    }))
}

#[napi]
impl Handle {
    #[napi]
    pub fn begin(&self) -> Work {
        let conn = self.conn.clone();
        let handle = self.db.clone();
        let nested = !matches!(self.lane, Lane::Store(_));
        self.lane.work(move || {
            if nested {
                return Err(Error::unsupported_feature("nested transactions"));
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
                lane: Lane::Transaction,
            }))
        })
    }

    #[napi]
    pub fn finish(&self, commit: bool) -> Work {
        let handle = self.db.clone();
        let transaction = self.transaction.clone();
        self.lane.work(move || {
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
    pub fn embedded(&self, op: String, args: Vec<Unknown>) -> Result<Work> {
        let args = args.into_iter().map(read).collect::<Result<Vec<_>>>()?;
        Ok(scoped!(
            self,
            db,
            self.lane.operation(&op, &args)?,
            |handle| handle.binding_operation(&op, &args).map(Reply::Data)
        ))
    }

    #[napi]
    pub fn close(&self) -> Work {
        let conn = self.conn.clone();
        // Close must be able to run while a writer awaits a host callback.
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
    ) -> Result<Work> {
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
        Ok(self.lane.read().work(move || {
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
    pub fn simulate(&self, data: Unknown) -> Result<Work> {
        let data = forms::tx_data(read(data)?).map_err(invalid)?;
        let db = self.db.clone();
        let conn = self.conn.clone();
        Ok(self.lane.work(move || {
            let (db, report) = db.simulate(&data)?;
            Ok(Reply::Simulated(
                Handle {
                    db,
                    conn,
                    transaction: None,
                    lane: Lane::store(),
                },
                report,
            ))
        }))
    }

    #[napi]
    pub fn transact(&self, tx: Unknown, ack: bool) -> Result<Work> {
        let tx = forms::tx_data(read(tx)?).map_err(invalid)?;
        Ok(scoped!(self, db, self.lane, |db| {
            if ack {
                db.transact_ack(&tx)?;
                Ok(Reply::Data(forms::keyword("transacted")))
            } else {
                db.transact(&tx).map(Reply::Data)
            }
        }))
    }

    #[napi]
    pub fn pull(&self, pattern: Unknown, eid: Unknown) -> Result<Work> {
        let pattern = forms::pull_selector(read(pattern)?).map_err(invalid)?;
        let entity = forms::lookup_ref(read(eid)?);
        Ok(scoped!(self, db, self.lane.read(), |db| {
            db.pull_value(&pattern, &entity).map(Reply::Data)
        }))
    }

    #[napi]
    pub fn entity_map(&self, eid: Unknown) -> Result<Work> {
        let entity = forms::lookup_ref(read(eid)?);
        Ok(scoped!(self, db, self.lane.read(), |db| db
            .entity_value(&entity)
            .map(Reply::Data)))
    }
    #[napi]
    pub fn info(&self) -> Work {
        scoped!(self, db, self.lane.read(), |db| db.info().map(Reply::Data))
    }

    #[napi]
    pub fn schema(&self) -> Work {
        scoped!(self, db, self.lane.read(), |db| db
            .schema()
            .map(Reply::Data))
    }

    #[napi]
    pub fn fill(&self, rows: Unknown) -> Result<Work> {
        let rows = forms::datoms(read(rows)?).map_err(invalid)?;
        Ok(scoped!(self, db, self.lane, |db| {
            db.load_datoms(&rows)?;
            Ok(Reply::Data(Value::Nil))
        }))
    }

    #[napi]
    pub fn datalog_kv(&self) -> Work {
        let db = self.db.clone();
        let lane = self.lane.clone();
        let transaction = self
            .transaction
            .as_ref()
            .map(|tx| KvScope::Datalog(Arc::downgrade(&tx.0)));
        self.lane.read().work(move || {
            Ok(Reply::Store(Store {
                store: db.datalog_kv()?,
                transaction,
                lane,
                conn: None,
            }))
        })
    }
}

#[napi]
pub struct Store {
    lane: Lane,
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
    pub fn begin(&self) -> Work {
        let conn = self.conn.clone();
        let handle = self.store.clone();
        let nested = !matches!(self.lane, Lane::Store(_));
        self.lane.work(move || {
            if nested {
                return Err(Error::unsupported_feature("nested transactions"));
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
                lane: Lane::Transaction,
            }))
        })
    }

    #[napi]
    pub fn finish(&self, commit: bool) -> Work {
        let handle = self.store.clone();
        let transaction = self.transaction.clone();
        self.lane.work(move || {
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
    pub fn embedded(&self, op: String, args: Vec<Unknown>) -> Result<Work> {
        let args = args.into_iter().map(read).collect::<Result<Vec<_>>>()?;
        Ok(scoped!(
            self,
            store,
            self.lane.operation(&op, &args)?,
            |handle| handle.binding_operation(&op, &args).map(Reply::Data)
        ))
    }

    #[napi]
    pub fn close(&self) -> Work {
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
    ) -> Result<Work> {
        if self.transaction.is_some() {
            return Err(invalid("Open DBIs before starting the transaction"));
        }
        let store = self.store.clone();
        let opts = opts.map(read).transpose()?.map(forms::options);
        Ok(self.lane.work(move || {
            store.open_dbi(&name, opts.as_ref()).map(Reply::Data)
        }))
    }

    #[napi]
    pub fn entries(&self, name: String) -> Work {
        scoped!(self, store, self.lane.read(), |store| {
            Ok(Reply::Data(Value::Long(store.entries(&name)? as i64)))
        })
    }

    #[napi]
    pub fn list_dbis(&self) -> Work {
        scoped!(self, store, self.lane.read(), |store| {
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
    ) -> Result<Work> {
        let txs = forms::kv_txs(read(txs)?, name.is_some()).map_err(invalid)?;
        let (kt, vt) = (kv_type(kt)?, kv_type(vt)?);
        Ok(scoped!(self, store, self.lane, |store| {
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
    ) -> Result<Work> {
        let key = read(key)?;
        let (kt, vt) = (kv_type(kt)?, kv_type(vt)?);
        Ok(scoped!(self, store, self.lane.read(), |store| {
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
    ) -> Result<Work> {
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
    pub fn close(&self) -> Work {
        let conn = self.conn.clone();
        work(move || {
            conn.close();
            Ok(Reply::Data(Value::Nil))
        })
    }

    #[napi]
    pub fn request(&self, op: String, args: Vec<Unknown>) -> Result<Work> {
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

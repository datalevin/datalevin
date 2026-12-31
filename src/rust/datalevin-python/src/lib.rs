//! `datalevin._rust`: the native backend of the Python binding. It runs
//! Datalog and remote operations through the `datalevin` facade, with no JVM.
//!
//! Host values convert structurally: a Python string stays a string,
//! and only a `datalevin.Keyword` or `Symbol` object becomes one. The
//! rules in `datalevin-bindings` then decide, by position, which strings
//! name keywords. The native extension returns keywords as `":ns/name"` strings, datoms as
//! maps with `:e`, `:a`, `:v`, `:tx` and `:added`.
//!
//! Database calls release the GIL.

#[cfg(feature = "graal")]
mod service;

use datalevin::{
    BigInt, Connection, Database, DbEvent, Error, ErrorKind,
    KvDatabase, KvTransactionView, PreparedGetValue, PreparedPull,
    PreparedQuery, Result, Subscription, Transaction, Value,
};
use datalevin_bindings as forms;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyFrozenSet, PyInt, PyList, PySet, PyString, PyTuple,
};
use std::sync::{Arc, Mutex, Weak};

/// The binding's classes that convert to more than their structure.
struct HostClasses {
    keyword: Py<PyAny>,
    symbol: Py<PyAny>,
    edn_list: Py<PyAny>,
    form: Py<PyAny>,
    uuid: Py<PyAny>,
    datetime: Py<PyAny>,
    timezone_utc: Py<PyAny>,
    epoch: Py<PyAny>,
    decimal: Py<PyAny>,
    fraction: Py<PyAny>,
}

static HOST: PyOnceLock<HostClasses> = PyOnceLock::new();

fn host(py: Python<'_>) -> PyResult<&HostClasses> {
    HOST.get_or_try_init(py, || {
        let forms = py.import("datalevin._forms")?;
        let module = py.import("datetime")?;
        let datetime = module.getattr("datetime")?;
        let utc = module.getattr("timezone")?.getattr("utc")?;
        let epoch = datetime.call_method1("fromtimestamp", (0, &utc))?;
        Ok(HostClasses {
            keyword: forms.getattr("Keyword")?.unbind(),
            symbol: forms.getattr("Symbol")?.unbind(),
            edn_list: forms.getattr("EdnList")?.unbind(),
            form: forms.getattr("Form")?.unbind(),
            uuid: py.import("uuid")?.getattr("UUID")?.unbind(),
            datetime: datetime.unbind(),
            timezone_utc: utc.unbind(),
            epoch: epoch.unbind(),
            decimal: py.import("decimal")?.getattr("Decimal")?.unbind(),
            fraction: py.import("fractions")?.getattr("Fraction")?.unbind(),
        })
    })
}

#[pyclass(module = "datalevin._rust", frozen)]
struct Snapshot {
    #[pyo3(get)]
    name: String,
    #[pyo3(get)]
    payload: Py<PyBytes>,
}

#[pymethods]
impl Snapshot {
    #[new]
    fn new(name: String, payload: Py<PyBytes>) -> Self {
        Self { name, payload }
    }
}

/// A Python value as a Datalevin value, by structure only.
fn to_value(obj: &Bound<'_, PyAny>) -> PyResult<Value> {
    let py = obj.py();
    let classes = host(py)?;
    if obj.is_none() {
        return Ok(Value::Nil);
    }
    if let Ok(b) = obj.cast::<PyBool>() {
        return Ok(Value::Bool(b.is_true()));
    }
    if let Ok(i) = obj.cast::<PyInt>() {
        return match i.extract::<i64>() {
            Ok(n) => Ok(Value::Long(n)),
            Err(_) => {
                let text = i.str()?.to_string();
                datalevin_bindings::read_edn(&format!("{text}N"))
                    .map_err(|e| PyValueError::new_err(format!("integer {text}: {e}")))
            }
        };
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        return Ok(Value::Double(f.value()));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(Value::String(s.to_str()?.to_string()));
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return Ok(Value::Bytes(b.as_bytes().to_vec()));
    }
    if let Ok(b) = obj.cast::<PyByteArray>() {
        return Ok(Value::Bytes(b.to_vec()));
    }
    if let Ok(snapshot) = obj.cast::<Snapshot>() {
        let snapshot = snapshot.get();
        return Ok(Value::Native(snapshot.name.clone(),
            snapshot.payload.bind(py).as_bytes().to_vec()));
    }
    if obj.is_instance(classes.keyword.bind(py))? {
        let name: String = obj.getattr("name")?.extract()?;
        return Ok(forms::keyword(&name));
    }
    if obj.is_instance(classes.symbol.bind(py))? {
        let name: String = obj.getattr("name")?.extract()?;
        return Ok(Value::Symbol(name.as_str().into()));
    }
    if obj.is_instance(classes.edn_list.bind(py))? {
        let items = obj.getattr("items")?;
        return Ok(Value::List(sequence(&items)?));
    }
    if obj.is_instance(classes.form.bind(py))? {
        return to_value(&obj.call_method0("to_form")?);
    }
    if obj.is_instance(classes.uuid.bind(py))? {
        let bytes: Vec<u8> = obj.getattr("bytes")?.extract()?;
        let bytes: [u8; 16] = bytes
            .try_into()
            .map_err(|_| PyValueError::new_err("a UUID has 16 bytes"))?;
        return Ok(Value::Uuid(bytes));
    }
    if obj.is_instance(classes.datetime.bind(py))? {
        let aware = if obj.getattr("tzinfo")?.is_none() {
            let kwargs = PyDict::new(py);
            kwargs.set_item("tzinfo", classes.timezone_utc.bind(py))?;
            obj.call_method("replace", (), Some(&kwargs))?
        } else {
            obj.clone()
        };
        // timedelta keeps microseconds nonnegative even before the epoch.
        // Drop sub-milliseconds exactly as Java Instant.toEpochMilli does.
        let delta = aware.sub(classes.epoch.bind(py))?;
        let days: i64 = delta.getattr("days")?.extract()?;
        let seconds: i64 = delta.getattr("seconds")?.extract()?;
        let micros: i64 = delta.getattr("microseconds")?.extract()?;
        let millis = (days * 86_400 + seconds) * 1000 + micros / 1000;
        return Ok(Value::Instant(millis));
    }
    if obj.is_instance(classes.decimal.bind(py))? {
        let text = obj.str()?.to_string();
        return datalevin_bindings::read_edn(&format!("{text}M"))
            .map_err(|e| PyValueError::new_err(format!("decimal {text}: {e}")));
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut entries = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            entries.push((to_value(&k)?, to_value(&v)?));
        }
        return Ok(Value::Map(entries));
    }
    if obj.cast::<PySet>().is_ok() || obj.cast::<PyFrozenSet>().is_ok() {
        return Ok(Value::Set(sequence(obj)?));
    }
    if obj.cast::<PyList>().is_ok() || obj.cast::<PyTuple>().is_ok() {
        return Ok(Value::Vector(sequence(obj)?));
    }
    if obj.hasattr("items")? && obj.hasattr("keys")? {
        // Other mappings, such as the binding's FrozenMap.
        let mut entries = Vec::new();
        for item in obj.call_method0("items")?.try_iter()? {
            let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = item?.extract()?;
            entries.push((to_value(&k)?, to_value(&v)?));
        }
        return Ok(Value::Map(entries));
    }
    Err(PyTypeError::new_err(format!(
        "cannot send a {} to Datalevin",
        obj.get_type().name()?
    )))
}

fn sequence(obj: &Bound<'_, PyAny>) -> PyResult<Vec<Value>> {
    obj.try_iter()?.map(|item| to_value(&item?)).collect()
}

fn query_inputs(obj: &Bound<'_, PyAny>, typed: bool) -> PyResult<Vec<Value>> {
    let values = sequence(obj)?;
    if typed {
        Ok(values)
    } else {
        Ok(values.into_iter().map(forms::query_input).collect())
    }
}

/// Use the signed bytes directly, avoiding Python's decimal digit limit.
fn python_int<'py>(py: Python<'py>, n: &BigInt) -> PyResult<Bound<'py, PyAny>> {
    if let Some(small) = n.to_i64() {
        return Ok(PyInt::new(py, small).into_any());
    }
    let kwargs = PyDict::new(py);
    kwargs.set_item("signed", true)?;
    py.get_type::<PyInt>().call_method(
        "from_bytes",
        (PyBytes::new(py, n.as_be_bytes()), "big"),
        Some(&kwargs),
    )
}

/// A Datalevin value as a Python value.
fn to_python(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    convert(py, value, false)
}

fn convert(py: Python<'_>, value: &Value, typed: bool) -> PyResult<Py<PyAny>> {
    let classes = host(py)?;
    Ok(match value {
        Value::Nil => py.None(),
        Value::Bool(b) => PyBool::new(py, *b).to_owned().into_any().unbind(),
        Value::Long(n) => n.into_pyobject(py)?.into_any().unbind(),
        Value::Double(f) => f.into_pyobject(py)?.into_any().unbind(),
        Value::Float(f) => f64::from(*f).into_pyobject(py)?.into_any().unbind(),
        Value::String(s) => s.into_pyobject(py)?.into_any().unbind(),
        Value::Char(c) => c.to_string().into_pyobject(py)?.into_any().unbind(),
        Value::Keyword(k) if typed => classes.keyword.bind(py).call1((k.to_string(),))?.unbind(),
        Value::Symbol(s) if typed => classes.symbol.bind(py).call1((s.as_str(),))?.unbind(),
        Value::Keyword(k) => format!(":{k}").into_pyobject(py)?.into_any().unbind(),
        Value::Symbol(s) => s.as_str().into_pyobject(py)?.into_any().unbind(),
        Value::Uuid(bytes) => {
            let kwargs = PyDict::new(py);
            kwargs.set_item("bytes", PyBytes::new(py, bytes))?;
            classes.uuid.bind(py).call((), Some(&kwargs))?.unbind()
        }
        Value::Instant(ms) => classes
            .datetime
            .bind(py)
            .call_method1(
                "fromtimestamp",
                (*ms as f64 / 1000.0, classes.timezone_utc.bind(py)),
            )?
            .unbind(),
        Value::Bytes(b) => PyBytes::new(py, b).into_any().unbind(),
        Value::BigInt(n) => python_int(py, n)?.unbind(),
        Value::Ratio(n, d) => classes
            .fraction
            .bind(py)
            .call1((python_int(py, n)?, python_int(py, d)?))?
            .unbind(),
        Value::BigDec(_) => {
            let text = datalevin_bindings::write_edn(value);
            classes
                .decimal
                .bind(py)
                .call1((text.trim_end_matches('M'),))?
                .unbind()
        }
        Value::Vector(items) | Value::List(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(convert(py, item, typed)?)?;
            }
            list.into_any().unbind()
        }
        Value::Set(items) => {
            let converted = items
                .iter()
                .map(|item| convert(py, item, typed))
                .collect::<PyResult<Vec<_>>>()?;
            match PySet::new(py, &converted) {
                Ok(set) => set.into_any().unbind(),
                // Rows of a relation are lists, which a set cannot hold.
                Err(_) => PyList::new(py, converted)?.into_any().unbind(),
            }
        }
        Value::Map(entries) => {
            let dict = PyDict::new(py);
            for (k, v) in entries {
                let key = convert(py, k, typed)?;
                let key = hashable(py, key.bind(py))?;
                dict.set_item(key, convert(py, v, typed)?)?;
            }
            dict.into_any().unbind()
        }
        Value::Native(name, data) => Py::new(py, Snapshot::new(
            name.clone(), PyBytes::new(py, data).unbind(),
        ))?.into_any(),
        Value::Datom(datom) => {
            let dict = PyDict::new(py);
            dict.set_item(":e", datom.entity)?;
            dict.set_item(":a", to_python(py, &datom.attribute)?)?;
            dict.set_item(":v", to_python(py, &datom.value)?)?;
            dict.set_item(":tx", datom.tx.abs())?;
            dict.set_item(":added", datom.tx >= 0)?;
            dict.into_any().unbind()
        }
        other => datalevin_bindings::write_edn(other)
            .into_pyobject(py)?
            .into_any()
            .unbind(),
    })
}

/// Map keys must hash: lists become tuples, maps and sets frozensets.
fn hashable(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
    if obj.hash().is_ok() {
        return Ok(obj.clone().unbind());
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let items = list
            .iter()
            .map(|item| hashable(py, &item))
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(PyTuple::new(py, items)?.into_any().unbind());
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut pairs = Vec::new();
        for (k, v) in dict.iter() {
            let pair = PyTuple::new(py, [hashable(py, &k)?, hashable(py, &v)?])?;
            pairs.push(pair.into_any().unbind());
        }
        return Ok(PyFrozenSet::new(py, &pairs)?.into_any().unbind());
    }
    if let Ok(set) = obj.cast::<PySet>() {
        let items = set
            .iter()
            .map(|item| hashable(py, &item))
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(PyFrozenSet::new(py, &items)?.into_any().unbind());
    }
    Ok(obj.clone().unbind())
}

/// A facade error as the binding's exception: a server refusal is a
/// `DatalevinError`, whose `type_name` is the
/// `:error` keyword and `data` the rest of the server's error data.
fn py_error(py: Python<'_>, error: Error) -> PyErr {
    if matches!(error.kind, ErrorKind::Closed) {
        return PyRuntimeError::new_err(error.message);
    }
    let build = || -> PyResult<PyErr> {
        let errors = py.import("datalevin.errors")?;
        let class = errors.getattr("DatalevinError")?;
        let kwargs = PyDict::new(py);
        if let Some(keyword) = error.kind.keyword() {
            kwargs.set_item("type_name", format!(":{keyword}"))?;
        }
        let data = PyDict::new(py);
        for (k, v) in &error.data {
            data.set_item(format!(":{k}"), to_python(py, v)?)?;
        }
        kwargs.set_item("data", data)?;
        let exception = class.call((error.message.clone(),), Some(&kwargs))?;
        Ok(PyErr::from_value(exception))
    };
    build().unwrap_or_else(|e| e)
}

fn invalid(error: forms::InvalidInput) -> PyErr {
    PyValueError::new_err(error.0)
}

/// A facade connection. Keep the original extension class name.
#[pyclass(module = "datalevin._rust", frozen)]
struct RemoteConnection {
    conn: Connection,
}

#[pymethods]
impl RemoteConnection {
    #[cfg(feature = "graal")]
    #[staticmethod]
    #[pyo3(signature = (dir, library=None))]
    fn open_embedded(py: Python<'_>, dir: String, library: Option<String>) -> PyResult<Self> {
        let conn = py
            .detach(|| Connection::open_embedded_with_library(&dir, library.as_deref()))
            .map_err(|e| py_error(py, e))?;
        Ok(Self { conn })
    }

    /// Authenticate and open a connection pool to `addr` (`host:port`).
    #[staticmethod]
    #[pyo3(signature = (addr, username=None, password=None, opts=None))]
    fn connect(
        py: Python<'_>,
        addr: String,
        username: Option<String>,
        password: Option<String>,
        opts: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let opts = match opts {
            Some(opts) => to_value(opts)?,
            None => Value::Nil,
        };
        let config = forms::client_config(addr, username, password, opts)
            .map_err(invalid)?;
        let conn = py
            .detach(|| Connection::connect_with_config(config))
            .map_err(|e| py_error(py, e))?;
        Ok(Self { conn })
    }

    /// Send a server command with already-shaped arguments.
    fn request(&self, py: Python<'_>, op: &str, args: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let args = sequence(args)?;
        let result = py
            .detach(|| self.conn.request(op, &args))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    /// `query-system`: a query, as EDN text or data, over the server's
    /// system database, with its inputs.
    fn query_system(
        &self,
        py: Python<'_>,
        query: &Bound<'_, PyAny>,
        inputs: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let text = forms::query_text(to_value(query)?);
        let form = forms::read_edn(&text).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let inputs: Vec<Value> = sequence(inputs)?
            .into_iter()
            .map(forms::query_input)
            .collect();
        let args = [form, Value::Vector(inputs)];
        let result = py
            .detach(|| self.conn.request("query-system", &args))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn client_id(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let id = self.conn.client_id().map_err(|e| py_error(py, e))?;
        to_python(py, &id)
    }

    fn close(&self, py: Python<'_>) {
        py.detach(|| self.conn.close());
    }

    fn closed(&self) -> bool {
        self.conn.is_closed()
    }

    /// Open or create a Datalog database, with an optional schema and
    /// open options.
    #[pyo3(signature = (name, schema=None, opts=None, datoms=None))]
    fn open_database(
        &self,
        py: Python<'_>,
        name: String,
        schema: Option<&Bound<'_, PyAny>>,
        opts: Option<&Bound<'_, PyAny>>,
        datoms: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<RemoteDatabase> {
        let rows = datoms.map(to_value).transpose()?
            .map(forms::datoms).transpose().map_err(invalid)?;
        let schema = schema.map(to_value).transpose()?.map(forms::schema);
        let opts = opts.map(to_value).transpose()?.map(forms::options);
        let db = py
            .detach(|| {
                match rows {
                    Some(rows) => self.conn.database_from_datoms(
                        &name, &rows, schema.as_ref(), opts.as_ref(),
                    ),
                    None => self.conn.database_with_schema(
                        &name, schema.as_ref(), opts.as_ref(),
                    ),
                }
            })
            .map_err(|e| py_error(py, e))?;
        Ok(RemoteDatabase { db, transaction: None })
    }

    #[pyo3(signature = (name, opts=None))]
    fn open_kv(
        &self,
        py: Python<'_>,
        name: &str,
        opts: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<RemoteKv> {
        let opts = opts.map(to_value).transpose()?.map(forms::options);
        let store = py
            .detach(|| self.conn.kv_database(name, opts.as_ref()))
            .map_err(|e| py_error(py, e))?;
        Ok(RemoteKv { store, transaction: None })
    }
}

use forms::transaction::{
    BorrowedKvScope, KvScope, TransactionSlot, run_borrowed, transaction_closed,
};

/// One Datalog database.
#[pyclass(module = "datalevin._rust", frozen)]
struct RemoteDatabase {
    db: Database,
    transaction: Option<Arc<TransactionSlot<Transaction>>>,
}

impl RemoteDatabase {
    fn run<R>(
        &self,
        ordinary: impl FnOnce(&Database) -> Result<R>,
        writing: impl FnOnce(&Transaction) -> Result<R>,
    ) -> Result<R> {
        match &self.transaction {
            Some(tx) => tx.run(writing),
            None => ordinary(&self.db),
        }
    }

    fn prepared_scope(
        &self,
    ) -> Result<Option<Weak<TransactionSlot<Transaction>>>> {
        self.transaction.as_ref()
            .map(|tx| {
                tx.state().as_ref().ok_or_else(transaction_closed)?;
                Ok(Arc::downgrade(tx))
            })
            .transpose()
    }
}

#[pymethods]
impl RemoteDatabase {
    fn begin_embedded(&self, py: Python<'_>) -> PyResult<Self> {
        let handle = py.detach(|| self.db.begin_embedded())
            .map_err(|e| py_error(py, e))?;
        Ok(Self { db: handle, transaction: None })
    }

    fn finish_embedded(&self, py: Python<'_>, commit: bool) -> PyResult<()> {
        py.detach(|| self.db.finish_embedded(commit))
            .map_err(|e| py_error(py, e))
    }

    fn embedded(&self, py: Python<'_>, op: &str, args: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let args = sequence(args)?;
        let result = py.detach(|| self.run(
            |handle| handle.binding_operation(op, &args),
            |tx| tx.binding_operation(op, &args),
        )).map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn name(&self) -> &str {
        self.db.name()
    }

    fn begin_transaction(&self, py: Python<'_>) -> PyResult<Self> {
        if self.transaction.is_some() {
            return Err(PyRuntimeError::new_err("Transaction already open"));
        }
        let tx = py.detach(|| self.db.open_transaction())
            .map_err(|e| py_error(py, e))?;
        Ok(Self {
            db: self.db.clone(),
            transaction: Some(TransactionSlot::new(tx)),
        })
    }

    fn transaction_active(&self, py: Python<'_>) -> bool {
        py.detach(|| {
            self.transaction.as_ref().is_some_and(|tx| tx.state().is_some())
        })
    }

    fn finish_transaction(&self, py: Python<'_>, commit: bool) -> PyResult<()> {
        py.detach(|| {
            let tx = self.transaction.as_ref().ok_or_else(transaction_closed)?;
            tx.finish(|tx| if commit { tx.commit() } else { tx.abort() })
        }).map_err(|e| py_error(py, e))
    }

    fn datalog_kv(&self, py: Python<'_>) -> PyResult<RemoteKv> {
        let store = self.db.datalog_kv().map_err(|e| py_error(py, e))?;
        let transaction = py.detach(|| self.prepared_scope())
            .map_err(|e| py_error(py, e))?;
        Ok(RemoteKv {
            store,
            transaction: transaction.map(KvScope::Datalog),
        })
    }

    fn listen_db(
        &self,
        py: Python<'_>,
        callback: Py<PyAny>,
    ) -> PyResult<RemoteSubscription> {
        if self.transaction.is_some() {
            return Err(PyRuntimeError::new_err(
                "Subscribe through a connection outside a transaction",
            ));
        }
        if !callback.bind(py).is_callable() {
            return Err(PyTypeError::new_err("callback must be callable."));
        }
        let subscription = py
            .detach(|| {
                self.db.on_change(move |event| {
                    let _ = Python::try_attach(|py| {
                        let callback = callback.bind(py);
                        if let Err(error) = notify(callback, event) {
                            error.write_unraisable(py, Some(callback));
                        }
                    });
                })
            })
            .map_err(|e| py_error(py, e))?;
        Ok(RemoteSubscription(Mutex::new(Some(subscription))))
    }

    /// Run a query, given as EDN text or as data, with its inputs.
    #[pyo3(signature = (query, inputs, explain=None, sources=None))]
    fn query(
        &self,
        py: Python<'_>,
        query: &Bound<'_, PyAny>,
        inputs: &Bound<'_, PyAny>,
        explain: Option<&Bound<'_, PyAny>>,
        sources: Option<Vec<(usize, Py<RemoteDatabase>)>>,
    ) -> PyResult<Py<PyAny>> {
        let sources = sources.unwrap_or_default().into_iter()
            .map(|(index, source)| (index, source.borrow(py).db.clone()))
            .collect::<Vec<_>>();
        let typed = query.is_instance(host(py)?.form.bind(py))?;
        let query = to_value(query)?;
        let text = if typed {
            forms::write_edn(&query)
        } else {
            forms::query_text(query)
        };
        let inputs = query_inputs(inputs, typed)?;
        let opts = explain.map(to_value).transpose()?.map(forms::options);
        let result = py
            .detach(|| self.run(
                |db| db.binding_query(&text, &inputs, &sources, opts.as_ref()),
                |tx| match &opts {
                    _ if !sources.is_empty() => Err(Error::unsupported_feature("remote sources")),
                    Some(_) => Err(Error::unsupported_feature("explain in transaction")),
                    None => tx.query_with_inputs(&text, &inputs),
                },
            ))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn simulate(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<(Self, Py<PyAny>)> {
        let data = forms::tx_data(to_value(data)?).map_err(invalid)?;
        let (db, report) = py.detach(|| self.db.simulate(&data))
            .map_err(|e| py_error(py, e))?;
        Ok((Self { db, transaction: None }, to_python(py, &report)?))
    }

    fn pull(
        &self,
        py: Python<'_>,
        selector: &Bound<'_, PyAny>,
        eid: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let selector = forms::pull_selector(to_value(selector)?).map_err(invalid)?;
        let eid = forms::lookup_ref(to_value(eid)?);
        let result = py
            .detach(|| self.run(
                |db| db.pull_value(&selector, &eid),
                |tx| tx.pull_value(&selector, &eid),
            ))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn entity_map(
        &self,
        py: Python<'_>,
        eid: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let eid = forms::lookup_ref(to_value(eid)?);
        let result = py
            .detach(|| self.run(
                |db| db.entity_value(&eid),
                |tx| tx.entity_value(&eid),
            ))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn transact(&self, py: Python<'_>, tx_data: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let tx_data = forms::tx_data(to_value(tx_data)?).map_err(invalid)?;
        let report = py
            .detach(|| {
                self.run(|db| db.transact(&tx_data), |tx| tx.transact(&tx_data))
            })
            .map_err(|e| py_error(py, e))?;
        to_python(py, &report)
    }

    fn transact_ack(
        &self,
        py: Python<'_>,
        tx_data: &Bound<'_, PyAny>,
    ) -> PyResult<&'static str> {
        let tx_data = forms::tx_data(to_value(tx_data)?).map_err(invalid)?;
        py.detach(|| self.run(
            |db| db.transact_ack(&tx_data),
            |tx| tx.transact_ack(&tx_data),
        ))
            .map_err(|e| py_error(py, e))?;
        Ok(":transacted")
    }

    fn prepare_query(
        &self,
        py: Python<'_>,
        query: &Bound<'_, PyAny>,
    ) -> PyResult<RemotePreparedRead> {
        let typed = query.is_instance(host(py)?.form.bind(py))?;
        let query = to_value(query)?;
        let read = match query {
            Value::String(text) => self.db.prepare(&text),
            form if typed => self.db.prepare_query(&form),
            form => self.db.prepare_query(&forms::edn_form(form)),
        }
        .map_err(|e| py_error(py, e))?;
        let transaction = py.detach(|| self.prepared_scope())
            .map_err(|e| py_error(py, e))?;
        Ok(RemotePreparedRead(Prepared::Query { read, typed, transaction }))
    }

    #[pyo3(signature = (selector, opts=None))]
    fn prepare_pull(
        &self,
        py: Python<'_>,
        selector: &Bound<'_, PyAny>,
        opts: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<RemotePreparedRead> {
        let selector = if selector.is_instance(host(py)?.form.bind(py))? {
            to_value(selector)?
        } else {
            forms::pull_selector(to_value(selector)?).map_err(invalid)?
        };
        let opts = opts.map(to_value).transpose()?.map(forms::options);
        let read = self
            .db
            .prepare_pull_with_opts(&selector, opts.as_ref())
            .map_err(|e| py_error(py, e))?;
        let transaction = py.detach(|| self.prepared_scope())
            .map_err(|e| py_error(py, e))?;
        Ok(RemotePreparedRead(Prepared::Pull { read, transaction }))
    }

    fn load_datoms(&self, py: Python<'_>, datoms: &Bound<'_, PyAny>) -> PyResult<()> {
        let datoms = forms::datoms(to_value(datoms)?).map_err(invalid)?;
        py.detach(|| self.run(|db| db.load_datoms(&datoms), |tx| tx.load_datoms(&datoms)))
            .map_err(|e| py_error(py, e))
    }

    fn schema(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let result = py.detach(|| self.run(Database::schema, Transaction::schema))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn info(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let info = py.detach(|| self.run(Database::info, Transaction::info))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &info)
    }
}

fn notify(callback: &Bound<'_, PyAny>, event: DbEvent) -> PyResult<()> {
    let py = callback.py();
    let message = PyDict::new(py);
    match event {
        DbEvent::Changed { db_name } => {
            message.set_item(":type", ":db-changed")?;
            message.set_item(":db-name", db_name)?;
        }
        DbEvent::Failed { db_name, error } => {
            message.set_item(":type", ":subscription-error")?;
            message.set_item(":db-name", db_name)?;
            message.set_item(":error", py_error(py, error).value(py))?;
        }
        _ => return Err(PyRuntimeError::new_err("Unknown database event")),
    }
    callback.call1((message,))?;
    Ok(())
}

#[pyclass(module = "datalevin._rust", frozen)]
struct RemoteSubscription(Mutex<Option<Subscription>>);

#[pymethods]
impl RemoteSubscription {
    fn stop(&self, py: Python<'_>) {
        let subscription = self.0.lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(subscription) = subscription {
            py.detach(|| subscription.stop());
        }
    }
}

#[pyclass(module = "datalevin._rust", frozen)]
struct RemoteKv {
    store: KvDatabase,
    transaction: Option<KvScope>,
}

impl RemoteKv {
    fn run<R>(
        &self,
        ordinary: impl FnOnce(&KvDatabase) -> Result<R>,
        writing: impl FnOnce(&KvTransactionView<'_>) -> Result<R>,
    ) -> Result<R> {
        match &self.transaction {
            Some(tx) => tx.borrow().run(writing),
            None => ordinary(&self.store),
        }
    }

    fn finish(&self, commit: bool) -> Result<()> {
        match &self.transaction {
            Some(KvScope::Standalone(tx)) => {
                tx.finish(|tx| if commit { tx.commit() } else { tx.abort() })
            }
            _ => Err(Error::unsupported_feature("finishing a borrowed KV view")),
        }
    }
}

fn kv_type_or_data(value: Option<&Bound<'_, PyAny>>) -> PyResult<Value> {
    let value = value.map(to_value).transpose()?;
    Ok(value.map_or_else(|| forms::keyword("data"), forms::kv_type))
}

#[pymethods]
impl RemoteKv {
    fn begin_embedded(&self, py: Python<'_>) -> PyResult<Self> {
        let handle = py.detach(|| self.store.begin_embedded())
            .map_err(|e| py_error(py, e))?;
        Ok(Self { store: handle, transaction: None })
    }

    fn finish_embedded(&self, py: Python<'_>, commit: bool) -> PyResult<()> {
        py.detach(|| self.store.finish_embedded(commit))
            .map_err(|e| py_error(py, e))
    }

    fn embedded(&self, py: Python<'_>, op: &str, args: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let args = sequence(args)?;
        let result = py.detach(|| self.run(
            |handle| handle.binding_operation(op, &args),
            |tx| tx.binding_operation(op, &args),
        )).map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn begin_transaction(&self, py: Python<'_>) -> PyResult<Self> {
        if self.transaction.is_some() {
            return Err(PyRuntimeError::new_err("Transaction already open"));
        }
        let tx = py.detach(|| self.store.open_transaction())
            .map_err(|e| py_error(py, e))?;
        Ok(Self {
            store: self.store.clone(),
            transaction: Some(KvScope::Standalone(TransactionSlot::new(tx))),
        })
    }

    fn transaction_active(&self, py: Python<'_>) -> bool {
        py.detach(|| self.transaction.as_ref().is_some_and(|tx| {
            tx.borrow().run(|_| Ok(())).is_ok()
        }))
    }

    fn finish_transaction(&self, py: Python<'_>, commit: bool) -> PyResult<()> {
        py.detach(|| self.finish(commit)).map_err(|e| py_error(py, e))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| match &self.transaction {
            Some(KvScope::Standalone(_)) => self.finish(false),
            Some(KvScope::Datalog(_)) => Ok(()),
            None => self.store.close().map(|_| ()),
        })
            .map_err(|e| py_error(py, e))?;
        Ok(())
    }

    #[pyo3(signature = (name, opts=None))]
    fn open_dbi(
        &self,
        py: Python<'_>,
        name: &str,
        opts: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let opts = opts.map(to_value).transpose()?.map(forms::options);
        py.detach(|| self.run(
            |store| store.open_dbi(name, opts.as_ref()),
            |_| Err(Error::unsupported_feature(
                "opening a DBI inside a transaction",
            )),
        ))
            .map_err(|e| py_error(py, e))?;
        Ok(())
    }

    fn list_dbis(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        py.detach(|| self.run(KvDatabase::list_dbis, |tx| tx.list_dbis()))
            .map_err(|e| py_error(py, e))
    }

    fn entries(&self, py: Python<'_>, dbi: &str) -> PyResult<u64> {
        py.detach(|| self.run(|store| store.entries(dbi), |tx| tx.entries(dbi)))
            .map_err(|e| py_error(py, e))
    }

    #[pyo3(signature = (txs, dbi=None, k_type=None, v_type=None))]
    fn transact(
        &self,
        py: Python<'_>,
        txs: &Bound<'_, PyAny>,
        dbi: Option<&str>,
        k_type: Option<&Bound<'_, PyAny>>,
        v_type: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let data = to_value(txs)?;
        let txs = forms::kv_txs(data, dbi.is_some()).map_err(invalid)?;
        let (kt, vt) = (kv_type_or_data(k_type)?, kv_type_or_data(v_type)?);
        let result = py
            .detach(|| self.run(
                |store| store.transact(dbi, &txs, &kt, &vt),
                |tx| tx.transact(dbi, &txs, &kt, &vt),
            ))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    #[pyo3(signature = (dbi, key, k_type=None, v_type=None, ignore_key=true))]
    fn get_value(
        &self,
        py: Python<'_>,
        dbi: &str,
        key: &Bound<'_, PyAny>,
        k_type: Option<&Bound<'_, PyAny>>,
        v_type: Option<&Bound<'_, PyAny>>,
        ignore_key: bool,
    ) -> PyResult<Py<PyAny>> {
        let key = to_value(key)?;
        let (kt, vt) = (kv_type_or_data(k_type)?, kv_type_or_data(v_type)?);
        let result = py
            .detach(|| self.run(
                |store| store.get_value(dbi, &key, &kt, &vt, ignore_key),
                |tx| tx.get_value(dbi, &key, &kt, &vt, ignore_key),
            ))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result.unwrap_or(Value::Nil))
    }

    #[pyo3(signature = (dbi, k_type=None, v_type=None, ignore_key=true))]
    fn prepare_get_value(
        &self,
        py: Python<'_>,
        dbi: &str,
        k_type: Option<&Bound<'_, PyAny>>,
        v_type: Option<&Bound<'_, PyAny>>,
        ignore_key: bool,
    ) -> PyResult<RemotePreparedRead> {
        let (kt, vt) = (kv_type_or_data(k_type)?, kv_type_or_data(v_type)?);
        let read = self
            .store
            .prepare_get_value(dbi, &kt, &vt, ignore_key)
            .map_err(|e| py_error(py, e))?;
        let transaction = self.transaction.as_ref().map(KvScope::borrow);
        if let Some(tx) = &transaction {
            py.detach(|| tx.run(|_| Ok(()))).map_err(|e| py_error(py, e))?;
        }
        Ok(RemotePreparedRead(Prepared::GetValue { read, transaction }))
    }
}

enum Prepared {
    Query {
        read: PreparedQuery,
        typed: bool,
        transaction: Option<Weak<TransactionSlot<Transaction>>>,
    },
    Pull {
        read: PreparedPull,
        transaction: Option<Weak<TransactionSlot<Transaction>>>,
    },
    GetValue {
        read: PreparedGetValue,
        transaction: Option<BorrowedKvScope>,
    },
}

#[pyclass(module = "datalevin._rust", frozen)]
struct RemotePreparedRead(Prepared);

#[pymethods]
impl RemotePreparedRead {
    fn execute(
        &self,
        py: Python<'_>,
        input: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let result = match &self.0 {
            Prepared::Query { read, typed, transaction } => {
                if input.cast::<PyList>().is_err()
                    && input.cast::<PyTuple>().is_err()
                {
                    return Err(PyTypeError::new_err(
                        "Prepared query input must be a list or tuple",
                    ));
                }
                let inputs = query_inputs(input, *typed)?;
                py.detach(|| match transaction {
                    Some(tx) => {
                        run_borrowed(tx, |tx| read.execute_in(tx, &inputs))
                    }
                    None => read.execute(&inputs),
                })
            }
            Prepared::Pull { read, transaction } => {
                let eid = forms::lookup_ref(to_value(input)?);
                py.detach(|| match transaction {
                    Some(tx) => {
                        run_borrowed(tx, |tx| read.execute_in(tx, &eid))
                    }
                    None => read.execute(&eid),
                })
            }
            Prepared::GetValue { read, transaction } => {
                let key = to_value(input)?;
                py.detach(|| match transaction {
                    Some(tx) => tx.run(|tx| read.execute_in(tx, &key)),
                    None => read.execute(&key),
                })
            }
        }
        .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }
}

/// Apply the binding's input rules, for arguments the Python layer
/// shapes itself.
#[pyfunction]
fn database_type(name: &str) -> PyResult<Py<PyAny>> {
    let value = forms::database_type(name).map_err(invalid)?;
    Python::attach(|py| to_keyword_object(py, &value))
}

/// A keyword `Value` as the binding's `Keyword` object, so it converts
/// back to a keyword when sent.
fn to_keyword_object(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    match value {
        Value::Keyword(k) => Ok(host(py)?.keyword.bind(py).call1((k.to_string(),))?.unbind()),
        other => to_python(py, other),
    }
}

#[pyfunction]
fn permission_target(
    py: Python<'_>,
    object: &str,
    target: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    let value = forms::permission_target(object, to_value(target)?);
    to_keyword_object(py, &value)
}

#[pyfunction]
fn read_edn(py: Python<'_>, text: &str) -> PyResult<Py<PyAny>> {
    let value = forms::read_edn(text).map_err(|e| PyValueError::new_err(e.to_string()))?;
    convert(py, &value, true)
}

#[pyfunction]
fn write_edn(value: &Bound<'_, PyAny>) -> PyResult<String> {
    Ok(forms::write_edn(&to_value(value)?))
}

#[pymodule]
fn _rust(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(read_edn, m)?)?;
    m.add_function(wrap_pyfunction!(write_edn, m)?)?;
    #[cfg(feature = "graal")]
    m.add_class::<service::Service>()?;
    m.add_class::<Snapshot>()?;
    m.add_class::<RemoteConnection>()?;
    m.add_class::<RemoteDatabase>()?;
    m.add_class::<RemoteKv>()?;
    m.add_class::<RemotePreparedRead>()?;
    m.add_class::<RemoteSubscription>()?;
    m.add_function(wrap_pyfunction!(database_type, m)?)?;
    m.add_function(wrap_pyfunction!(permission_target, m)?)?;
    Ok(())
}

use super::*;
use datalevin::{EmbeddedService, HostFn};

#[pyclass(module = "datalevin._rust", frozen)]
pub struct Service(Mutex<Option<Arc<EmbeddedService>>>);

impl Service {
    fn pin(&self) -> PyResult<Arc<EmbeddedService>> {
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err("Service is closed"))
    }
}

#[pymethods]
impl Service {
    #[new]
    #[pyo3(signature = (kind, opts, library=None, callback=None))]
    fn new(
        py: Python<'_>,
        kind: &str,
        opts: &Bound<'_, PyAny>,
        library: Option<String>,
        callback: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        let opts = forms::options(to_value(opts)?);
        let callback = callback.map(|f| {
            Arc::new(move |args: Value| {
                forms::invoke_host(args, |args| {
                    Python::try_attach(|py| -> PyResult<Value> {
                        let args = to_python(py, &args)?;
                        let reply = f.call1(py, (args,))?;
                        to_value(reply.bind(py))
                    })
                    .ok_or_else(|| "Python is shutting down".to_owned())?
                    .map_err(|error| error.to_string())
                })
            }) as Arc<HostFn>
        });
        let service = py
            .detach(|| {
                EmbeddedService::open(
                    library.as_deref(),
                    kind,
                    &opts,
                    callback,
                )
            })
            .map_err(|e| py_error(py, e))?;
        Ok(Self(Mutex::new(Some(Arc::new(service)))))
    }

    #[staticmethod]
    fn callback_view(py: Python<'_>, token: i64) -> PyResult<RemoteDatabase> {
        let (_, db) = Database::callback_view(token)
            .map_err(|e| py_error(py, e))?;
        Ok(RemoteDatabase { db, transaction: None })
    }

    fn id(&self) -> PyResult<i64> {
        Ok(self.pin()?.id())
    }

    fn call(
        &self,
        py: Python<'_>,
        op: &str,
        args: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let args = sequence(args)?;
        let service = self.pin()?;
        let result = py
            .detach(|| service.call(op, &args))
            .map_err(|e| py_error(py, e))?;
        to_python(py, &result)
    }

    fn close(&self, py: Python<'_>) {
        let service = self.0.lock().unwrap().take();
        py.detach(|| drop(service));
    }
}

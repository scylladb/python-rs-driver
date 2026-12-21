use pyo3::prelude::*;
use pyo3::types::{PySequence, PyString, PyTuple};
use scylla::client::client_routes::{ClientRoutesConfig, ClientRoutesProxy};

use crate::errors::config::DriverSessionConfigError;

/// One private endpoint connection, found by its connection ID in `system.client_routes`.
#[pyclass(module = "scylla.client_routes", frozen, name = "ClientRoutesProxy")]
pub(crate) struct PyClientRoutesProxy {
    inner: ClientRoutesProxy,
    connection_id: Py<PyString>,
    hostname: Option<Py<PyString>>,
}

#[pymethods]
impl PyClientRoutesProxy {
    #[new]
    #[pyo3(signature = (connection_id, hostname = None))]
    fn new(
        connection_id: Bound<'_, PyString>,
        hostname: Option<Bound<'_, PyString>>,
    ) -> PyResult<Self> {
        let mut inner =
            ClientRoutesProxy::new_with_connection_id(connection_id.to_str()?.to_owned());

        if let Some(hostname) = &hostname {
            inner = inner.with_overridden_hostname(hostname.to_str()?.to_owned());
        }

        Ok(Self {
            inner,
            connection_id: connection_id.unbind(),
            hostname: hostname.map(Bound::unbind),
        })
    }

    #[getter]
    fn connection_id(&self, py: Python<'_>) -> Py<PyString> {
        self.connection_id.clone_ref(py)
    }

    #[getter]
    fn hostname(&self, py: Python<'_>) -> Option<Py<PyString>> {
        self.hostname.as_ref().map(|h| h.clone_ref(py))
    }

    fn __repr__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        PyString::from_fmt(
            py,
            format_args!(
                "ClientRoutesProxy(connection_id={}, hostname={})",
                self.connection_id.bind(py).repr()?,
                self.hostname.as_ref().into_pyobject(py)?.repr()?,
            ),
        )
    }
}

/// The private endpoint connections that the driver routes its connections through.
#[pyclass(module = "scylla.client_routes", frozen, name = "ClientRoutesConfig")]
pub(crate) struct PyClientRoutesConfig {
    #[expect(
        dead_code,
        reason = "SessionBuilder.client_routes() reads it in the next commit"
    )]
    pub(crate) inner: ClientRoutesConfig,
    proxies: Py<PyTuple>,
}

#[pymethods]
impl PyClientRoutesConfig {
    #[new]
    fn new(proxies: Bound<'_, PySequence>) -> PyResult<Self> {
        let proxies = proxies.to_tuple()?;
        let rust_proxies = proxies
            .iter()
            .map(|proxy| Ok(proxy.cast::<PyClientRoutesProxy>()?.get().inner.clone()))
            .collect::<PyResult<Vec<_>>>()?;

        let inner = ClientRoutesConfig::new(rust_proxies)
            .map_err(|source| DriverSessionConfigError::InvalidClientRoutesConfig { source })?;

        Ok(Self {
            inner,
            proxies: proxies.unbind(),
        })
    }

    #[getter]
    fn proxies(&self, py: Python<'_>) -> Py<PyTuple> {
        self.proxies.clone_ref(py)
    }

    fn __repr__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        PyString::from_fmt(
            py,
            format_args!(
                "ClientRoutesConfig(proxies={})",
                self.proxies.bind(py).repr()?
            ),
        )
    }
}

#[pymodule]
pub(crate) fn client_routes(_py: Python<'_>, module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyClientRoutesProxy>()?;
    module.add_class::<PyClientRoutesConfig>()?;
    Ok(())
}

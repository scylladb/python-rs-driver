use std::convert::Infallible;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyTuple;
use scylla::client::session::Session;
use scylla::response::PagingState;
use uuid::Uuid;

use crate::RUNTIME;
use crate::adapters::Adapters;
use crate::batch::PyBatch;
use crate::cluster::state::PyClusterState;
use crate::core::results::PendingRequestResult;
use crate::core::session::{ExecutableStatement, PreparableStatement, SessionCore};
use crate::core::traces::{PendingQueryTrace, fetch_trace};
use crate::deserialize::row_factory::PyRowFactory;
use crate::errors::execution::{
    DriverExecuteError, DriverMetadataRefreshError, DriverPrepareError, DriverSchemaAgreementError,
    DriverTraceError, DriverUseKeyspaceError,
};
use crate::future::{DriverFuture, boxed_py_future};
use crate::policies::load_balancing::PyTargetPolicy;
use crate::results::PyPagingState;
use crate::serialize::value_list::PyValueList;
use crate::statement::PyPreparedStatement;
use crate::types::NoneValue;
use crate::utils::PyDuration;

/// Python-facing asynchronous session.
///
/// A thin facade over [`SessionCore`]: every method here converts its Python
/// arguments, hands the work to the core, and returns a [`DriverFuture`]
/// driving the resulting future on the tokio runtime.
#[pyclass(module = "scylla.session", name = "Session", frozen)]
pub(crate) struct PySession {
    pub(crate) core: SessionCore,
}

impl PySession {
    pub(crate) fn new(
        inner: Arc<Session>,
        default_row_factory: Option<PyRowFactory>,
        adapters: Arc<Adapters>,
    ) -> Result<Self, PyErr> {
        Ok(Self {
            core: SessionCore::new(inner, default_row_factory, adapters)?,
        })
    }
}

#[pymethods]
impl PySession {
    #[pyo3(signature = (keyspace, case_sensitive=false))]
    fn use_keyspace(
        &self,
        py: Python<'_>,
        keyspace: String,
        case_sensitive: bool,
    ) -> PyResult<DriverFuture<NoneValue, DriverUseKeyspaceError>> {
        let request = self.core.clone().use_keyspace(keyspace, case_sensitive);
        DriverFuture::spawn_on_tokio(py, boxed_py_future(request))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (statement, values=None, /, *, factory=None, paging_state=None, paged=true, target=None, trace=None))]
    fn execute(
        &self,
        py: Python<'_>,
        mut statement: ExecutableStatement,
        values: Option<PyValueList>,
        factory: Option<PyRowFactory>,
        paging_state: Option<Py<PyPagingState>>,
        paged: bool,
        target: Option<PyTargetPolicy>,
        trace: Option<bool>,
    ) -> PyResult<DriverFuture<PendingRequestResult, DriverExecuteError>> {
        // Why not accept PyValueList instead of Option<PyValueList>?
        // It would require us to use `Default::default` as default value in
        // `pyo3(signature = ...)`, and thus use `text_signature` as well
        // to keep signature usable for Python users. I think it is cleaner
        // to `unwrap_or_default()` here.
        let values = values.unwrap_or_default();
        let paging_state: Option<PagingState> =
            paging_state.map(|state| state.borrow(py).inner().clone());

        if let Some(target) = target {
            statement.set_target(target);
        }
        if let Some(trace) = trace {
            statement.set_tracing(trace);
        }

        let request = self
            .core
            .clone()
            .execute(statement, values, factory, paging_state, paged)?;

        DriverFuture::spawn_on_tokio(py, boxed_py_future(request))
    }

    fn prepare(
        &self,
        py: Python<'_>,
        statement: PreparableStatement,
    ) -> PyResult<DriverFuture<PyPreparedStatement, DriverPrepareError>> {
        DriverFuture::spawn_on_tokio(py, boxed_py_future(self.core.clone().prepare(statement)))
    }

    #[pyo3(signature = (batch, /, *,  factory=None, target=None, trace=None))]
    fn batch(
        &self,
        py: Python<'_>,
        batch: &Bound<'_, PyBatch>,
        factory: Option<PyRowFactory>,
        target: Option<PyTargetPolicy>,
        trace: Option<bool>,
    ) -> PyResult<DriverFuture<PendingRequestResult, DriverExecuteError>> {
        let mut batch = batch.get().snapshot(py);
        if let Some(target) = target {
            batch.set_target(target);
        }
        if let Some(trace) = trace {
            batch.set_tracing(trace);
        }

        DriverFuture::spawn_on_tokio(py, boxed_py_future(self.core.clone().batch(batch, factory)))
    }

    fn fetch_query_trace(
        &self,
        py: Python<'_>,
        trace_id: Uuid,
    ) -> PyResult<DriverFuture<PendingQueryTrace, DriverTraceError>> {
        DriverFuture::spawn_on_tokio(
            py,
            boxed_py_future(fetch_trace(Arc::clone(&self.core.inner), trace_id)),
        )
    }

    fn await_schema_agreement(
        &self,
        py: Python<'_>,
    ) -> PyResult<DriverFuture<Uuid, DriverSchemaAgreementError>> {
        DriverFuture::spawn_on_tokio(
            py,
            boxed_py_future(self.core.clone().await_schema_agreement()),
        )
    }

    fn check_schema_agreement(
        &self,
        py: Python<'_>,
    ) -> PyResult<DriverFuture<Option<Uuid>, DriverSchemaAgreementError>> {
        DriverFuture::spawn_on_tokio(
            py,
            boxed_py_future(self.core.clone().check_schema_agreement()),
        )
    }

    fn refresh_metadata(
        &self,
        py: Python<'_>,
    ) -> PyResult<DriverFuture<NoneValue, DriverMetadataRefreshError>> {
        DriverFuture::spawn_on_tokio(py, boxed_py_future(self.core.clone().refresh_metadata()))
    }

    #[pyo3(signature = (timeout=None))]
    fn close(
        &self,
        py: Python<'_>,
        timeout: Option<PyDuration>,
    ) -> PyResult<DriverFuture<bool, Infallible>> {
        let timeout = timeout.map(|PyDuration(timeout)| timeout);
        DriverFuture::spawn_on_tokio(py, boxed_py_future(self.core.clone().close(timeout)))
    }

    fn terminate(&self, py: Python<'_>) -> PyResult<DriverFuture<NoneValue, Infallible>> {
        DriverFuture::spawn_on_tokio(py, boxed_py_future(self.core.clone().terminate()))
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<DriverFuture<Py<Self>, Infallible>> {
        DriverFuture::ready(py, Ok(slf))
    }

    /// Resolves to `None`, so that an exception raised in the block propagates.
    #[pyo3(signature = (*_args))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        _args: &Bound<'_, PyTuple>,
    ) -> PyResult<DriverFuture<NoneValue, Infallible>> {
        let close = self.core.clone().close(None);
        DriverFuture::spawn_on_tokio(
            py,
            boxed_py_future(async { close.await.map(|_graceful| NoneValue) }),
        )
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (*_args))]
    fn __exit__(&self, py: Python<'_>, _args: &Bound<'_, PyTuple>) {
        let Ok(_) = RUNTIME.block_on(py, self.core.clone().close(None));
    }

    #[getter]
    fn get_cluster_state(&self, py: Python<'_>) -> PyResult<Py<PyClusterState>> {
        self.core.cluster_state(py)
    }

    #[getter]
    fn get_session_id(&self, py: Python<'_>) -> Py<PyAny> {
        self.core.session_id(py)
    }
}

#[pymodule]
pub(crate) fn session(_py: Python<'_>, module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PySession>()?;

    Ok(())
}

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::prelude::*;
use pyo3::sync::MutexExt;
use pyo3::types::PyString;
use scylla::client::execution_profile::ExecutionProfileHandle;
use scylla::client::session::Session;
use scylla::response::query_result::QueryResult;
use scylla::response::{PagingState, PagingStateResponse};
use scylla::statement::batch::BatchStatement;
use scylla::statement::prepared::PreparedStatement;
use scylla::statement::unprepared::Statement;
use scylla::statement::{Consistency, SerialConsistency};
use scylla_cql_core::serialize::row::SerializedValues;
use uuid::Uuid;

use crate::adapters::Adapters;
use crate::batch::BatchState;
use crate::cluster::state::PyClusterState;
use crate::core::results::{Pager, PendingRequestResult};
use crate::core::traces::TraceLog;
use crate::deserialize::row_factory::PyRowFactory;
use crate::deserialize::rows::RowReader;
use crate::errors::execution::{
    DriverExecuteError, DriverMetadataRefreshError, DriverPrepareError, DriverSchemaAgreementError,
    DriverStatementConversionError, DriverUseKeyspaceError,
};
use crate::policies::load_balancing::PyTargetPolicy;
use crate::serialize::value_list::{BoundBatchValues, BoundValues, BoundValuesRef, PyValueList};
use crate::statement::{
    PyPreparedStatement, PyStatement, PyStatementSettings, StatementClass, StatementOptions,
};
use crate::types::NoneValue;
use crate::{RUNTIME, TaskExecutionMode};

/// Helper performing the core logic of executing queries.
#[derive(Clone)]
pub(crate) struct SessionCore {
    pub(crate) inner: Arc<Session>,
    /// Cached Python snapshot of the cluster state. Shared by every facade
    /// wrapping this core, so one underlying session has exactly one cache.
    cluster_state: Arc<Mutex<Py<PyClusterState>>>,
    /// The session id as a Python `uuid.UUID`. The session id does not change.
    /// Thus, the core makes the object once, and each read returns the same object.
    session_id: Arc<Py<PyAny>>,
    /// Row factory of the default execution profile, taken at connect time.
    default_row_factory: Option<PyRowFactory>,
    /// Adapters for values of user types, frozen at connect time.
    adapters: Arc<Adapters>,
}

impl SessionCore {
    pub(crate) fn new(
        inner: Arc<Session>,
        default_row_factory: Option<PyRowFactory>,
        adapters: Arc<Adapters>,
    ) -> Result<Self, PyErr> {
        let (cluster_state, session_id) = Python::attach(|py| -> PyResult<_> {
            let cluster_state = Py::new(
                py,
                PyClusterState::new(inner.get_cluster_state(), Arc::clone(&adapters))?,
            )?;
            let session_id = inner.session_id().into_pyobject(py)?.unbind();
            Ok((cluster_state, session_id))
        })?;
        Ok(Self {
            cluster_state: Arc::new(Mutex::new(cluster_state)),
            session_id: Arc::new(session_id),
            inner,
            default_row_factory,
            adapters,
        })
    }

    /// Returns the session id as a Python `uuid.UUID`. Each call returns the same object.
    pub(crate) fn session_id(&self, py: Python<'_>) -> Py<PyAny> {
        self.session_id.clone_ref(py)
    }
}

impl SessionCore {
    pub(crate) async fn use_keyspace(
        self,
        keyspace: String,
        case_sensitive: bool,
    ) -> Result<NoneValue, DriverUseKeyspaceError> {
        self.inner
            .use_keyspace(keyspace, case_sensitive)
            .await
            .map(|()| NoneValue)
            .map_err(DriverUseKeyspaceError::from)
    }

    /// Picks the row factory for one request, in order of priority:
    /// - the `factory` argument to `execute` or `batch`,
    /// - what the statement or batch asks for (its own, else its execution
    ///   profile's),
    /// - the session's default profile,
    /// - the built-in namedtuple factory.
    fn choose_row_factory(
        &self,
        explicit: Option<PyRowFactory>,
        statement: Option<PyRowFactory>,
    ) -> PyRowFactory {
        explicit
            .or(statement)
            .or_else(|| self.default_row_factory.clone())
            .unwrap_or(PyRowFactory::NamedTuple)
    }

    /// The reader for one request: its row factory and the session's adapters.
    fn row_reader(
        &self,
        explicit: Option<PyRowFactory>,
        statement: Option<PyRowFactory>,
    ) -> RowReader {
        RowReader::new(
            self.choose_row_factory(explicit, statement),
            Arc::clone(&self.adapters),
        )
    }

    /// Executes `statement`, returning the future that performs the request.
    pub(crate) fn execute(
        self,
        statement: ExecutableStatement,
        values: PyValueList,
        explicit_factory: Option<PyRowFactory>,
        paging_state: Option<PagingState>,
        paged: bool,
    ) -> Result<
        impl Future<Output = Result<PendingRequestResult, DriverExecuteError>> + Send + 'static,
        DriverExecuteError,
    > {
        let (kind, statement_factory) = statement.into_parts();
        let reader = self.row_reader(explicit_factory, statement_factory);

        let request = if paged {
            ExecutionParams::Paged {
                statement: Arc::new(BoundStatement::new(kind, values, &self.adapters)?),
                paging_state: paging_state.unwrap_or_else(PagingState::start),
            }
        } else {
            if paging_state.is_some() {
                return Err(DriverExecuteError::paging_state_must_be_none_for_unpaged_execution());
            }

            ExecutionParams::Unpaged {
                statement: BoundStatement::new(kind, values, &self.adapters)?,
            }
        };

        Ok(async move {
            match request {
                ExecutionParams::Unpaged { statement } => {
                    self.execute_unpaged(statement, reader).await
                }
                ExecutionParams::Paged {
                    statement,
                    paging_state,
                } => self.execute_paged(statement, paging_state, reader).await,
            }
        })
    }

    pub(crate) fn prepare(
        self,
        statement: PreparableStatement,
    ) -> impl Future<Output = Result<PyPreparedStatement, DriverPrepareError>> + Send + 'static
    {
        let PreparableStatement(StatementOptions {
            inner,
            is_serial_consistency_set,
            is_page_size_set,
            settings,
        }) = statement;

        async move {
            match self.inner.prepare(inner).await {
                Ok(prepared) => Ok(PyPreparedStatement::new(StatementOptions {
                    is_page_size_set,
                    ..StatementOptions::new(prepared, is_serial_consistency_set, settings)
                })),
                Err(err) => Err(DriverPrepareError::from(err)),
            }
        }
    }

    pub(crate) fn batch(
        self,
        batch: BatchState,
        explicit_factory: Option<PyRowFactory>,
    ) -> impl Future<Output = Result<PendingRequestResult, DriverExecuteError>> + Send + 'static
    {
        let reader = self.row_reader(explicit_factory, batch.options.settings.row_factory());

        async move {
            // The driver serializes the values in this future, so they borrow its copy of the core.
            let values = BoundBatchValues::new(batch.values, &self.adapters);
            let result = self
                .inner
                .batch(&batch.options.inner, values)
                .await
                .map_err(DriverExecuteError::rust_driver_execution_error)?;

            let traces = TraceLog::new(result.tracing_id());
            Ok(PendingRequestResult::new(
                result,
                Pager::unpaged(self.inner, traces),
                reader,
            ))
        }
    }

    pub(crate) async fn await_schema_agreement(self) -> Result<Uuid, DriverSchemaAgreementError> {
        self.inner
            .await_schema_agreement()
            .await
            .map_err(DriverSchemaAgreementError::rust_driver_schema_agreement_error)
    }

    pub(crate) async fn check_schema_agreement(
        self,
    ) -> Result<Option<Uuid>, DriverSchemaAgreementError> {
        self.inner
            .check_schema_agreement()
            .await
            .map_err(DriverSchemaAgreementError::rust_driver_schema_agreement_error)
    }

    pub(crate) async fn refresh_metadata(self) -> Result<NoneValue, DriverMetadataRefreshError> {
        self.inner
            .refresh_metadata()
            .await
            .map(|()| NoneValue)
            .map_err(DriverMetadataRefreshError::rust_driver_metadata_error)
    }

    /// Shuts the session down gracefully. With `timeout`, forces the shutdown
    /// when it expires.
    ///
    /// Returns `false` if the shutdown was forced.
    pub(crate) async fn close(self, timeout: Option<Duration>) -> Result<bool, Infallible> {
        let Some(timeout) = timeout else {
            self.inner.shutdown().await;
            return Ok(true);
        };

        Ok(self.inner.shutdown_timeout(timeout).await)
    }

    /// Shuts the session down at once. The requests in flight fail.
    pub(crate) async fn terminate(self) -> Result<NoneValue, Infallible> {
        self.inner.shutdown_forced().await;
        Ok(NoneValue)
    }

    /// Returns the cached Python cluster state snapshot, refreshing it first if
    /// the Rust driver has since replaced its own.
    pub(crate) fn cluster_state(&self, py: Python<'_>) -> PyResult<Py<PyClusterState>> {
        // PyClusterState holds `Arc<ClusterState>` preventing Rust driver from replacing
        // inner Rust `Session`'s `ClusterState` with a new object in the same memory.
        //
        // This means by comparing current Rust `Session` `ClusterState` pointer
        // and `PyClusterState`'s internal `ClusterState` pointer
        // we can determine if the `PyClusterState`'s snapshot is stale
        // and needs to be replaced with a fresh snapshot.
        let mut py_cluster_state = self.cluster_state.lock_py_attached(py).unwrap();
        let rust_current_cluster_state = self.inner.get_cluster_state();
        let python_snapshot_cluster_state = &py_cluster_state.get().inner;
        if !Arc::ptr_eq(&rust_current_cluster_state, python_snapshot_cluster_state) {
            *py_cluster_state = Py::new(
                py,
                PyClusterState::new(self.inner.get_cluster_state(), Arc::clone(&self.adapters))?,
            )?;
        }

        Ok(py_cluster_state.clone_ref(py))
    }

    async fn execute_unpaged(
        self,
        statement: BoundStatement,
        reader: RowReader,
    ) -> Result<PendingRequestResult, DriverExecuteError> {
        let result = match statement {
            BoundStatement::Prepared(p, serialized_values) => self
                .inner
                .execute_unstable(&p, &serialized_values, false, PagingState::start())
                .await
                .map(|(result, _paging_response)| result)
                .map_err(DriverExecuteError::rust_driver_execution_error),
            BoundStatement::Unprepared(q, values) => self
                .inner
                .query_unpaged(q, values)
                .await
                .map_err(DriverExecuteError::rust_driver_execution_error),
        }?;

        let traces = TraceLog::new(result.tracing_id());
        Ok(PendingRequestResult::new(
            result,
            Pager::unpaged(self.inner, traces),
            reader,
        ))
    }

    async fn execute_paged(
        self,
        statement: Arc<BoundStatement>,
        paging_state: PagingState,
        reader: RowReader,
    ) -> Result<PendingRequestResult, DriverExecuteError> {
        // Already on the runtime, as `Session.execute` spawns its future there.
        let (result, paging_response) = fetch_page(
            Arc::clone(&self.inner),
            paging_state,
            Arc::clone(&statement),
            TaskExecutionMode::Inline,
        )
        .await?;

        let traces = TraceLog::new(result.tracing_id());
        Ok(PendingRequestResult::new(
            result,
            Pager::paged(paging_response, self.inner, statement, traces),
            reader,
        ))
    }
}

/// Requests one page of `statement`, running it where `mode` says.
pub(crate) async fn fetch_page(
    session: Arc<Session>,
    paging_state: PagingState,
    statement: Arc<BoundStatement>,
    mode: TaskExecutionMode,
) -> Result<(QueryResult, PagingStateResponse), DriverExecuteError> {
    let page = async move {
        match &*statement {
            BoundStatement::Prepared(p, serialized_values) => session
                .execute_unstable(p, serialized_values, true, paging_state)
                .await
                .map_err(DriverExecuteError::rust_driver_execution_error),
            BoundStatement::Unprepared(q, values) => session
                .query_single_page(q.clone(), values, paging_state)
                .await
                .map_err(DriverExecuteError::rust_driver_execution_error),
        }
    };

    match mode {
        TaskExecutionMode::SpawnOnRuntime => RUNTIME.spawn(page).await?,
        TaskExecutionMode::Inline => page.await,
    }
}

/// A request with everything the future needs already gathered: values
/// serialized and paging mode decided, all while the calling thread still
/// holds the GIL.
enum ExecutionParams {
    Unpaged {
        statement: BoundStatement,
    },
    Paged {
        statement: Arc<BoundStatement>,
        paging_state: PagingState,
    },
}

/// A [`StatementKind`] with its bind values already serialized.
///
/// Serialization needs the GIL  and is pure CPU work,
/// so it is done up front on the calling thread
pub(crate) enum BoundStatement {
    Prepared(PreparedStatement, SerializedValues),
    Unprepared(Statement, BoundValues),
}

impl BoundStatement {
    pub(crate) fn new(
        statement: StatementKind,
        values: PyValueList,
        adapters: &Arc<Adapters>,
    ) -> Result<Self, DriverExecuteError> {
        Ok(match statement {
            StatementKind::Prepared(p) => {
                let serialized_values = p
                    .serialize_values_unstable(&BoundValuesRef::new(&values, adapters))
                    .map_err(DriverExecuteError::serialization_failed)?;
                BoundStatement::Prepared(p, serialized_values)
            }
            // The driver serializes these values in the request future, again for each page, so
            // they keep their own clone of the adapters.
            StatementKind::Unprepared(q) => {
                BoundStatement::Unprepared(q, BoundValues::new(values, Arc::clone(adapters)))
            }
        })
    }
}

/// A statement ready to run: the Rust statement, plus the row factory it asks
/// for.
#[derive(Clone)]
pub(crate) struct ExecutableStatement {
    kind: StatementKind,
    /// What the statement asks for: its own row factory, else its execution
    /// profile's. `None` when it asks for neither.
    row_factory: Option<PyRowFactory>,
    /// The Rust driver cannot tell an explicit page size from its default. The
    /// legacy session applies its own default only to a statement without one.
    is_page_size_set: bool,
    /// The Rust driver cannot tell an explicit "no serial consistency" from unset.
    is_serial_consistency_set: bool,
}

#[derive(Clone)]
pub(crate) enum StatementKind {
    Prepared(PreparedStatement),
    Unprepared(Statement),
}

impl StatementKind {
    /// Pins this statement to a single target for one execution.
    pub(crate) fn set_target(&mut self, target: PyTargetPolicy) {
        let policy = target.into_inner();
        match self {
            Self::Prepared(prepared) => prepared.set_load_balancing_policy(Some(policy)),
            Self::Unprepared(statement) => statement.set_load_balancing_policy(Some(policy)),
        }
    }

    /// Turns tracing on or off for one execution.
    pub(crate) fn set_tracing(&mut self, should_trace: bool) {
        match self {
            Self::Prepared(prepared) => prepared.set_tracing(should_trace),
            Self::Unprepared(statement) => statement.set_tracing(should_trace),
        }
    }

    pub(crate) fn set_request_timeout(&mut self, timeout: Duration) {
        match self {
            Self::Prepared(prepared) => prepared.set_request_timeout(Some(timeout)),
            Self::Unprepared(statement) => statement.set_request_timeout(Some(timeout)),
        }
    }

    pub(crate) fn set_page_size(&mut self, page_size: i32) {
        match self {
            Self::Prepared(prepared) => prepared.set_page_size(page_size),
            Self::Unprepared(statement) => statement.set_page_size(page_size),
        }
    }

    pub(crate) fn set_execution_profile_handle(&mut self, handle: ExecutionProfileHandle) {
        match self {
            Self::Prepared(prepared) => prepared.set_execution_profile_handle(Some(handle)),
            Self::Unprepared(statement) => statement.set_execution_profile_handle(Some(handle)),
        }
    }

    pub(crate) fn set_consistency(&mut self, consistency: Consistency) {
        match self {
            Self::Prepared(prepared) => prepared.set_consistency(consistency),
            Self::Unprepared(statement) => statement.set_consistency(consistency),
        }
    }

    pub(crate) fn set_serial_consistency(&mut self, serial: Option<SerialConsistency>) {
        match self {
            Self::Prepared(prepared) => prepared.set_serial_consistency(serial),
            Self::Unprepared(statement) => statement.set_serial_consistency(serial),
        }
    }

    /// The statement's own timeout; `None` defers to its execution profile.
    pub(crate) fn request_timeout(&self) -> Option<Duration> {
        match self {
            Self::Prepared(prepared) => prepared.get_request_timeout(),
            Self::Unprepared(statement) => statement.get_request_timeout(),
        }
    }

    /// The statement's own consistency; `None` defers to its execution profile.
    pub(crate) fn consistency(&self) -> Option<Consistency> {
        match self {
            Self::Prepared(prepared) => prepared.get_consistency(),
            Self::Unprepared(statement) => statement.get_consistency(),
        }
    }

    /// The statement's own execution profile; `None` defers to the session's default.
    pub(crate) fn execution_profile_handle(&self) -> Option<&ExecutionProfileHandle> {
        match self {
            Self::Prepared(prepared) => prepared.get_execution_profile_handle(),
            Self::Unprepared(statement) => statement.get_execution_profile_handle(),
        }
    }
}

/// Per-execution overrides of the statement's own settings.
impl ExecutableStatement {
    pub(crate) fn set_target(&mut self, target: PyTargetPolicy) {
        self.kind.set_target(target);
    }

    pub(crate) fn set_tracing(&mut self, should_trace: bool) {
        self.kind.set_tracing(should_trace);
    }

    pub(crate) fn into_parts(self) -> (StatementKind, Option<PyRowFactory>) {
        (self.kind, self.row_factory)
    }

    pub(crate) fn set_request_timeout(&mut self, timeout: Duration) {
        self.kind.set_request_timeout(timeout);
    }

    pub(crate) fn set_page_size(&mut self, page_size: i32) {
        self.kind.set_page_size(page_size);
    }

    pub(crate) fn set_execution_profile_handle(&mut self, handle: ExecutionProfileHandle) {
        self.kind.set_execution_profile_handle(handle);
    }

    pub(crate) fn set_consistency(&mut self, consistency: Consistency) {
        self.kind.set_consistency(consistency);
    }

    pub(crate) fn set_serial_consistency(&mut self, serial: Option<SerialConsistency>) {
        self.kind.set_serial_consistency(serial);
        self.is_serial_consistency_set = true;
    }

    pub(crate) fn request_timeout(&self) -> Option<Duration> {
        self.kind.request_timeout()
    }

    pub(crate) fn consistency(&self) -> Option<Consistency> {
        self.kind.consistency()
    }

    pub(crate) fn execution_profile_handle(&self) -> Option<&ExecutionProfileHandle> {
        self.kind.execution_profile_handle()
    }

    /// Whether the statement sets its own page size.
    pub(crate) fn is_page_size_set(&self) -> bool {
        self.is_page_size_set
    }

    /// Whether the statement sets its own serial consistency, `None` included.
    pub(crate) fn is_serial_consistency_set(&self) -> bool {
        self.is_serial_consistency_set
    }
}

impl<'py> FromPyObject<'_, 'py> for ExecutableStatement {
    type Error = DriverStatementConversionError;

    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> Result<Self, Self::Error> {
        if let Ok(prepared) = obj.cast::<PyPreparedStatement>() {
            return Ok(prepared
                .get()
                .with_options(obj.py(), |o| ExecutableStatement {
                    kind: StatementKind::Prepared(o.inner.clone()),
                    row_factory: o.settings.row_factory(),
                    is_page_size_set: o.is_page_size_set,
                    is_serial_consistency_set: o.is_serial_consistency_set,
                }));
        }

        if let Ok(text) = obj.cast::<PyString>() {
            let text = text
                .to_str()
                .map_err(DriverStatementConversionError::statement_string_conversion_failed)?;
            return Ok(ExecutableStatement {
                kind: StatementKind::Unprepared(text.into()),
                row_factory: None,
                is_page_size_set: false,
                is_serial_consistency_set: false,
            });
        }

        if let Ok(statement) = obj.cast::<PyStatement>() {
            return Ok(statement
                .get()
                .with_options(obj.py(), |o| ExecutableStatement {
                    kind: StatementKind::Unprepared(o.inner.clone()),
                    row_factory: o.settings.row_factory(),
                    is_page_size_set: o.is_page_size_set,
                    is_serial_consistency_set: o.is_serial_consistency_set,
                }));
        }

        Err(DriverStatementConversionError::invalid_statement_type(obj))
    }
}

/// The input to `Session.prepare`: a query string or a `Statement`.
pub(crate) struct PreparableStatement(StatementOptions<Statement>);

impl<'py> FromPyObject<'_, 'py> for PreparableStatement {
    type Error = DriverStatementConversionError;

    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> Result<Self, Self::Error> {
        if obj.cast::<PyPreparedStatement>().is_ok() {
            return Err(DriverStatementConversionError::cannot_prepare_prepared_statement());
        }

        if let Ok(text) = obj.cast::<PyString>() {
            let text = text
                .to_str()
                .map_err(DriverStatementConversionError::statement_string_conversion_failed)?;
            return Ok(PreparableStatement(StatementOptions::new(
                text.into(),
                false,
                PyStatementSettings::default(),
            )));
        }

        if let Ok(statement) = obj.cast::<PyStatement>() {
            return Ok(PreparableStatement(
                statement.get().with_options(obj.py(), |o| o.clone()),
            ));
        }

        Err(DriverStatementConversionError::invalid_statement_type(obj))
    }
}

impl From<ExecutableStatement> for BatchStatement {
    fn from(s: ExecutableStatement) -> Self {
        match s.into_parts().0 {
            StatementKind::Prepared(p) => BatchStatement::PreparedStatement(p),
            StatementKind::Unprepared(q) => BatchStatement::Query(q),
        }
    }
}

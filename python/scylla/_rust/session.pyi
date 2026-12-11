import uuid
from datetime import timedelta
from typing import Any, Self

from scylla.cluster import ClusterState, Node
from scylla.future import DriverFuture
from scylla.results import PagingState, RequestResult, RowFactoryLike
from scylla.routing import Target
from scylla.statement import Batch, PreparedStatement, Statement
from scylla.tracing import QueryTrace

class Session:
    """
    Represents a CQL session, which can be used to communicate with the database.

    Use the session as a context manager to close it when the block exits.

    Examples
    --------
    >>> async with await SessionBuilder().contact_points(nodes).connect() as session:
    ...     await session.execute("SELECT * FROM ks.tab")
    """

    async def __aenter__(self) -> Self: ...
    async def __aexit__(self, *args: object) -> None:
        """Await :meth:`close`. An exception raised in the ``async with`` block propagates."""

    def __enter__(self) -> Self: ...
    def __exit__(self, *args: object) -> None:
        """Block until :meth:`close` completes. An exception raised in the ``with`` block propagates."""

    @property
    def cluster_state(self) -> ClusterState:
        """
        Access information about the cluster topology or schema through ClusterState object.
        """

    @property
    def session_id(self) -> uuid.UUID:
        """
        The identifier of this session.

        Each connection of the session sends this UUID in the `SESSION_ID` option of the
        STARTUP message. The server shows it in `system.clients.client_options`. Log this
        value to find the rows of the session in `system.clients`.

        The driver makes the identifier when it creates the session. The identifier does
        not change.
        """

    def use_keyspace(self, keyspace: str, case_sensitive: bool = False) -> DriverFuture[None]:
        """
        Sends `USE <keyspace>` request on all connections.
        This allows to write `SELECT * FROM table` instead of `SELECT * FROM keyspace.table`

        When the call succeeds, all connections of the session use the new keyspace.
        Requests that run during the call can use the new keyspace or the previous one.
        The driver runs one call at a time. If two calls run concurrently,
        either keyspace can be the result.

        A connection that fails to switch to the new keyspace is closed.
        Thus, if the call fails on all connections, the session cannot execute requests:
        the connections that the driver opens in their place cannot switch to a keyspace
        that does not exist. A call with a keyspace that exists makes the session recover.
        The recovery is not immediate. It occurs when the driver opens new connections.

        While the session has no connections, the call sends no `USE` request.
        Thus, the call succeeds even for a keyspace that does not exist.

        Note that even failed `use_keyspace` can change currently used keyspace - the request is sent on all connections and
        can overwrite previously used keyspace.

        Raises
        ------
        UseKeyspaceError
            If the keyspace name is invalid or the server switched to a different keyspace.
        RequestFailedError
            If the request failed, e.g. `InvalidRequest` for a keyspace that doesn't exist.
        OperationTimedOut
            If the request timed out.

        Warnings
        --------
        A keyspace switch can make a prepared statement unusable.
        The server uses the current keyspace to calculate the ID of a prepared statement.
        The driver can prepare a statement again at any time, for example after a node restarts.
        After a keyspace switch, the new ID can be different from the old one.
        Then, an execution of the statement can raise `RepreparedIdChanged`.
        To fix this, prepare the statement again.

        - Do not use a prepared statement without an explicit keyspace,
          for example `SELECT col FROM table`, if you prepared it
          while the session used a different keyspace.
        - ScyllaDB always uses the current keyspace to calculate the ID.
          This is also true for a statement with an explicit keyspace,
          for example `SELECT col FROM ks.table`. Thus, with ScyllaDB, do not use
          any prepared statement that you prepared while the session used a different keyspace.
          One solution is to set the keyspace once, with `SessionBuilder.use_keyspace`,
          and not to change it.
        """

    def prepare(self, statement: Statement | str) -> DriverFuture[PreparedStatement]:
        """
        Prepare a statement for repeated execution.

        Parameters
        ----------
        statement : Statement | str
            The statement to prepare.

        Returns
        -------
        DriverFuture[PreparedStatement]
            A future resolving to a prepared statement ready for execution with parameters.
        """

    def execute(
        self,
        statement: PreparedStatement | Statement | str,
        values: Any | None = None,
        /,
        *,
        factory: RowFactoryLike | None = None,
        paging_state: PagingState | None = None,
        paged: bool = True,
        target: Target | Node | uuid.UUID | None = None,
        trace: bool | None = None,
    ) -> DriverFuture[RequestResult]:
        """
        Execute a query and return results.

        Parameters
        ----------
        statement : PreparedStatement | Statement | str
            The statement to execute.
        values : Any | None, optional
            Query parameters to bind to the statement. Default is None.
        factory : RowFactoryLike | None, optional
            Row factory used to construct row objects, or a bare callable used
            directly as the row builder. When None, falls back to the statement's
            row factory, then its execution profile's, then the session's default
            execution profile's, and finally NamedTupleRowFactory().
        paging_state : PagingState | None, optional
            Paging state to resume from a previous query. Default is None.
        paged : bool, optional
            Enable automatic paging if True. Otherwise, all rows come in a single result frame,
            which is **strongly discouraged** for large (over thousands of rows) responses,
            and acceptable for responses containing few or no rows.
            Default is True.
        target : Target | Node | uuid.UUID | None, optional
            Pin this request to a single node, and optionally to a single shard on
            that node. A bare node means "this node, any shard"; see
            `scylla.routing.Target` for the node and shard semantics. Default is None,
            meaning the request is routed by the applicable load balancing policy.

            Pinning is the most specific setting there is: it replaces the load
            balancing policy set on the statement, which in turn replaces the one set
            on the execution profile. It does not narrow that policy's plan - it
            discards it, token awareness included.

            A pinned request has nowhere to fall back to, so it either reaches the
            given target or fails.
        trace : bool | None, optional
            If `True`, the server traces this execution. If `False`, the server
            does not trace it. If `None`, the `tracing` attribute of the statement
            decides. Default is None. The tracing ids are in
            `RequestResult.trace_ids` and `Page.trace_id`.

        Returns
        -------
        DriverFuture[RequestResult]
            A future resolving to query results with paging support.
        """

    def batch(
        self,
        batch: Batch,
        /,
        *,
        factory: RowFactoryLike | None = None,
        target: Target | Node | uuid.UUID | None = None,
        trace: bool | None = None,
    ) -> DriverFuture[RequestResult]:
        """
        Execute a batch statement, which can contain many `Statement` and `PreparedStatement` objects.

        Parameters
        ----------
        batch : ~scylla.statement.Batch
            The batch of statements and their values to execute.
        factory : RowFactoryLike | None, optional
            Row factory used to construct row objects, or a bare callable used
            directly as the row builder. When None, falls back to the batch's
            row factory, then its execution profile's, then the session's default
            execution profile's, and finally NamedTupleRowFactory().
        target : Target | Node | uuid.UUID | None, optional
            Pin this request to a single node, and optionally to a single shard on
            that node. A bare node means "this node, any shard"; see
            `scylla.routing.Target` for the node and shard semantics. Default is None,
            meaning the request is routed by the applicable load balancing policy.

            Pinning is the most specific setting there is: it replaces the load
            balancing policy set on the statement, which in turn replaces the one set
            on the execution profile. It does not narrow that policy's plan - it
            discards it, token awareness included.

            A pinned request has nowhere to fall back to, so it either reaches the
            given target or fails.
        trace : bool | None, optional
            If `True`, the server traces this execution. If `False`, the server
            does not trace it. If `None`, the `tracing` attribute of the batch
            decides. Default is None.

        Returns
        -------
        DriverFuture[RequestResult]
            A future resolving to the batch result.
            For non-LWT batches, the result does not contain rows.
            For LWT batches, the result contains rows with a boolean `[applied]` column.
            In each returned row, columns other than `[applied]` contain either the current
            values of that row (if the condition was not met) or `None` values (if it was met).
        """

    def fetch_query_trace(self, trace_id: uuid.UUID) -> DriverFuture[QueryTrace]:
        """
        Fetches the trace of the request with this tracing id.

        The server writes a trace some time after it sends the response. Thus the
        driver tries again until the trace is available. `SessionBuilder` sets the
        number of attempts, the interval between them, and their consistency level.

        Raises
        ------
        TraceUnavailable
            If the trace is not available after all attempts.
        ExecutionError
            If a query to the trace tables failed. The class is the same as for `execute`.
            If the driver cannot read the trace rows, the class is `ResponseParseError`.
        """

    def await_schema_agreement(self) -> DriverFuture[uuid.UUID]:
        """
        Wait until all nodes in the cluster agree on the current schema version.

        This is useful after performing schema-altering operations to ensure that all nodes
        have updated their schema before proceeding with operations that depend on the new schema.

        Returns
        -------
        DriverFuture[uuid.UUID]
            A future resolving to the agreed schema version as a UUID object.

        Raises
        ------
        SchemaAgreementTimeout
            If the nodes did not agree before the schema agreement timeout.
        RequiredHostAbsent
            If a host required for schema agreement is not in the connection pool.
        ConnectionPoolError
            If the driver could not get a connection to a node.
        RequestFailedError
            If a schema version request failed or the driver could not read its response.
        """

    def check_schema_agreement(self) -> DriverFuture[uuid.UUID | None]:
        """
        Check if all nodes in the cluster agree on the current schema version.

        Unlike `await_schema_agreement`, this method does not wait for agreement to be reached,
        but instead returns the current state immediately.

        Returns
        -------
        DriverFuture[uuid.UUID | None]
            A future resolving to the agreed schema version if all nodes agree, None otherwise.

        Raises
        ------
        RequiredHostAbsent
            If a host required for schema agreement is not in the connection pool.
        ConnectionPoolError
            If the driver could not get a connection to a node.
        RequestFailedError
            If a schema version request failed or the driver could not read its response.
        """

    def close(self, timeout: timedelta | float | None = None) -> DriverFuture[bool]:
        """
        Close the session gracefully.

        The steps are:

        1. The session rejects new requests. They raise `SessionClosed`.
        2. The session waits until the requests in flight complete.
        3. The session closes all its connections.

        When the future resolves, all connections of the session are closed.
        You cannot open the session again. You can call this method more than once.

        If you cancel the future, the session continues to reject new requests,
        but some connections can stay open. To close them, call `close` again.

        When `timeout` expires, the requests still in flight fail, and the future
        resolves to `False`.
        """

    def terminate(self) -> DriverFuture[None]:
        """
        Close the session at once, and do not wait for the requests in flight.

        The session rejects new requests and closes all its connections.
        The requests in flight fail, for example with `BrokenConnection`.
        They can fail after the future resolves.

        When the future resolves, all connections of the session are closed.
        You can call this method during a `close`, and after it.
        """

    def refresh_metadata(self) -> DriverFuture[None]:
        """
        Fetch the current nodes and schema of the cluster and update `cluster_state`.

        Normally this is not necessary. The driver finds metadata changes in the
        cluster automatically. Use this method to see a change immediately, for
        example after a topology change.

        Raises
        ------
        MetadataError
            If a system table could not be read or returned invalid data.
        ConnectionPoolError
            If the driver could not get a connection to a node.
        RequestFailedError
            If a metadata request failed.
        """

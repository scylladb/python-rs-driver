from collections.abc import Callable, Iterable, Iterator
from datetime import timedelta
from typing import Any, Self
from uuid import UUID

from scylla._rust.types import UnsetType
from scylla.cluster import ClusterState, Node
from scylla.cql_types import CqlColumnType
from scylla.results import ColumnSpec, PagingState, RowFactoryLike
from scylla.routing import Target
from scylla.session import ExecutionProfile
from scylla.statement import Batch, Consistency, PreparedStatement, SerialConsistency, Statement

class LegacySession:
    """
    The legacy (``cassandra-driver`` compatible) session: blocking ``execute()``
    and ``prepare()``, ``execute_async()`` returning a :class:`ResponseFuture`.

    Created with ``SessionBuilder.connect_legacy()``.

    As in the legacy driver, session defaults and execution profiles do not mix.
    A session built with ``SessionBuilder.execution_profile()`` raises
    ``ValueError`` when a session default (``row_factory``, ``default_timeout``,
    ``default_consistency_level``, ``default_serial_consistency_level``) is set. After one of them is set, the
    ``execution_profile`` argument raises ``ValueError``.
    """

    def execute(
        self,
        query: PreparedStatement | Statement | Batch | str,
        parameters: Any | None = None,
        timeout: timedelta | float | None | UnsetType = ...,
        trace: bool | None = None,
        custom_payload: None = None,
        execution_profile: ExecutionProfile | None = None,
        paging_state: PagingState | bytes | None = None,
        host: Target | Node | UUID | None = None,
        execute_as: None = None,
    ) -> ResultSet:
        """
        Execute ``query`` and block for its :class:`ResultSet`.

        ``timeout`` defaults to the execution profile's; ``None`` disables it.
        ``trace`` overrides the ``tracing`` attribute of the statement; ``None`` keeps it.
        ``host`` pins the request to one node (and optionally shard).
        ``custom_payload`` and ``execute_as`` raise ``NotImplementedError`` when given.
        """

    def execute_async(
        self,
        query: PreparedStatement | Statement | Batch | str,
        parameters: Any | None = None,
        trace: bool | None = None,
        custom_payload: None = None,
        timeout: timedelta | float | None | UnsetType = ...,
        execution_profile: ExecutionProfile | None = None,
        paging_state: PagingState | bytes | None = None,
        host: Target | Node | UUID | None = None,
        execute_as: None = None,
    ) -> ResponseFuture:
        """Execute ``query`` and return the :class:`ResponseFuture` delivering its result."""

    def prepare(
        self,
        query: Statement | str,
        custom_payload: None = None,
        keyspace: None = None,
    ) -> PreparedStatement:
        """Prepare ``query``, blocking until the server answers."""

    def wait_for_schema_agreement(self, wait_time: None = None, scope: None = None) -> bool:
        """
        Block until every reachable node reports the same schema version.

        Returns ``False`` if the nodes do not agree within the session's schema
        agreement timeout. ``wait_time`` and ``scope`` raise
        ``NotImplementedError`` when given.
        """

    def set_keyspace(self, keyspace: str) -> None:
        """
        Set the keyspace of every connection, blocking until done. Case-sensitive.

        A connection that fails to switch to the new keyspace is closed.
        Thus, a call that fails on all connections leaves the session unable to
        execute requests. A call with a keyspace that exists makes the session recover.
        For the details and for a warning about prepared statements,
        see :meth:`scylla.session.Session.use_keyspace`.
        """

    def shutdown(self) -> None:
        """
        Shut the session down, and block until all its connections are closed.

        After this call, new requests fail with `SessionClosed`.
        The requests in flight complete before the connections close.
        """

    def __enter__(self) -> Self: ...
    def __exit__(self, *args: object) -> None:
        """Call :meth:`shutdown`. An exception raised in the ``with`` block propagates."""

    @property
    def is_shutdown(self) -> bool: ...
    @property
    def keyspace(self) -> str | None:
        """The keyspace in use, if any."""

    @property
    def cluster(self) -> ClusterState:
        """
        A snapshot of the cluster state. Unlike the legacy driver, this is a
        :class:`~scylla.cluster.ClusterState`, not a ``Cluster``.

        The snapshot does not change when the cluster changes. To see the
        changes, read this property again.
        """

    @property
    def session_id(self) -> UUID:
        """
        The identifier of this session, as in :attr:`scylla.session.Session.session_id`.

        Each connection of the session sends this UUID in the ``SESSION_ID`` option of the
        STARTUP message. The server shows it in ``system.clients.client_options``.

        Unlike the legacy driver, you cannot set this property.
        """

    @property
    def row_factory(self) -> RowFactoryLike | None:
        """Row factory of requests that do not set one; ``None`` for the driver default."""

    @row_factory.setter
    def row_factory(self, row_factory: RowFactoryLike | None) -> None: ...
    @property
    def default_fetch_size(self) -> int | None:
        """
        Page size of requests whose statement sets none: the driver default until
        set, ``None`` once paging was disabled for them.
        """

    @default_fetch_size.setter
    def default_fetch_size(self, fetch_size: int | None) -> None:
        """
        A positive page size, or ``None`` to run such requests unpaged, as the
        legacy driver did. Raises ``ValueError`` otherwise.
        """

    @property
    def default_timeout(self) -> float | None:
        """
        Timeout in seconds of a request given none whose statement has none of its
        own: the one set here, else the default execution profile's. ``None`` for
        no timeout.
        """

    @default_timeout.setter
    def default_timeout(self, timeout: timedelta | float | None | UnsetType) -> None:
        """Seconds, ``None`` for no timeout, or ``UNSET`` to fall back to the default profile's."""

    @property
    def default_consistency_level(self) -> Consistency:
        """
        Consistency of a request whose statement sets none: the one set here, else
        the default execution profile's.
        """

    @default_consistency_level.setter
    def default_consistency_level(self, consistency: Consistency | UnsetType) -> None:
        """A consistency, or ``UNSET`` to fall back to the default profile's."""

    @property
    def default_serial_consistency_level(self) -> SerialConsistency | None:
        """
        Serial consistency of a request whose statement sets none: the one set here,
        else the default execution profile's. ``None`` for no serial consistency.
        """

    @default_serial_consistency_level.setter
    def default_serial_consistency_level(self, serial: SerialConsistency | None | UnsetType) -> None:
        """A serial consistency, ``None`` for none, or ``UNSET`` to fall back to the default profile's."""

    def get_execution_profile(self, name: Any) -> ExecutionProfile:
        """Not implemented yet; raises ``NotImplementedError``."""

    def execution_profile_clone_update(self, ep: Any, **kwargs: Any) -> ExecutionProfile:
        """Not implemented yet; raises ``NotImplementedError``."""

class QueryExhausted(Exception):
    """
    Raised by `ResponseFuture.start_fetching_next_page()` when there are no more pages.
    """

class ResponseFuture:
    """
    A request in flight, delivering its result synchronously via :meth:`result`
    or asynchronously via callbacks. Returned by ``LegacySession.execute_async()``.

    Callbacks receive the rows of one page (a list, or ``None`` for a result
    without rows) and persist across pages: after
    :meth:`start_fetching_next_page` they fire again for the next page.
    """

    def result(self) -> ResultSet:
        """Block until the request settles; return its :class:`ResultSet` or raise."""

    def add_callback(self, callback: Callable[..., Any], *args: Any, **kwargs: Any) -> ResponseFuture:
        """
        Register ``callback(rows, *args, **kwargs)`` to run when a page arrives.
        Runs immediately if one already has. Returns ``self``.
        """

    def add_errback(self, errback: Callable[..., Any], *args: Any, **kwargs: Any) -> ResponseFuture:
        """
        Register ``errback(exception, *args, **kwargs)`` to run when a request fails.
        Runs immediately if one already has. Returns ``self``.
        """

    def add_callbacks(
        self,
        callback: Callable[..., Any],
        errback: Callable[..., Any],
        callback_args: Iterable[Any] | None = None,
        callback_kwargs: dict[str, Any] | None = None,
        errback_args: Iterable[Any] | None = None,
        errback_kwargs: dict[str, Any] | None = None,
    ) -> None:
        """:meth:`add_callback` and :meth:`add_errback` in one call."""

    def clear_callbacks(self) -> None: ...
    def start_fetching_next_page(self) -> None:
        """
        Start fetching the next page; callbacks fire again when it arrives.
        Raises ``QueryExhausted`` if there is none.
        """

    @property
    def has_more_pages(self) -> bool:
        """Whether the last page received says more follow."""

    @property
    def paging_state(self) -> PagingState | None: ...
    @property
    def columns(self) -> tuple[ColumnSpec, ...] | None:
        """Specifications of the result columns, ``None`` until a page with rows arrived."""

    @property
    def column_names(self) -> list[str] | None: ...
    @property
    def column_types(self) -> list[CqlColumnType] | None:
        """CQL types of the result columns, ``None`` until a page with rows arrived."""

    @property
    def warnings(self) -> list[str] | None:
        """
        Warnings the server attached to the last page, ``None`` if it sent none.
        Raises until the request settled.
        """

    @property
    def custom_payload(self) -> None:
        """Not supported; raises ``NotImplementedError``."""

    @property
    def query(self) -> Any:
        """The statement being executed."""

    @property
    def timeout(self) -> float | None:
        """Client-side timeout of the request in seconds, ``None`` for no timeout."""

    @property
    def row_factory(self) -> RowFactoryLike | None: ...
    @property
    def coordinator_host(self) -> Any:
        """Not supported; raises ``NotImplementedError``."""

    @property
    def attempted_hosts(self) -> list[Any]:
        """Not supported; raises ``NotImplementedError``."""

    @property
    def is_schema_agreed(self) -> bool:
        """Not supported; raises ``NotImplementedError``."""

    def get_query_trace_ids(self) -> list[UUID]:
        """Tracing id of every page received so far, if tracing was enabled."""

    def get_query_trace(self, max_wait: float | None = None, query_cl: Any = None) -> Any:
        """Not implemented yet; raises ``NotImplementedError``."""

    def get_all_query_traces(self, max_wait_per: float | None = None, query_cl: Any = None) -> Any:
        """Not implemented yet; raises ``NotImplementedError``."""

class ResultSet:
    """
    Rows of a request, iterated page by page with further pages fetched
    transparently. Handed out by :meth:`ResponseFuture.result`; not constructible.

    ``==`` and indexing materialize every remaining row first.
    """

    def __iter__(self) -> Iterator[Any]: ...
    def __next__(self) -> Any: ...
    def __getitem__(self, index: Any) -> Any: ...
    def __eq__(self, other: object) -> bool: ...
    def __bool__(self) -> bool: ...
    def one(self) -> Any | None:
        """The first row of the current page, ``None`` if it is empty."""

    def all(self) -> list[Any]:
        """Every remaining row as a list; ``list(result_set)``."""

    def fetch_next_page(self) -> None:
        """
        Fetch the next page synchronously into ``current_rows``; not needed when
        iterating. If iteration has started, it continues from the new page's
        first row.
        """

    @property
    def has_more_pages(self) -> bool: ...
    @property
    def current_rows(self) -> list[Any]:
        """Rows of the current page. Empty does not mean exhausted; see ``has_more_pages``."""

    @property
    def paging_state(self) -> PagingState | None: ...
    @property
    def column_names(self) -> list[str] | None: ...
    @property
    def column_types(self) -> list[CqlColumnType] | None: ...
    @property
    def was_applied(self) -> bool:
        """For an LWT result, whether the transaction was applied."""

    def get_query_trace(self, max_wait_sec: float | None = None) -> Any:
        """Not implemented yet; raises ``NotImplementedError``."""

    def get_all_query_traces(self, max_wait_sec_per: float | None = None) -> Any:
        """Not implemented yet; raises ``NotImplementedError``."""

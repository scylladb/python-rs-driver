import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any, final

from scylla.future import DriverFuture
from scylla.results import ColumnSpec, RowBuilder
from scylla.tracing import QueryTrace

class RowFactory:
    """
    Base class of all row factories.

    To make a custom factory, subclass `RowFactory` and override `prepare`.
    `prepare` receives the column metadata of a page and returns the callable
    that builds every row of that page. Work that depends only on the columns
    - a namedtuple class, a name lookup table, validation of a target type -
    is therefore done once per request, not once per row. `prepare` runs
    again only when the columns of a page differ from the columns of the
    previous page of the same request, for example after a schema change.

    Wherever a factory is accepted, a bare callable is accepted too. The
    driver uses it as the builder directly and skips the `prepare` step.

    The built-in factories are subclasses of `RowFactory`, so a custom
    factory can delegate to one of them.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None: ...
    def prepare(self, columns: tuple[ColumnSpec, ...]) -> RowBuilder:
        """
        Return the builder for rows with these columns.

        Raises
        ------
        NotImplementedError
            If a subclass does not override this method.
        """

@final
class NamedTupleRowFactory(RowFactory):
    """
    Builds every row as a `collections.namedtuple`. This is the default.

    Field names come from the column names, with characters that cannot appear
    in a Python identifier stripped or replaced. A column whose name is still
    unusable is renamed after its position. If two columns get the same name,
    `_` is added to the later name until it is unique.
    """

    def __init__(self) -> None: ...
    def prepare(self, columns: tuple[ColumnSpec, ...]) -> RowBuilder:
        """The builder the driver uses for rows with these columns."""

@final
class DictRowFactory(RowFactory):
    """
    Builds every row as a `dict` mapping column names to values, in column order.
    """

    def __init__(self) -> None: ...
    def prepare(self, columns: tuple[ColumnSpec, ...]) -> RowBuilder:
        """The builder the driver uses for rows with these columns."""

@final
class TupleRowFactory(RowFactory):
    """
    Builds every row as a plain `tuple` of values, in column order.
    """

    def __init__(self) -> None: ...
    def prepare(self, columns: tuple[ColumnSpec, ...]) -> RowBuilder:
        """The builder the driver uses for rows with these columns."""

@final
class ClassRowFactory(RowFactory):
    """
    Builds every row as `cls(**columns)`, passing each column as a keyword
    argument named after it, so values are matched to `cls` by name and the
    order of columns in the query does not matter.

    `cls` must be callable. A query whose columns do not match what `cls`
    accepts raises on the first row, with the `TypeError` raised by `cls`.
    """

    def __init__(self, cls: Callable[..., Any]) -> None: ...
    @property
    def cls(self) -> Callable[..., Any]:
        """The target this factory builds."""
    def prepare(self, columns: tuple[ColumnSpec, ...]) -> RowBuilder:
        """The builder the driver uses for rows with these columns."""

class SinglePageIterator:
    """
    Iterates over rows in a single page of query results.

    Yields rows materialized by the request's row factory.
    Does not fetch additional pages - use AsyncRowsIterator for automatic paging.
    """

    def __iter__(self) -> SinglePageIterator: ...
    def __next__(self) -> Any: ...

class PagingState:
    """
    Represents paging state for paged queries.

    Used to continue a query from where the previous page ended.
    Can be passed to execute() to resume paging from a specific position.
    """

    def __init__(self) -> None:
        """
        Creates a new paging state starting from the first page.
        """
    def as_bytes(self) -> bytes | None:
        """
        Returns the inner representation of `PagingState` as bytes.

        Use this to store paging state for a longer time, and later restore it
        using `from_bytes()`. Returns `None` if this represents the start state
        (no previous page).

        Returns
        -------
        bytes | None
            Raw paging state bytes, or `None` for the start state.
        """

    @staticmethod
    def from_bytes(raw_bytes: bytes) -> PagingState:
        """
        Creates `PagingState` from raw bytes.

        Use this to restore paging state after longer time, having previously
        stored it using `as_bytes()`.

        Parameters
        ----------
        raw_bytes : bytes
            Raw paging state bytes previously obtained from `as_bytes()`.

        Returns
        -------
        PagingState
            A new `PagingState` restored from the raw bytes.
        """

    def __eq__(self, other: object) -> bool: ...

class Page:
    """
    A single page of a query result.

    Immutable: iterating it yields only this page's rows and never fetches
    another page, and `fetch_next_page()` returns a new `Page`.
    """

    def __iter__(self) -> SinglePageIterator: ...
    @property
    def paging_state(self) -> PagingState | None:
        """
        Paging state that resumes the query after this page, or `None` if this
        is the last page.
        """

    @property
    def has_more_pages(self) -> bool:
        """
        `True` if there is a page after this one.
        """

    @property
    def columns(self) -> tuple[ColumnSpec, ...]:
        """
        Specifications of the columns of this page.

        Empty for a result that carries no rows, such as an ``INSERT``.
        """

    @property
    def warnings(self) -> tuple[str, ...]:
        """
        Warnings the server sent with this page. Empty if there are none.
        """

    def fetch_next_page(self) -> DriverFuture[Page | None]:
        """
        Fetches the page after this one.

        Returns
        -------
        DriverFuture[Page | None]
            A future resolving to the next page, or `None` if this is the last page.
        """

    @property
    def trace_id(self) -> uuid.UUID | None:
        """
        The tracing id of the request that fetched this page.

        `None` if the request was not traced.
        """

    def fetch_query_trace(self) -> DriverFuture[QueryTrace | None]:
        """
        Fetches the trace of the request that fetched this page.

        Resolves to `None` if the request was not traced.

        Raises
        ------
        TraceUnavailable
            If the trace is not available yet.
        ExecutionError
            If a query to the trace tables failed. The class is the same as for `execute`.
            If the driver cannot read the trace rows, the class is `ResponseParseError`.
        """

class RequestResult:
    """
    Result of a whole query, across all of its pages.

    Returned only by `execute()` and `batch()`, so it always starts at the
    query's first page (or at the `paging_state` passed to `execute()`).
    Every way of consuming it starts from that page.
    """

    def __aiter__(self) -> AsyncRowsIterator:
        """
        Iterates over every row of the result, fetching pages as needed.
        """

    def first_row(self) -> DriverFuture[Any | None]:
        """
        Returns a future resolving to the first row of the result.

        Fetches further pages as needed when the leading pages are empty.

        Returns
        -------
        DriverFuture[Any | None]
            A future resolving to the first row, or None if the result has no rows.
        """

    def all(self) -> DriverFuture[list[Any]]:
        """
        Return a future resolving to all rows of the result as a list.

        This method eagerly fetches all pages and materializes the entire
        result in memory. It should be used with care for large queries.
        """

    @property
    def first_page(self) -> Page:
        """
        The first page of the result, already fetched by `execute()`.
        """

    def pages(self) -> AsyncPagesIterator:
        """
        Iterates over the pages of the result, starting with `first_page`.
        """

    @property
    def first_page_columns(self) -> tuple[ColumnSpec, ...]:
        """
        Specifications of the columns of the first page.

        Empty for a result that carries no rows, such as an ``INSERT``.
        """

    @property
    def first_page_warnings(self) -> tuple[str, ...]:
        """
        Warnings the server sent with the first page. Empty if there are none.
        """

    @property
    def trace_ids(self) -> list[uuid.UUID]:
        """
        The tracing ids of all traced requests made for this result.

        The ids are in the order in which the responses arrived. The list starts
        with the id of the first page. Each page that a read of this result
        fetches adds its id. This includes `all()`, `first_row()`, `async for`,
        `pages()` and `Page.fetch_next_page()`. If a later read fetches the same
        page again, that request adds a new id.

        The list is empty if the requests were not traced.
        """

    def fetch_first_page_query_trace(self) -> DriverFuture[QueryTrace | None]:
        """
        Fetches the trace of the request that fetched the first page.

        Resolves to `None` if the request was not traced.

        Raises
        ------
        TraceUnavailable
            If the trace is not available yet.
        ExecutionError
            If a query to the trace tables failed. The class is the same as for `execute`.
            If the driver cannot read the trace rows, the class is `ResponseParseError`.
        """

    def fetch_all_query_traces(self) -> DriverFuture[list[QueryTrace]]:
        """
        Fetches the traces of all ids in `trace_ids`, in the same order.

        Raises
        ------
        TraceUnavailable
            If one of the traces is not available yet.
        ExecutionError
            If a query to the trace tables failed. The class is the same as for `execute`.
            If the driver cannot read the trace rows, the class is `ResponseParseError`.
        """

class AsyncRowsIterator(AsyncIterator[Any]):
    """
    Async iterator over rows with automatic paging.

    Transparently fetches subsequent pages as iteration progresses.
    When the current page is exhausted, automatically retrieves the next page.
    """

    def __aiter__(self) -> AsyncRowsIterator: ...
    def __anext__(self) -> DriverFuture[Any]: ...

class AsyncPagesIterator(AsyncIterator[Page]):
    """
    Async iterator over the pages of a result, starting with the first page.
    """

    def __aiter__(self) -> AsyncPagesIterator: ...
    def __anext__(self) -> DriverFuture[Page]: ...

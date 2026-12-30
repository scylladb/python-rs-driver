"""Session construction shared by the test suite.

Every test that talks to a cluster goes through here, so the connection
details, the row factory and the adapters the assertions expect live in one
place.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from helpers.ddl import ddl
from scylla.adapters import Adapters
from scylla.cql_types import CqlUserDefinedType
from scylla.results import DictRowFactory
from scylla.session import ExecutionProfile, Session, SessionBuilder

CONTACT_POINTS = [("127.0.0.2", 9042)]


def suite_adapters() -> Adapters:
    """Adapters that read every user defined type as a `dict`.

    The suite asserts on dict-shaped UDT values, as it does on dict rows.
    Tests that need their own adapters start from these.
    """
    adapters = Adapters()
    adapters.register_reader(CqlUserDefinedType, dict)
    return adapters


def session_builder() -> SessionBuilder:
    """A builder pointed at the test cluster, yielding `dict` rows and UDTs.

    The suite asserts on dict-shaped rows, so the default execution profile
    carries `DictRowFactory` rather than the driver's namedtuple default. For
    the same reason, user defined types are read as `dict`. Tests needing
    further configuration chain onto the returned builder.
    """
    return (
        SessionBuilder()
        .contact_points(CONTACT_POINTS)
        .execution_profile(ExecutionProfile(row_factory=DictRowFactory()))
        .adapters(suite_adapters())
    )


async def connect() -> Session:
    """Connects to the test cluster with the suite's default configuration."""
    return await session_builder().connect()


@asynccontextmanager
async def keyspace_session(
    keyspace: str,
    builder: SessionBuilder | None = None,
    *,
    tablets: bool = True,
) -> AsyncGenerator[Session, None]:
    """A session that uses a new keyspace. On exit, drops the keyspace and closes the session.

    `builder` defaults to `session_builder()`.
    """
    session = await (builder or session_builder()).connect()
    async with session:
        tablets_option = "" if tablets else " AND tablets = {'enabled': false}"
        await ddl(
            session,
            f"""
                CREATE KEYSPACE IF NOT EXISTS {keyspace}
                WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}
                {tablets_option};
            """,
        )
        try:
            await session.use_keyspace(keyspace)

            yield session
        finally:
            await ddl(session, f"DROP KEYSPACE IF EXISTS {keyspace}")

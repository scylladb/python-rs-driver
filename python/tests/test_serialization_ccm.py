from collections.abc import AsyncGenerator, Generator
from typing import Any

import pytest
import pytest_asyncio
from helpers.ccm import (  # pyright: ignore[reportMissingTypeStubs]
    create_scylla_cluster,
    get_contact_points,
    start_cluster,
    stop_and_remove_cluster,
)
from helpers.ddl import ddl
from scylla.errors import WrongNumberOfValues
from scylla.session import Session, SessionBuilder


@pytest.fixture(scope="module")
def duplicate_names_contact_points() -> Generator[list[tuple[str, int]], Any, None]:
    # With this option off, Scylla sends one column for each bind marker, also when names repeat (as Cassandra does).
    cluster = create_scylla_cluster(
        name="duplicate_bind_names",
        scylla_version="release:6.2.2",
        nodes=1,
        ipprefix="127.0.3.",
        config={
            "cql_duplicate_bind_variable_names_refer_to_same_variable": False,
        },
    )

    try:
        start_cluster(cluster)
        yield get_contact_points(cluster)
    finally:
        stop_and_remove_cluster(cluster)


@pytest_asyncio.fixture(scope="module")
async def duplicate_names_session(
    duplicate_names_contact_points: list[tuple[str, int]],
) -> AsyncGenerator[Session, None]:
    session = await SessionBuilder().contact_points(duplicate_names_contact_points).connect()

    await ddl(
        session,
        """
            CREATE KEYSPACE IF NOT EXISTS testks
            WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1};
        """,
    )
    await session.use_keyspace("testks")
    await ddl(session, "CREATE TABLE IF NOT EXISTS duplicate_names (id int PRIMARY KEY, col int);")

    yield session


@pytest.mark.asyncio
@pytest.mark.requires_ccm
@pytest.mark.xfail(strict=True, reason="#43: a dict must have one value for each distinct bind marker name")
async def test_dict_binds_one_value_to_repeated_bind_marker(duplicate_names_session: Session):
    await duplicate_names_session.execute("INSERT INTO duplicate_names (id, col) VALUES (:x, :x)", {"x": 7})

    result = await duplicate_names_session.execute("SELECT id, col FROM duplicate_names WHERE id = 7")
    row = await result.first_row()

    assert row is not None
    assert tuple(row) == (7, 7)


@pytest.mark.asyncio
@pytest.mark.requires_ccm
@pytest.mark.xfail(strict=True, reason="#43: a dict must have one value for each distinct bind marker name")
async def test_dict_with_repeated_bind_marker_rejects_unused_key(duplicate_names_session: Session):
    with pytest.raises(WrongNumberOfValues):
        await duplicate_names_session.execute(
            "INSERT INTO duplicate_names (id, col) VALUES (:x, :x)",
            {"x": 7, "unused": 8},
        )

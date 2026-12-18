"""
adapters.py

How to write and read values of your own types.

  1) Writer adapters - convert your type into a value the driver can write
  2) `__cql_value__` - the same, defined on the class itself
  3) UDT classes - write and read a user defined type as objects of your class
  4) Readers - convert each value of a CQL type that the driver reads
"""

import asyncio
import os
from dataclasses import dataclass
from decimal import Decimal

from scylla.adapters import Adapters
from scylla.cql_types import CqlColumnType, CqlDecimalType, CqlIntType, CqlListType
from scylla.session import Session, SessionBuilder


# ----------------------------
# Your own types
# ----------------------------
@dataclass
class Money:
    amount: Decimal
    currency: str


@dataclass
class Celsius:
    degrees: float

    def __cql_value__(self, cql_type: CqlColumnType) -> float:
        return self.degrees


# `frozen=True` makes the objects hashable, so they can be set elements and map keys.
# WARNING: the driver does not check the annotations against the UDT field types.
@dataclass(frozen=True)
class Address:
    street: str
    zip: int


def money_writer(money: Money, cql_type: CqlColumnType) -> object:
    """Write only the amount to a decimal column, and the amount with the currency to a text column."""
    if isinstance(cql_type, CqlDecimalType):
        return money.amount
    return f"{money.amount} {money.currency}"


# ----------------------------
# DB setup
# ----------------------------
async def setup_schema(session: Session) -> None:
    await session.execute(
        """
        CREATE KEYSPACE IF NOT EXISTS examples_ks
        WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1};
        """
    )
    await session.use_keyspace("examples_ks")

    await session.execute("CREATE TYPE IF NOT EXISTS address (street text, zip int);")
    await session.execute(
        """
        CREATE TABLE IF NOT EXISTS shops (
            id int PRIMARY KEY,
            price decimal,
            price_label text,
            temperature double,
            address frozen<address>,
            branches set<frozen<address>>,
            ratings list<int>
        );
        """
    )


# ----------------------------
# 1) Writer adapters
# ----------------------------
async def example_writer(session: Session) -> None:
    print("\n=== 1) Writer adapters ===")
    price = Money(Decimal("9.99"), "EUR")

    # The same Money object goes to a decimal column and to a text column.
    await session.execute("INSERT INTO shops (id, price, price_label) VALUES (?, ?, ?)", (1, price, price))

    row = await (await session.execute("SELECT price, price_label FROM shops WHERE id = 1")).first_row()
    print(row)


# ----------------------------
# 2) __cql_value__
# ----------------------------
async def example_cql_value(session: Session) -> None:
    print("\n=== 2) __cql_value__ ===")
    await session.execute("INSERT INTO shops (id, temperature) VALUES (?, ?)", (2, Celsius(21.5)))

    row = await (await session.execute("SELECT temperature FROM shops WHERE id = 2")).first_row()
    print(row)


# ----------------------------
# 3) UDT classes
# ----------------------------
async def example_udt(session: Session) -> None:
    print("\n=== 3) UDT classes ===")
    main = Address("Main St", 12345)
    branches = {Address("Side St", 11111), Address("Back St", 22222)}

    # The class also applies inside collections.
    await session.execute("INSERT INTO shops (id, address, branches) VALUES (?, ?, ?)", (3, main, branches))

    row = await (await session.execute("SELECT address, branches FROM shops WHERE id = 3")).first_row()
    print(row)
    assert row is not None
    assert row.address == main
    assert row.branches == branches


# ----------------------------
# 4) Readers
# ----------------------------
async def example_reader(session: Session) -> None:
    print("\n=== 4) Readers ===")
    await session.execute("INSERT INTO shops (id, ratings) VALUES (?, ?)", (4, [5, 4, 5]))

    # The reader for list<int> returns a tuple. The int elements are not changed.
    row = await (await session.execute("SELECT ratings FROM shops WHERE id = 4")).first_row()
    print(row)
    assert row is not None
    assert row.ratings == (5, 4, 5)


# ----------------------------
# Main
# ----------------------------
async def main() -> None:
    uri = os.getenv("SCYLLA_URI", "127.0.0.2:9042")
    host, port_str = uri.split(":")

    adapters = Adapters()
    adapters.register_writer(Money, money_writer)
    adapters.register_udt("examples_ks", "address", Address)
    adapters.register_reader(CqlListType[CqlIntType], tuple)

    # The session copies the adapters when it connects.
    session = await SessionBuilder().contact_points((host, int(port_str))).adapters(adapters).connect()

    await setup_schema(session)
    await example_writer(session)
    await example_cql_value(session)
    await example_udt(session)
    await example_reader(session)


if __name__ == "__main__":
    asyncio.run(main())

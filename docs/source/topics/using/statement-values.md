# Statement values

Statement text is constant, while values may change between executions. Values can be passed separately from the statement text using bound parameters.

Values can be provided as:

- a list,
- a tuple,
- a mapping,
- or omitted when the statement does not need any values.

Bound parameters should be used instead of building queries by concatenating strings. This keeps the query easier to read and avoids problems such as invalid escaping or injection vulnerabilities as well as improves routing and performance of requests.

```python
await session.execute(
    "INSERT INTO users (id, name, age) VALUES (?, ?, ?)",
    (user_id, "Alice", 30),
)
```

## Passing values

Use a tuple or list when the statement contains positional bind markers, written as `?`.

Each `?` in the statement is filled with the matching value from the provided sequence, in order. The sequence may be a tuple:

```python
await session.execute(
    "INSERT INTO users (id, name, age) VALUES (?, ?, ?)",
    (user_id, "Alice", 30),
)
```

or a list:

```python
await session.execute(
    "INSERT INTO users (id, name, age) VALUES (?, ?, ?)",
    [user_id, "Alice", 30],
)
```

Values may also be passed as a mapping, such as a dictionary. When a mapping is used, dictionary keys are matched by name. The order of keys does not matter:

```python
await session.execute(
    "INSERT INTO users (id, name, age) VALUES (:user_id, :user_name, :user_age)",
    {
        "user_id": user_id,
        "user_name": "Alice",
        "user_age": 30,
    },
)

await session.execute(
    "INSERT INTO users (id, name, age) VALUES (?, ?, ?)",
    {
        "age": 30,
        "name": "Alice",
        "id": user_id,
    },
)
```

For a single positional value, remember to pass a one-element tuple or list:

```python
await session.execute(
    "SELECT * FROM users WHERE id = ?",
    (user_id,),
)
```

If the statement does not contain any bind markers, values can be omitted:

```python
await session.execute("SELECT * FROM users")
```

## Prepared and unprepared statements

Prepared statements and statement objects accept values in the same way as plain query strings.

```python
prepared = await session.prepare("INSERT INTO users (id, name, age) VALUES (?, ?, ?)")

await session.execute(
    prepared,
    (user_id, "Alice", 30),
)
```

## Type conversion

Python values are converted to the CQL types expected by the database schema.

For the full mapping of supported CQL and Python types, see [Data Types](../data-types.md).

## Values of your own types

The driver cannot write an object of a type that it does not know, such as a `Money` class or an `Enum`. An adapter converts such an object into a value that the driver can write. Register the adapters on `scylla.adapters.Adapters` and give them to the session builder:

```python
from scylla.adapters import Adapters
from scylla.cql_types import CqlTextType


def money(value: Money, cql_type):
    if isinstance(cql_type, CqlTextType):
        return f"{value.amount} {value.currency}"
    return value.amount


adapters = Adapters()
adapters.register_writer(Money, money)
adapters.register_writer(Address, lambda address, cql_type: dataclasses.asdict(address))

session = await SessionBuilder().contact_points(["127.0.0.1"]).adapters(adapters).connect()

await session.execute(
    "INSERT INTO orders (id, price, address) VALUES (?, ?, ?)",
    (order_id, Money(Decimal("9.99"), "EUR"), Address("Main St", 12345)),
)
```

The driver calls an adapter with the value and the CQL type of the column, so one adapter can write a type in different ways for different columns. The rules are:

- The driver calls an adapter only for a value that it cannot write. An adapter cannot change how the driver writes a type that it accepts, such as `int` or `str`.
- If a type has no adapter, the driver uses the adapter of its nearest base class.
- The driver does not adapt the result of an adapter again. The result must be a value that the driver can write to the column. If the result is a collection, the driver adapts its elements.
- The adapters also apply to `session.cluster_state.compute_token()`. The cluster state that a load balancing policy gets has no adapters. A policy gets the token of the statement from the driver, so it does not need to compute tokens.
- Adapters also apply to the elements of collections, tuples, vectors and user defined types.
- The session copies the adapters when it connects. Changes after the connection have no effect on that session.
- The driver can call an adapter more than once for the same value, for example when it sends a request again. An adapter must only return the converted value. Do not make it depend on side effects, such as generating an ID or counting calls.

A class of your own can also define a `__cql_value__` method. It works like an adapter, but you do not need to register it:

```python
class Celsius:
    def __init__(self, degrees: float):
        self.degrees = degrees

    def __cql_value__(self, cql_type):
        return self.degrees


await session.execute("INSERT INTO readings (id, temperature) VALUES (?, ?)", (1, Celsius(21.5)))
```

If a type has both, the adapter takes precedence. So you can change how the driver writes a class from a library that defines `__cql_value__`.

### User defined types

By default, the driver reads a user defined type as a namedtuple of its fields, named after the type, so `row.address.street` works. Use `_asdict()` to get a `dict`. If a field name is not a valid Python identifier, the namedtuple uses a changed name, and the driver logs a warning.

Register a class for a user defined type, and the driver writes and reads values of that type as objects of the class:

```python
@dataclass
class Address:
    street: str
    zip: int


adapters = Adapters()
adapters.register_udt("shop", "address", Address)

session = await SessionBuilder().contact_points(["127.0.0.1"]).adapters(adapters).connect()

await session.execute("INSERT INTO shop.users (id, address) VALUES (?, ?)", (1, Address("Main St", 12345)))
```

The driver gets the fields from the type in the schema and matches them by name:

- To write a value, the driver reads one attribute for each field. A missing attribute is an error. Other attributes are ignored. A `dict` is also written, with one item for each field. A namedtuple is also written, with one item for each field in the order of the type.
- To read a value, the driver calls `Address(**fields)` with one keyword argument for each field. The class must accept all of them.
- The registered class takes precedence over an adapter for the same class.

```{warning}
The driver does not check the field types against the annotations of the class.
On read, each field gets its type from the schema, without an error.
```

To read one user defined type as a `dict`, register `dict` as its class. To read every user defined type as a `dict`, register `dict` as the reader for `CqlUserDefinedType`:

```python
adapters.register_udt("shop", "address", dict)
adapters.register_reader(CqlUserDefinedType, dict)
```

### Reading values as your own types

A reader converts each value of a CQL type that the driver reads. Register it for a CQL type from `scylla.cql_types`:

```python
from scylla.cql_types import CqlFloatType, CqlListType, CqlTimestampType, CqlVectorType

adapters = Adapters()
adapters.register_reader(CqlTimestampType, lambda value: value.to_datetime())
adapters.register_reader(CqlVectorType[CqlFloatType], numpy.asarray)
adapters.register_reader(CqlListType[CqlTimestampType], tuple)
```

The driver calls a reader with the value that it reads without the reader. The rules are:

- A class with type arguments, such as `CqlListType[CqlTimestampType]`, selects only that type. A collection, tuple or vector class with no type arguments, such as `CqlVectorType`, selects all types of that kind. Such a class can also be a type argument: `CqlListType[CqlListType]` selects a list of lists.
- If more than one reader matches a value, the driver uses the most specific one. For `list<list<int>>`, `CqlListType[CqlListType[CqlIntType]]` comes first, then `CqlListType[CqlListType]`, then `CqlListType`. The driver compares the keys from the outside to the inside, and the elements of a map or tuple from left to right. At the first place where the keys are different, a type with type arguments wins over a class with no type arguments. So for `tuple<list<int>, list<int>>`, `CqlTupleType[CqlListType[CqlIntType], CqlListType]` wins over `CqlTupleType[CqlListType, CqlListType[CqlIntType]]`.
- A CQL type object from the schema metadata, such as `column.typ`, is also a valid key.
- Matching ignores `frozen` and the dimensions of a vector. `CqlListType[CqlIntType]` also matches `frozen<list<int>>`, and `CqlVectorType[CqlFloatType]` matches float vectors of all sizes.
- A reader also applies to the elements of collections, tuples, vectors and user defined types. The driver converts the elements before the value that contains them. In the example above, the reader for `list<timestamp>` gets a list of `datetime` objects.
- The driver does not call a reader for a null or empty value. The exception is a null list, set or map: the driver reads it as an empty one, so the reader gets an empty `list`, `set` or `dict`.
- `CqlUserDefinedType` selects every user defined type. For such a value, the driver calls `reader(**fields)` with one keyword argument for each field. So `adapters.register_reader(CqlUserDefinedType, dict)` reads every user defined type as a `dict`. A class from `register_udt` takes precedence over this reader. To select one user defined type, use `register_udt`.

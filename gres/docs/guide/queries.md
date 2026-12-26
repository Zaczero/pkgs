---
description: Run PostgreSQL queries with Gres — fetch methods, row shapes, parameter binding, prepared statements, transactions, savepoints, retries, and batched writes.
---

# Queries and transactions

`Connection`, `Pool` and `Transaction` share the [`Executor`][gres.Executor] query methods. Their [synchronous counterparts](connections.md#synchronous-api) share [`SyncExecutor`][gres.SyncExecutor]. Choose the method for the number of rows you expect and `row` for the Python value each row should produce.

## Fetching rows and running commands

The first example uses [template strings](composition.md#template-strings) to bind values. On Python 3.11–3.13, [pass the values separately](../quickstart.md#positional-placeholders).

```{.python data-min-python="3.14"}
import asyncio
from dataclasses import dataclass
from gres import Connection, scalar


@dataclass
class Station:
    id: int
    name: str


async def main() -> None:
    async with Connection() as db:
        await db.execute(
            'CREATE TEMP TABLE station('
            'id int PRIMARY KEY, name text NOT NULL)'
        )
        command = await db.execute(
            "INSERT INTO station VALUES (1, 'Harbour'), (2, 'Airport')"
        )
        print(command.tag, command.row_count)  # INSERT 0 2 2

        stations = await db.fetch_all(
            'SELECT id, name FROM station ORDER BY id', row=Station
        )
        print(len(stations), stations[0])  # 2 Station(id=1, name='Harbour')
        station_id = 1
        first = await db.fetch_one(t'SELECT * FROM station WHERE id = {station_id}')
        print(first)  # {'id': 1, 'name': 'Harbour'}
        count = await db.fetch_one(
            'SELECT count(*) FROM station', row=scalar(int)
        )
        print(count)  # 2
        missing_id = 3
        missing = await db.fetch_optional(
            t'SELECT name FROM station WHERE id = {missing_id}'
        )
        print(missing)  # None


asyncio.run(main())
```

- `fetch_all` returns every row as a `list`.
- `fetch_one` requires exactly one row; zero or multiple rows raise `CardinalityError`.
- [`fetch_optional`](../api/queries.md#gres.Executor.fetch_optional) returns one row or `None`; multiple rows raise `CardinalityError`.
- `execute` discards rows and returns a `Command` (`tag`, `row_count`). Without parameters it can run multiple semicolon-separated statements and returns the last `Command`.

With `row=scalar(int | None)`, `fetch_optional` returns `None` for both a missing row and a SQL `NULL`. On an open connection `db`, keep the column in a tuple to distinguish them:

```{.python .partial}
sql = 'SELECT NULL::integer'
empty = sql + ' WHERE false'
print(await db.fetch_optional(sql, row=tuple[int | None]))  # (None,)
print(await db.fetch_optional(empty, row=tuple[int | None]))  # None
```

Gres checks the row count after execution. An `INSERT … RETURNING` can write rows before raising `CardinalityError`.

### Row shapes

`row=Price` maps named columns to constructor arguments. `row=scalar(Price)` converts one column per row, regardless of its name.

```python
import asyncio
from dataclasses import dataclass
from decimal import Decimal
from gres import Connection, scalar


@dataclass(frozen=True)
class Price:
    amount: Decimal


async def main() -> None:
    async with Connection() as db:
        price = await db.fetch_one('SELECT 2.75 AS amount', row=Price)
        prices = await db.fetch_all(
            'VALUES (2.75), (4.50)', row=scalar(Price)
        )
        assert prices == [price, Price(Decimal('4.50'))]


asyncio.run(main())
```

The same selectors work with `fetch_one`, `fetch_optional`, `fetch_all`, `stream` and `prepare`. Gres checks the column layout before execution: `INSERT … RETURNING id, name` with `row=scalar(int)` raises `QueryShapeError` with `dispatch_state == 'not_sent'` and inserts nothing.

| `row=` | Each row | Required layout |
| --- | --- | --- |
| omitted or `dict` | `dict` keyed by column name | unique names |
| `tuple` | values in column order | any number of columns; duplicate names allowed |
| `tuple[int, str]` | two values converted by position | exactly two columns |
| `dict[str, int]` | `dict` with values converted to `int` | unique names |
| dataclass, `NamedTuple`, or `TypedDict` | typed fields filled by name | matching column names; constructor defaults and optional keys may be omitted |
| `scalar(T)` | one value converted to `T` | exactly one column |
| any other callable | `row(**columns)` | unique names |

To return one value per row, use `row=scalar()` to keep the decoded value, `row=scalar(T)` to convert it to `T`, or `row=scalar(fn)` to call `fn(value)` (including `None`). Use `row=scalar(T | None)` for a nullable column.

A row factory receives decoded keyword arguments, even for one column. `row=date` calls `date(year=…, month=…, day=…)` for columns named `year`, `month` and `day`. For `SELECT current_date`, use `row=scalar(date)`.

Gres doesn't inspect a factory's signature or parameter annotations. Python binds the keywords when a row arrives, **after execution**. For `SELECT 4 AS n`, `row=int` calls `int(n=4)` and raises `TypeError`; `row=scalar(int)` returns `4`. An empty result never calls the factory.

### Collections and nullable fields

Gres converts SQL columns, not the contents of decoded collections. `row=dict[str, int]` converts each column to `int`. With `row=scalar(dict[str, int])` or `row=scalar(MyTypedDict)`, a single JSON object stays as decoded. The key and value types are for the type checker.

In `row=dict[K, V]`, keys are always SQL column names. Use `str` for `K`; only `V` selects a conversion.

To convert elements, cast in SQL or pass a function:

```python
import asyncio
from gres import Connection, scalar


def as_ints(items: list[str]) -> list[int]:
    return [int(item) for item in items]


async def main() -> None:
    async with Connection() as db:
        sql = "SELECT ARRAY['2', '3']"
        assert await db.fetch_one(sql, row=scalar(list[str])) == ['2', '3']
        assert await db.fetch_one(sql, row=scalar(as_ints)) == [2, 3]
        cast = "SELECT ARRAY['2', '3']::int[]"
        assert await db.fetch_one(cast, row=scalar(list[int])) == [2, 3]


asyncio.run(main())
```

- **Nulls:** `list[int] | None` accepts a SQL `NULL` column. A constructor default or `NotRequired` key allows an omitted column, not a `NULL` value. Null elements in `integer[]` decode to `None` even for `list[int]`; use `list[int | None]` to describe them.
- **Arrays:** Use `Decoding(arrays='exact')` with [`Array[int]`](types.md#arrays) to retain dimensions and lower bounds. With list decoding, `scalar(Array[int])` just calls `Array(decoded_list)`. It treats each sublist as one element. List decoding rejects nonstandard lower bounds before construction.
- **Arrays of named composites:** Gres can construct a [dataclass](types.md#round-trip-nested-dataclasses) from each record's SQL attributes. When requesting dataclasses, use `list[Order | None]` to accept null records; `list[Order]` rejects them.
- **Ranges:** Select a [range column](types.md#ranges-and-multiranges) for `Range[T]`. Use `Range[Decimal]` for `numrange`; `Range[float]` won't convert the endpoints to floats. The same applies to `MultiRange[T]`.

### Models and type aliases

Dataclasses, `NamedTuple` and `TypedDict` use type arguments supplied directly or on a base class. For example, `class Station(Record[int]): ...` specializes the inherited fields as in `Record[int]`. Dataclass constructors can include keyword-only fields and `InitVar`. Gres skips unresolved field annotations; a type passed to `scalar()` must resolve at runtime.

- `Annotated` and nonrecursive aliases preserve the underlying type. With `type Items[T] = list[T]` (Python 3.12+), `row=scalar(Items[int])` returns a list; `row=tuple[Items[int]]` returns a one-column tuple containing that list.
- Use ordinary type parameters, not variadic parameters or `ParamSpec`. Python 3.11 can lose `TypedDict` type arguments in a subclass; use the directly specialized class instead. For other generics Gres checks only the outer type.
- Pydantic, msgspec `Struct` and attrs models receive decoded columns as keyword arguments. Pydantic validates nested structures. For nested conversion in msgspec, pass `row=lambda **cols: msgspec.convert(cols, Station)`.

### Column conversions

[`scalar(T)`](../api/queries.md#gres.scalar) returns the same value as `tuple[T]` without the tuple. Typed row fields and named PostgreSQL composite attributes follow the same rule: **keep a matching value, otherwise call `T(value)`**.

```python
import asyncio
from dataclasses import dataclass
from datetime import time

from gres import Connection, scalar


@dataclass
class Shift:
    start: time


async def main() -> None:
    async with Connection() as db:
        sql = 'SELECT 9 AS start'
        assert await db.fetch_one(sql, row=scalar()) == 9
        assert await db.fetch_one(sql, row=scalar(time)) == time(9)
        assert await db.fetch_one(sql, row=tuple[time]) == (time(9),)
        assert await db.fetch_one(sql, row=Shift) == Shift(time(9))
        sql = "SELECT time '09:30' AS start"
        assert await db.fetch_one(sql, row=Shift) == Shift(time(9, 30))


asyncio.run(main())
```

[Decoding options](types.md#exact-representations) and adapters apply first. A SQL `NULL` needs a nullable type such as `time | None`; Gres never calls a type constructor on `None`. To handle `None` yourself, pass a function to `scalar()`.

- **Matching:** subclasses count, except that Gres distinguishes `bool` from `int` and `datetime` from `date`. For example, `scalar(int)` converts `True` to `1`. Matching collections pass through without copying. Don't mutate the input or its nested values in adapters or constructors.
- **Construction:** Gres passes the decoded value directly. An `OrderId(int)` subclass can parse `'ord:42'` in `__new__` without an intermediate cast to `int`. The constructor must return an instance of the requested class. Enum lookup honors `_missing_`. A `NewType` uses its supertype. For a [named composite](types.md#round-trip-nested-dataclasses), a dataclass can receive the SQL attributes by keyword instead. An explicit binding still controls decoding.
- **Unions:** with several non-null types, order doesn't matter. `int | float` keeps `4` and `float | str` keeps `'004'`. If nothing matches, Gres widens to the nearest requested type along `int → float → complex`. Both `float | str` and `complex | float` turn `4` into `4.0`. Include `int` to preserve large integers without rounding. Widening applies only to these built-in types, not subclasses, `bool` or `Decimal`.
- **`typing.Literal`:** both type and value must match an allowed member. `Literal[1, 2]` converts `'2'` to `2`, but `Literal[True, 1]` distinguishes the two members. `Literal[1] | float` rejects `2` rather than widening it.

Python constructors aren't SQL casts:

- `bool('off')` is `True` because the string isn't empty. Use `::boolean` in SQL to parse PostgreSQL boolean spellings. Likewise, `str` formats the Python object; use `payload::text` for JSON text.
- `bytes(n)` allocates `n` zero bytes. For `scalar(bytes)`, select a `bytea` column, not an integer whose value could dictate the allocation size.
- `int` truncates finite fractional numbers toward zero. `float` can overflow to infinity or underflow to zero, as in `float('1e400')` and `float('1e-400')`.
- `Decimal(0.1)` converts the exact binary float, not the spelling `'0.1'`. The active decimal context applies: `FloatOperation` can trap, and malformed text produces `NaN` if `InvalidOperation` is disabled. For exact decimal amounts, select `numeric` directly.

**Before execution**, Gres rejects a known ambiguous union with `DecodingError` (`phase='describe'`, `dispatch_state='not_sent'`), including on entry to `prepare()`. For example, `4.5::float8` neither matches nor widens to `int | str`. Request `int` to truncate or include `float` to keep the value. Gres doesn't try constructors in sequence. For JSON, adapters and custom instance checks, the choice can depend on the actual value.

**After execution**, an unexpected `NULL`, an ambiguous value or a failed `Literal` check raises `DecodingError`. Gres also wraps `TypeError`, `ValueError` and `ArithmeticError` from column constructors in `DecodingError` with `phase='decode'`, `dispatch_state='possibly_sent'` and the original exception in `__cause__`. Other exceptions, such as `AttributeError`, propagate unchanged, as do exceptions from row factories and functions passed to `scalar()`.

**Protect writes.** Gres doesn't test whether a constructor accepts the column type before execution. Outside a transaction block, `INSERT … RETURNING id` can commit all rows even if `scalar(UUID)` fails on the first integer ID. To roll back on conversion failure, run the write inside a [transaction block](#transactions-and-savepoints) and let the exception leave the block.

## Parameter binding

With a [template string](composition.md#template-strings), write values in `{...}` without SQL quotes. Each occurrence binds separately, even for the same variable. Omit conversions (`!r`) and format specs (`:...`).

With plain SQL, bind a mapping by name (`$name`) or a sequence by index (`$1`, `$2`, …). [`QueryParams`][gres.QueryParams] describes one such set. An object implementing both protocols binds by name. Each SQL fragment uses one style. Repeated placeholders reuse their value. Mappings may include unused keys. Numbered placeholders start at `$1` without gaps, and each fragment must use every positional value it receives.

- **One value:** pass `(value,)`, or `[(value,)]` for a one-row batch. For example, `('US',)` binds one string and `(memoryview(b'AB'),)` binds one `bytea`.
- **Separate values:** a bare sequence supplies its elements. `'US'` binds `'U'` and `'S'`; `memoryview(b'AB')` binds `65` and `66`; `BitString('10')` binds `True` and `False`. A generator can supply rows to `execute_many()`, but each positional row must be a sequence.
- For a [template](composition.md#template-strings), `Query(template)` or a fragment built by `insert()`, omit `params` or pass `None`.
- If PostgreSQL can't infer a parameter type, cast it in SQL (`$1::integer`). See [Types and adapters](types.md) for conversions and [SQL composition](composition.md) for dynamic identifiers and filters.

## Prepared statements

Direct and session-pooled connections automatically prepare repeated SQL. Each physical connection normally keeps these statements and their result signatures across [pool resets](pools.md#reset-on-return), not bound values or rows. Opening and closing an explicit prepared statement per request adds round trips.

Use `prepare()` for a fixed signature from the first execution or to reuse a statement in a loop without repeated cache lookups:

```python
import asyncio
from gres import Connection, scalar


async def main() -> None:
    async with Connection() as db:
        await db.execute(
            'CREATE TEMP TABLE station('
            'id int PRIMARY KEY, name text NOT NULL)'
        )
        await db.execute(
            "INSERT INTO station VALUES (1, 'Harbour'), (2, 'Airport')"
        )
        async with db.prepare(
            'SELECT name FROM station WHERE id = $id', row=scalar(str)
        ) as lookup:
            assert await lookup.fetch_one({'id': 1}) == 'Harbour'
            assert await lookup.fetch_optional({'id': 3}) is None


asyncio.run(main())
```

- Use the `PreparedStatement` inside its `async with` block. Calls after exit raise `InterfaceError`.
- On a pool, borrow a session with `pool.connection()` first. Behind a transaction pooler, use ordinary queries instead.
- With a bound `Query`, omit `params` or pass `None` to reuse its values. A sequence replaces all outer data values in `$n` order. An explicit mapping overrides individual values by key. If `params[name]` raises `KeyError`, the prepared value applies. Other lookup errors propagate.
- `prepare()` and `execute_many()` fix the SQL and the values in nested fragments. Omit placeholders that supplied SQL structure from execution parameters. For example, with `Query('INSERT INTO $1 VALUES ($2)', (Identifier('station'), 7))`, pass `(8,)` to insert `8`. With `$table` and `$id`, pass `{'id': 8}`. Including `table` raises `EncodingError` rather than silently writing to the original table. To change the table, bind a new query before preparing it.
- Each call has its own `timeout`, which defaults to the session's `operation_timeout`.
- If a migration changes the result signature or `DEALLOCATE ALL` drops the statement, Gres reports the error without preparing or executing it again.

### Automatic preparation

`prepare=False` asks PostgreSQL for fresh types on one call. `auto_prepare=False` on a `Connection` or `Pool` changes the default; `prepare=True` overrides it per call. After a type migration commits, call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration) on application pools.

## Transactions and savepoints

`async with db.transaction() as tx` commits on normal exit and rolls back on exception. If `db` is a pool, issue statements on `tx`: calling the pool directly borrows another session. On a connection, both `db` and `tx` use the active transaction.

A nested `transaction()` on the same session creates a [savepoint](https://www.postgresql.org/docs/current/sql-savepoint.html). A helper that takes an `Executor` can run on its own or inside a caller's transaction.

This example assumes the `station` and `audit` tables already exist:

```{.python .partial data-min-python="3.14"}
from gres import Executor


async def add_station(db: Executor, station: int, name: str) -> None:
    async with db.transaction() as tx:
        await tx.execute(t'INSERT INTO station VALUES ({station}, {name})')
        event = f'added {name}'
        await tx.execute(t'INSERT INTO audit(event) VALUES ({event})')
```

`isolation` ([`IsolationLevel`][gres.IsolationLevel]), `read_only` and `deferrable` correspond to PostgreSQL's [`BEGIN`](https://www.postgresql.org/docs/current/sql-begin.html) options. A savepoint inherits them; passing them to a nested `transaction()` raises `ConfigurationError`.

**Rollback.** `await tx.rollback()` (`tx.rollback()` in synchronous code) ends the transaction or savepoint immediately. Further queries through `tx` or its prepared statements raise `InterfaceError`. Repeated rollbacks have no effect. After rolling back a savepoint, continue on the outer transaction. A pool keeps the session checked out until the outer block exits.

Catching a PostgreSQL error, including a `COPY` error, doesn't clear an aborted transaction. Call `await tx.rollback()` or let the error leave the block. Exiting an aborted block normally raises `TransactionLostError`.

**Outcome.** `tx.outcome` is `None` until the transaction or savepoint ends, then a [`TransactionOutcome`][gres.TransactionOutcome]. A `'released'` savepoint leaves its changes in the parent; it hasn't committed. If the connection fails during commit, see [Retry safety](errors.md#retry-safety).

**Manual control.** Run raw transaction control on a dedicated connection outside `transaction()`. PostgreSQL doesn't report which named savepoint changed. If SQL changes a managed transaction or its savepoints, Gres closes the session and raises `InterfaceError` or propagates task cancellation. Detection comes after execution and can't undo a raw `COMMIT`.

### Transaction timeouts

`timeout` covers the whole transaction in seconds, including pauses between queries. It defaults to `None`, independently of `operation_timeout`. A nested transaction or query can shorten the deadline but can't extend it.

- If the deadline expires between operations, Gres closes the session. The transaction and active savepoints report `'rolled_back'` because Gres never sent `COMMIT`. A pool can replace the session. An interruption during commit can leave the outcome unknown.
- PostgreSQL's `idle_in_transaction_session_timeout` (`25P03`) rolls back the transaction and closes the session. `idle_session_timeout` (`57P05`) closes idle sessions outside a transaction. If Gres receives the server response, the failing call includes its diagnostics.

### Retrying serialization failures

After `SerializationFailure` or `DeadlockDetected`, retry the entire transaction, including reads that informed the writes. Acquire locks in a consistent order to reduce deadlocks. Keep external effects such as sending mail outside the retry loop.

With an open `pool` and `account(id int PRIMARY KEY, balance int NOT NULL)`:

```{.python .partial data-min-python="3.14"}
import asyncio
import random
from gres import Pool, errors


async def transfer(
    pool: Pool, source: int, target: int, amount: int
) -> None:
    changes = sorted([(source, -amount), (target, amount)])
    for attempt in range(8):
        try:
            async with pool.transaction(isolation='serializable') as tx:
                for account, delta in changes:
                    command = await tx.execute(
                        t'UPDATE account SET balance = balance + {delta}'
                        t' WHERE id = {account}'
                    )
                    if command.row_count != 1:
                        raise LookupError(account)
            return
        except (errors.SerializationFailure, errors.DeadlockDetected):
            if attempt == 7:
                raise
            await asyncio.sleep(random.uniform(0, 0.01 * 2**attempt))
```

For transport or commit failures, see [Retry safety](errors.md#retry-safety).

## Batched execution

`execute_many(sql, parameter_sets)` executes once per parameter set and discards returned rows. `BatchResult.commands` counts completed statements. `row_count` is the total number of affected rows, or `None` for commands without a count. Empty input skips the statement and reports `commands=0`.

A standalone batch commits as a unit. Inside a transaction it joins that transaction.

- **List or tuple:** Gres pipelines eligible inserts, updates, deletes and merges without `RETURNING`. Plain JSONB values can share a group. Application adapters and conversions that require catalog lookups run one execution at a time.
- **Iterator or async generator:** Gres waits for each execution to finish before requesting the next parameter set.

If the producer fails or is cancelled after Gres sends any statement, the enclosing transaction needs a rollback. Catching the error and exiting normally raises `TransactionLostError` with the original error as its cause. Use a nested `transaction()` to isolate the batch in a savepoint. If you issued `BEGIN` yourself, issue `ROLLBACK` too.

Cancellation can arrive after several pipelined statements have run. Rollback doesn't undo sequence increments. See [Retry safety](errors.md#retry-safety) for batch diagnostics and [binary `COPY`](bulk.md) for bulk loads.

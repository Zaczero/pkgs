---
description: Run PostgreSQL queries with Gres — fetch methods, row shapes, parameter binding, prepared statements, transactions, savepoints, retries, and batched writes.
---

# Queries and transactions

Use the same [`Executor`](../api/queries.md#gres.Executor) methods on a connection, pool, or transaction. Choose a connection to keep statements on one session, a pool to share sessions across tasks, or a transaction to commit several statements together.

## Fetching rows and running commands

```python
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
            'CREATE TEMP TABLE station(id int PRIMARY KEY, name text NOT NULL)'
        )
        command = await db.execute(
            "INSERT INTO station VALUES (1, 'Harbour'), (2, 'Airport')"
        )
        print(command.tag, command.row_count)  # INSERT 0 2 2

        stations = await db.fetch_all(
            'SELECT id, name FROM station ORDER BY id', row=Station
        )
        print(len(stations), stations[0])  # 2 Station(id=1, name='Harbour')
        first = await db.fetch_one('SELECT * FROM station WHERE id = $1', (1,))
        print(first)  # {'id': 1, 'name': 'Harbour'}
        count = await db.fetch_one(
            'SELECT count(*) FROM station', row=scalar(int)
        )
        print(count)  # 2
        missing = await db.fetch_optional(
            'SELECT name FROM station WHERE id = $id', {'id': 3}
        )
        print(missing)  # None


asyncio.run(main())
```

- `fetch_all` returns every row as a `list`.
- `fetch_one` requires exactly one row; zero or multiple rows raise `CardinalityError`.
- [`fetch_optional`](../api/queries.md#gres.Executor.fetch_optional) returns one row or `None`; multiple rows raise `CardinalityError`.
- `execute` discards rows and returns a `Command` (`tag`, `row_count`). Without parameters it can run multiple semicolon-separated statements and returns the last `Command`.

With `row=scalar(T | None)`, an optional fetch returning `None` can mean either a missing row or a SQL `NULL`. Use `fetch_one` if the row must exist, or keep the nullable column inside a tuple to distinguish the two cases. The same applies to prepared statements.

```python
# Partial: db is an open connection.
sql = 'SELECT NULL::integer'
print(await db.fetch_optional(sql, row=tuple[int | None]))  # (None,)
print(await db.fetch_optional(sql + ' WHERE false', row=tuple[int | None]))  # None
```

`CardinalityError` is raised after the statement completes, so a write with `RETURNING` has already taken effect. Inside a transaction, a returned `Command` does not mean the change has committed.

### Row shapes

Pass `row=` to control row construction. Gres checks the result columns against the declared shape before the statement runs, so a shape that cannot fit raises with `dispatch_state == 'not_sent'` and a write with `RETURNING` does not happen. Errors that depend on the returned values, such as a row constructor rejecting a value or a `CardinalityError`, arrive after the statement has run.

| `row=` | Each row | Checked against result columns |
| --- | --- | --- |
| omitted | `dict` keyed by column name | names are unique |
| `tuple` | `tuple` in column order | nothing; duplicate names allowed |
| `tuple[int, str]` | `tuple` | column count and field types by position |
| `dict[str, int]` | `dict` | names are unique; values have the annotated type |
| dataclass, `NamedTuple`, or `TypedDict` | fields filled by column name | names and field types; constructor defaults and optional keys may be omitted |
| `scalar(T)` | single column decoded as `T` | exactly one column, convertible to `T` |
| any other callable | `row(**columns)` | names are unique |

- To return a database `NULL`, annotate the field as `T | None`. Omitting a column with a constructor default or an optional `TypedDict` key is different from returning `NULL` for it. Dataclass constructor arguments can include keyword-only fields and `InitVar` fields.
- Gres checks a field's outer type, not general collection contents. [Named composites can target nested dataclasses](types.md#round-trip-nested-dataclasses), including inside composite arrays. Annotations that cannot be resolved at runtime are not checked.
- Model classes (pydantic, msgspec `Struct`, attrs) receive decoded columns as keyword arguments. Pydantic validates nested structures automatically; msgspec and attrs keep decoded values such as `dict` for `jsonb` (use `row=lambda **cols: msgspec.convert(cols, Station)` for nested conversion).
- Alias duplicate columns in SQL or use `row=tuple`.

### Column conversions

A field annotated `T` and [`scalar(T)`](../api/queries.md#gres.scalar) request the same conversion. For example, `SELECT avg(n) ...` returns a `Decimal` by default, a `float` with `scalar(float)`, or a one-item tuple containing that same `float` with `tuple[float]`.

Gres plans each column after applying its decoding policy and adapters. A matching value passes through: an integer stays an `int` for `int | float`, and an enum decoded by an `EnumBinding` is already an instance of the requested class. Without a match:

- **Numbers:** `float` gives the nearest double, preserving NaN and infinities but rejecting finite overflow or nonzero underflow to zero. `int` truncates finite floats and decimals toward zero, without limiting the integer to 64 bits. `Decimal` preserves an integer exactly and uses a float’s shortest decimal spelling. An explicit `complex` field accepts an integer or float as its real part. A boolean is not a number here.
- **Text:** `int` uses Python’s base-10 integer syntax (`'2.9'` is not an integer); `Decimal` uses decimal syntax, as does `float` before rounding. `bool` accepts PostgreSQL’s case-insensitive boolean spellings, such as `'t'`, `'no'`, `'on'`, or `'0'`.
- **Named composites:** A matching dataclass receives the live SQL attributes by keyword, with the same conversion rules for each attribute. An explicit binding still controls decoding.
- **Other classes:** Gres calls `T(value)`. For instance, a `UUID` field can read a text column, and a `Money` field can wrap a `Decimal`. Enum lookup, including `_missing_`, belongs to the enum. A constructor must return an instance of the requested class.
- **Literal:** After conversion, the value must equal an allowed member of the same class (`True` is not `1`). `None` passes only if the annotation admits it; it never goes to a type constructor.

**Before execution**, Gres rejects impossible conversions (for example `bytea` to `int`) and ambiguous unions (such as `int | float` for text). This check also runs when entering `prepare()`. Allowing `None` permits a `NULL` value, not an incompatible column type: `scalar(int | None)` still rejects `bytea`. When a codec can produce several classes, Gres accepts the column if at least one can fit: a JSON number matches `int | float` directly, but a JSON string is ambiguous at decode time.

**During decoding**, a bad spelling, nonnullable `NULL`, or a constructor rejecting a value can raise `DecodingError`. For example, `INSERT … RETURNING 'oops'` with `row=tuple[int]` can insert the row before Python sees the error. Don't retry the write blindly. Cast in SQL to make conversion part of the statement, or let the exception leave a transaction block to roll back the write. Use `scalar()` for the unchanged value or `scalar(fn)` to apply your own function, including to `None`.

### Parameter binding

- Bind a tuple or list positionally (`$1`, `$2`, ...) or a mapping by name (`$name`), one style per statement. Repeated placeholders reuse their value.
- The type annotations accept tuples and lists for positional parameters, not arbitrary `Sequence` objects: `str` is a sequence but cannot be a parameter bundle. If you have an existing `Sequence` of parameter values (for example, a `UserList`), pass `tuple(values)`. Bind a single text value as `(value,)`.
- A mapping may include unused keys; every positional value must be referenced.
- PostgreSQL infers parameter types from SQL context; add casts like `$1::integer` when ambiguous. See [Types and adapters](types.md) for conversions.
- For dynamic table names, columns, or filters, use [SQL composition](composition.md).

## Prepared statements

Gres prepares repeated SQL automatically on direct and session-pooled connections, caching statements and result signatures (never values or rows) across [pool resets](pools.md#reset-on-return).

Call `prepare()` when you want a fixed signature from the first execution, explicit lifetime control, or to skip repeated statement-cache lookups on hot sequential reads:

```python
import asyncio
from gres import Connection, scalar


async def main() -> None:
    async with Connection() as db:
        await db.execute(
            'CREATE TEMP TABLE station(id int PRIMARY KEY, name text NOT NULL)'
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

- A `PreparedStatement` belongs to its `Connection` or `Transaction` and must be awaited inside the `async with` block (calls after exit raise `InterfaceError`).
- On a `Pool`, borrow a session with `pool.connection()` first. Behind transaction poolers, use ordinary queries instead.
- Preparing a bound `Query` without passing `params` to execution methods reuses its bound values. Each call gets its own `timeout`.
- If a migration alters the result signature or `DEALLOCATE ALL` drops the server statement, Gres raises the error without re-preparing or replaying.

### Automatic preparation

Pass `prepare=False` to a call that must infer fresh types (such as a migration step), or set `auto_prepare=False` on a `Connection` or `Pool` (`prepare=True` re-enables it per call). After an external type migration commits, call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration) on application pools.

## Transactions and savepoints

`async with db.transaction() as tx` commits on normal exit and rolls back on exception; `await tx.rollback()` rolls back early. On a `Connection`, statements on `db` also run in the active transaction, whereas on a `Pool` you must use `tx` (statements on `pool` borrow a separate session).

Entering `transaction()` inside an active transaction on the same session creates a [savepoint](https://www.postgresql.org/docs/current/sql-savepoint.html): it can roll back independently and commits with its enclosing transaction. Helpers typed as `gres.Executor` can therefore run standalone or inside a caller's transaction:

```python
# Partial: the station and audit tables exist.
from gres import Executor


async def add_station(db: Executor, station: int, name: str) -> None:
    async with db.transaction() as tx:
        await tx.execute('INSERT INTO station VALUES ($1, $2)', (station, name))
        await tx.execute('INSERT INTO audit(event) VALUES ($1)', (f'added {name}',))
```

- `isolation` (`'read_uncommitted'`, `'read_committed'`, `'repeatable_read'`, `'serializable'`), `read_only`, and `deferrable` map directly to PostgreSQL's [`BEGIN`](https://www.postgresql.org/docs/current/sql-begin.html) clauses. A savepoint inherits its enclosing transaction's characteristics, so passing any of these to a nested `transaction()` raises `ConfigurationError`.
- `timeout` (default `None`) sets a monotonic deadline in seconds for the whole transaction, including pauses between queries; it does not inherit `operation_timeout`. A nested `transaction()` can only shorten the enclosing deadline, and a child query's `timeout` cannot extend it.
- When that deadline expires between operations, Gres retires the physical session. The active transaction and any active savepoint report `'rolled_back'`: no commit was dispatched. A pool can replace the lost session; a standalone `Connection` is closed. Work interrupted during commit can still have an unknown outcome.
- When PostgreSQL terminates an idle transaction (`idle_in_transaction_session_timeout`, SQLSTATE `25P03`), it rolls back that transaction and closes the session. `idle_session_timeout` (`57P05`) closes only sessions outside a transaction. If a timeout response reaches Gres, its diagnostic is available on the failing operation.
- PostgreSQL statement errors, including errors from `COPY`, can leave the managed scope aborted even when you catch the exception inside it. Exit the scope or call `rollback()`. When the statement error leaves the context, `transaction_outcome` reports the cleanup disposition. A failed savepoint can be rolled back without discarding its parent.
- `tx.outcome` applies to that transaction or savepoint. A `'released'` savepoint only moved its work into the parent; it did not commit. If communication fails during commit, check `tx.outcome` as described in [Retry safety](errors.md#retry-safety).

### Retrying serialization failures

Under `repeatable_read` and `serializable`, `SerializationFailure` and `DeadlockDetected` mean PostgreSQL rolled back the transaction, so retrying from the start is safe (still acquire row locks in a consistent order to avoid waiting on `deadlock_timeout`):

```python
# Partial: pool is an open Pool and account(id int PRIMARY KEY, balance int) exists.
import asyncio
import random
from gres import Pool, errors


async def transfer(pool: Pool, source: int, target: int, amount: int) -> None:
    for attempt in range(8):
        try:
            async with pool.transaction(isolation='serializable') as tx:
                for account, delta in sorted([(source, -amount), (target, amount)]):
                    await tx.execute(
                        'UPDATE account SET balance = balance + $1 WHERE id = $2',
                        (delta, account),
                    )
            return
        except (errors.SerializationFailure, errors.DeadlockDetected):
            await asyncio.sleep(random.uniform(0, 0.01 * 2**attempt))
    raise RuntimeError('transfer did not commit')
```

Retry only these server errors directly; for transport or commit failures, see [Retry safety](errors.md#retry-safety).

## Batched execution

`execute_many(sql, parameter_sets)` runs one statement per parameter set, discards rows, and returns a `BatchResult` (`commands`, summed `row_count`).

- **Atomic:** outside a transaction it runs in its own transaction and commits only if every set succeeds; inside one it joins that transaction.
- **Pipelining vs. streaming:** pass a `list` or `tuple` for pipelined groups of inserts, updates, deletes, or merges that do not return rows. For example, plain `dict` and `list` values bound to JSONB can share a group. Inputs that need application adapters or catalog-directed conversion run one execution at a time. Pass an iterator or async generator when producing the next item depends on the previous execution completing.
- **Mid-batch failures:** a producer or encoder error after earlier sets ran marks the enclosing scope rollback-only even if caught. Normal exit then raises `TransactionLostError` with the rollback disposition and the original failure as its cause. Wrap the batch in a nested `transaction()` to roll back only the savepoint. See [Retry safety](errors.md#retry-safety) for the batch index and dispatch fields.
- Cancellation can interrupt a pipelined group after more than one execution ran; rollbacks do not revert sequences. Empty input sends nothing and reports `commands=0`.

For bulk table loads, use [binary `COPY`](bulk.md).

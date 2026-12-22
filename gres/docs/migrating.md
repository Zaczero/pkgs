---
description: Map asyncpg and Psycopg 3 calls and value conventions to their Gres equivalents.
---

# Migrating from asyncpg or Psycopg 3

Start by moving queries into async functions. On Python 3.14 or newer, use
[template strings](quickstart.md#fetch-a-typed-row) for values. Gres also
accepts [numbered placeholders](quickstart.md#positional-placeholders): keep
`$1`, `$2`, and so on from [asyncpg](https://magicstack.github.io/asyncpg/current/),
or replace `%s` from [Psycopg 3](https://www.psycopg.org/psycopg3/docs/) with
numbered placeholders.

## Behavior that differs

- **Opening is explicit.** `Connection(...)` and `Pool(...)` perform no I/O. Enter them with `async with`, or call `await db.open()` and later `await db.aclose()`.
- **Cardinality.** Both `fetch_one` and `fetch_optional` raise `CardinalityError` for extra rows. For no rows, `fetch_one` raises the same error and `fetch_optional` returns `None`.
- **Rows are dictionaries by default.** Use `row=tuple` for positional values, `row=Model` for named fields or `row=scalar(int)` for one integer column. See [Row shapes](guide/queries.md#row-shapes).
- **Typed fields convert like `scalar(T)`.** A `float` field converts integers to `float`; an `int` field truncates finite fractional values. For exact decimal results, keep `Decimal`. Fields can also construct application classes and enforce `Literal` members. See [Column conversions](guide/queries.md#column-conversions) for mismatches detected after a write.
- **Pool slots.** A checked-out connection or transaction holds a slot. Run queries through it: calling the pool again requests a second slot and can time out on an otherwise idle pool.
- **An omitted query `timeout` inherits `operation_timeout`; `None` disables the query deadline.** A wrapper that forwards a query timeout should default it to [`gres.INHERIT`](api/queries.md#gres.INHERIT).
- **Statements are prepared automatically** and reused per session. Pass `prepare=False` to a call, or `auto_prepare=False` to the connection or pool, for fresh type inference.
- **Retries.** Gres never replays failed statements. See [Errors and retries](guide/errors.md).

## Values that differ

| PostgreSQL type | Gres | Note |
| --- | --- | --- |
| `interval` | `gres.Interval` | Months, days, and microseconds stay separate. `to_timedelta()` converts when there are no months. A `timedelta` parameter binds as elapsed microseconds, as `Interval.from_timedelta()` builds it; asyncpg sends its days as calendar days, which differ from 24 hours across a daylight-saving change. |
| `inet` | `ipaddress.IPv4Interface` or `IPv6Interface` | The prefix length is preserved, including `/32` and `/128`. |
| `uuid` | `uuid.UUID` | A UUID `str` or the 16 `bytes` of `UUID.bytes` also binds. |
| `numeric` | `decimal.Decimal` | `Decimal`, `int`, `float`, and `str` parameters bind. A `float` takes its shortest decimal form, which can differ from a PostgreSQL `float8` to `numeric` cast. |
| `json`, `jsonb` | Decoded Python value | Dictionaries, lists, and numbers bind directly without codec registration. A `str` is JSON text, so existing `json.dumps(...)` arguments keep working. `Json(None)` binds JSON `null` rather than SQL `NULL`. |
| range types | `gres.Range` | `lower`, `upper`, `bounds`, and `is_empty`. |
| `point` | `gres.PgPoint` | `.x` and `.y`; unpacks as `x, y` like asyncpg's `Point`, but is not a `tuple`. A `(x, y)` tuple parameter is accepted. |
| `box` | `gres.PgBox` | `.lower` and `.upper`, and unpacks in that order: asyncpg's `Box` unpacks as `high, low`. |
| `line`, `lseg` | `gres.PgLine`, `gres.PgLineSegment` | Unpack as `a, b, c` and `start, end` (asyncpg: `A, B, C` and `p1, p2`). |
| `circle` | `gres.PgCircle` | Use `.center` and `.radius` or `case PgCircle(center, radius):`. Tuple unpacking is not supported. |
| `path`, `polygon` | `gres.PgPath`, `gres.PgPolygon` | Sequences of `PgPoint` like asyncpg's; `closed` replaces `is_closed`. |

[Types and adapters](guide/types.md) covers every type and the `Decoding` options that select other representations.

## From asyncpg

`fetchrow` returns the first row and `fetchval` returns one field of that row (the first by default). Both return `None` for no rows. If several rows can match and you only want the first, use `ORDER BY … LIMIT 1` in your `SELECT`. Leave off the limit if extra rows should raise an error.

Gres's `scalar()` requires exactly one result column. Select just that column, or keep a multi-column query and extract the field yourself:

With an open connection `db`, select the first row and then read its first field:

```{.python .partial data-min-python="3.14"}
limit = 2
sql = (
    t'SELECT i, i + 1 FROM generate_series(1, {limit}::int) AS i '
    t'ORDER BY i LIMIT 1'
)
row = await db.fetch_optional(sql, row=tuple)
value = None if row is None else row[0]  # 1
```

| asyncpg | Gres |
| --- | --- |
| `await asyncpg.connect(dsn)` | `async with Connection(dsn) as db` |
| `await asyncpg.create_pool(dsn, max_size=10)` | `async with Pool(dsn, max_size=10) as pool` |
| `async with pool.acquire() as conn` | `async with pool.connection() as db`, or call query methods on the pool |
| `conn.fetch(sql, a, b)` | `db.fetch_all(sql, (a, b))` |
| `conn.fetchrow(sql, a)` | `db.fetch_optional(sql, (a,))` for at most one row |
| `conn.fetchval(sql, a)` | `db.fetch_optional(sql, (a,), row=scalar())` for one column and at most one row |
| `conn.execute(sql, a)` returning a status string | `command = await db.execute(sql, (a,))` returns a `Command`. For a delete, replace `status == 'DELETE 0'` with `command.row_count == 0`. The status string is `command.tag`. |
| `conn.executemany(sql, rows)` | `db.execute_many(sql, rows)` |
| `async with conn.transaction()` | `async with db.transaction() as tx` |
| `conn.cursor(sql)` | `async with db.stream(sql) as rows`, then `async for row in rows` |
| `await conn.prepare(sql)` | `async with db.prepare(sql) as query` |
| `conn.copy_records_to_table(table, records=rows)` | `db.copy_from_rows(table, rows, columns=[...])` |
| `conn.add_listener(channel, callback)` | `async with pool.listen(channel) as events`, then `async for event in events`. [Listening](guide/notifications.md) reserves one pool slot or takes exclusive use of a standalone connection. |
| `conn.set_type_codec(...)` | `adapters=[Codec(...)]` on the connection, pool or call |

For dynamic SQL, use [SQL composition](guide/composition.md) to combine optional predicates and quote identifiers without renumbering placeholders by hand.

## From Psycopg 3

Psycopg starts a transaction implicitly by default. Gres uses autocommit: outside `transaction()`, each `execute()` commits independently. If several writes must succeed or fail together, use `async with db.transaction() as tx` and run each write with `await tx.execute(...)`.

For example, a Django `atomic()` block cannot roll back a COPY on a separate Gres connection. Migrate the whole transaction together or keep the original driver for that operation.

`cur.fetchone()` consumes the next row of an existing result, or returns `None` when exhausted. Each Gres fetch runs the query again. To consume successive rows, [stream](guide/bulk.md) once and iterate. For a single lookup, use `fetch_optional` if a missing row is valid or `fetch_one` if exactly one row must exist.

| Psycopg 3 | Gres |
| --- | --- |
| `await AsyncConnection.connect(conninfo)` | `async with Connection(conninfo) as db` |
| `AsyncConnectionPool(conninfo, max_size=10)` | `Pool(conninfo, max_size=10)` |
| `%s` and `%(name)s` placeholders | `$1` and `$name` |
| `cur.execute(sql, params)` then `cur.fetchall()` | `db.fetch_all(sql, params, row=tuple)` to keep Psycopg's default tuple rows |
| `cur.execute(sql, params)` then repeated `cur.fetchone()` | `async with db.stream(sql, params, row=tuple) as rows`, then `async for row in rows` |
| `row_factory=dict_row`, `class_row(Model)` | The default, and `row=Model` for named fields. |
| `row_factory=scalar_row` | `row=scalar()`; select exactly one column. |
| `cur.executemany(sql, rows)` | `db.execute_many(sql, rows)`, which commits on its own outside a transaction |
| `conn.transaction()` | `async with db.transaction() as tx`; nest `tx.transaction()` for a savepoint |
| `cur.copy('COPY t FROM STDIN')` | `db.copy_in('COPY t FROM STDIN', chunks)` for bytes, or `copy_from_rows` and `copy_from_arrow` for typed input |
| `cur.stream(sql)` | `async with db.stream(sql) as rows` |
| `LISTEN` then `conn.notifies()` | `async with pool.listen(channel) as events` subscribes and reserves one pool slot |
| `psycopg.sql.SQL`, `Identifier` | `gres.Query`, `gres.Identifier`; see [SQL composition](guide/composition.md) |

For async SQLAlchemy 2.1+, install `gres[sqlalchemy]` and change the URL scheme to `postgresql+gres`. See the [SQLAlchemy dialect](guide/sqlalchemy.md).

## From pgvector-python and Shapely {#pgvector-python-and-shapely-values}

For a pgvector-python value `v`, bind `gres.HalfVector(v.to_numpy())` for `halfvec` or `gres.SparseVector(v.indices(), v.values(), dimensions=v.dimensions())` for `sparsevec`. Sparse indices stay zero-based. See [vector types and parameters](guide/types.md#pgvector).

For a Shapely geometry `shape`, bind `gres.EwkbGeometry(shapely.to_wkb(shape, include_srid=True))` to a PostGIS `geometry` parameter. `include_srid=True` carries the SRID already on `shape`; it does not assign a coordinate reference system or transform coordinates. For raw WKB or EWKB bytes, wrap the bytes directly. Use `gres.EwkbGeography` instead for `geography`, with coordinates and SRID appropriate to that type. See [exact EWKB transport](guide/spatial.md#exact-ewkb-transport).

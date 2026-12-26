---
description: Stream PostgreSQL query results, read Apache Arrow record batches for PyArrow, Polars, pandas, and DuckDB, and load tables with binary COPY.
---

# Streaming, Arrow and COPY

| Task | Method |
| --- | --- |
| Read rows incrementally | [`stream`](#stream-query-results) |
| Collect a complete Arrow table | [`fetch_arrow`](#fetch-an-arrow-table) |
| Read Arrow batches incrementally | [`stream_arrow`](#stream-arrow-record-batches) |
| Load Python records | [`copy_from_rows`](#import-python-rows-with-binary-copy) |
| Load Arrow, Polars, or pandas data | [`copy_from_arrow`](#import-arrow-batches-with-binary-copy) |
| Transfer raw CSV, text, or binary `COPY` bytes | [`copy_in` and `copy_out`](#copy-input-and-output) |

See [Arrow column types](types.md#arrow-column-types) for the PostgreSQL-to-Arrow mapping, or [copy a query between connections](#copy-a-query-between-connections) to compare all three streaming paths.

Examples use the async API. With [`SyncConnection` or `SyncPool`](connections.md#synchronous-api), use `with` and `for` without `async`, omit `await`, and pass synchronous iterables to `COPY`.

## Stream query results

Use an open connection `db` to a database with `station(id int, name text)`:

```{.python .partial}
async with db.stream('SELECT id, name FROM station ORDER BY id') as rows:
    async for row in rows:
        print(row['id'], row['name'])
```

- Accepts the same [`row=` shapes](queries.md#row-shapes) as `fetch_all` and holds the session until the `async with` block exits.
- A conversion error consumes that row. If you catch it inside the stream context, the next pull reads the following row. Gres wraps a converter’s `StopAsyncIteration` (`StopIteration` for sync streams) in `RuntimeError` so a loop cannot mistake it for the end of the result.
- Without `fetch_size`, PostgreSQL runs the query to completion; exiting early drains unread rows within `cleanup_timeout` or retires the session.
- Pass `fetch_size=n` to use a resumable portal when you may break early and keep the transaction open.
- Breaking early from `INSERT ... RETURNING` does not cancel the insert; wrap in `transaction()` when downstream success governs commit.
- For `stream` and `stream_arrow`, `timeout=seconds` bounds the whole stream, including consumer pauses and conversion. Synchronous conversion can finish late, but Gres raises `TimeoutError` instead of delivering the late row or batch. No more values are available after expiry.
- Omitting `timeout` applies `operation_timeout` separately to opening the stream and each refill. `timeout=None` disables that limit. An enclosing transaction deadline still bounds the whole stream in either case.

## Fetch an Arrow table

[`fetch_arrow`][gres.Executor.fetch_arrow] returns an `arro3.core.Table` from a pool,
connection, or transaction. The table retains the schema and batch buffers without
copying and outlives the session. Convert it to PyArrow with `pyarrow.table(table)`.
See [`stream_arrow`](#stream-arrow-record-batches) for schema overrides and
[GeoArrow](spatial.md#geoarrow-and-copy) for PostGIS columns.

## Stream Arrow record batches

Count missing readings in Polars one batch at a time. An empty result yields no batches, so the count stays zero.

Use an open connection `db` to a database with `reading(station int, at timestamptz, value float8)`:

```{.python .partial}
import polars as pl

missing = 0
async with db.stream_arrow('SELECT value FROM reading') as stream:
    async for batch in stream:
        missing += pl.DataFrame(batch)['value'].null_count()
print(missing)
```

`stream_arrow` yields `arro3.core.RecordBatch` objects without building Python rows. Before converting to a dictionary with `to_pydict()`, alias duplicate column names in SQL to avoid losing values: `orders.id AS order_id, customers.id AS customer_id`.

- `stream.schema` is available immediately on context entry, even for empty results. Delivered batches outlive the connection.
- `fetch_size` controls portal row fetches, not byte size.
- `schema=` overrides the whole projection schema or maps column names to Arrow types/fields from [arro3](https://kylebarron.dev/arro3/latest/), PyArrow, or any [Arrow PyCapsule](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html) provider. See [Arrow column types](types.md#arrow-column-types) and [GeoArrow](spatial.md#geoarrow-and-copy).

Arrow consumers:

- [PyArrow](https://arrow.apache.org/docs/python/): `pyarrow.record_batch(batch)`
- [Polars](https://docs.pola.rs/): `polars.DataFrame(batch)`
- pandas: `pyarrow.record_batch(batch).to_pandas(types_mapper=pandas.ArrowDtype)` (preserves nullable `int64`)
- NumPy (with `numpy` installed): `table.column('value').to_numpy()` copies numeric values into one array. Fill or filter nulls first (for example, `COALESCE(value, 0)` in SQL). For an empty table (`table.num_rows == 0`), create an empty array of the desired dtype instead.
- [DuckDB](https://duckdb.org/docs/): register an `arro3.core.Table` built from the batches

For a round trip to PostgreSQL, keep the original batches with their PostgreSQL and GeoArrow field metadata.

With a synchronous connection, you can pass the [`SyncArrowStream`][gres.SyncArrowStream] directly to Polars, PyArrow, DuckDB, or `arro3.core.RecordBatchReader.from_arrow(stream)`. They can pull batches through the Arrow C stream interface without copying the buffers. Consume the stream inside the `with` block.

## Import Python rows with binary COPY

Use the same `reading` table and open connection `db`:

```{.python .partial}
import datetime as dt

now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
done = await db.copy_from_rows(
    'reading',
    [(1, now, 2.5), (1, now + dt.timedelta(hours=1), None)],
    columns=['station', 'at', 'value'],
)
assert done.row_count == 2
```

`copy_from_rows` takes an iterable or async iterable of records. Pass `columns=` as a list or tuple of destination names:

- Mappings supply values by key.
- Named tuples supply values by attribute name, as do dataclass, attrs, pydantic and msgspec records.
- Other sequences supply values by index in `columns` order. A bare string supplies characters, and a view such as `memoryview(b'AB')` supplies integers. For one row with a single field, use `[(value,)]`.

Omitted table columns use their defaults; `None` is SQL `NULL`.

When loading rows from `stream`, [choose decoding on the source](#copy-a-query-between-connections) before copying JSON or arrays. The default Python values can lose information.

- Values follow [parameter conversions](types.md#everyday-types). Because binary `COPY` bypasses server text parsing, Gres parses `str` inputs for non-text columns (UUIDs, numbers, PostgreSQL text forms, and ISO 8601 `T`/`Z` timestamps) locally, raising `EncodingError` on invalid text before sending.
- Gres pulls records on the calling task once PostgreSQL accepts the `COPY` and encodes each row before pulling the next, so a producer may reuse a mutable record.
- Each call is one atomic `COPY` statement. Standalone calls commit before returning. Inside a transaction, the caller controls commit.

## Import Arrow batches with binary COPY

Use open connection `db` with `reading` and `reading_archive` tables, both with columns `(station int, at timestamptz, value float8)`:

```{.python .partial}
table = await db.fetch_arrow(
    'SELECT station, at, value FROM reading WHERE station = 1'
)
done = await db.copy_from_arrow('reading_archive', table)
assert done.row_count == table.num_rows
```

`copy_from_arrow` accepts a record batch, table/stream exporting the Arrow C stream interface, iterable of batches, or async iterable (such as an open `stream_arrow`).

- Source fields match table columns by name in any order (omitted columns keep defaults). Pass optional `columns` as a list or tuple of names to write a subset of source fields.
- COPY requires at least one column. Inferring columns from a zero-field schema raises `ValueError`, even if the source has no rows. An empty iterable with no schema and no explicit `columns` returns `COPY 0`.
- A string `table` is a single table name (including literal dots); use `Identifier('app', 'events')` for schema-qualified tables.
- Struct fields match composite attributes by name. Array columns accept `list`/`large_list` (rectangular nested lists; leaf nulls allowed, intermediate nulls rejected) or the array struct from `stream_arrow` to preserve lower bounds. `uuid` columns accept `arrow.uuid` or UUID strings.
- Standalone calls commit before returning `Command`; `timeout` covers checkout, source schema discovery (including the first batch when needed), `BEGIN`, transfer, and `COMMIT` (`timeout=None` disables it).

The destination session is busy from schema discovery through transfer. If the source needs to run SQL, use a separate connection. Gres buffers one source batch at a time; keep batch buffers immutable until the next batch is requested or transfer ends.

With the async API, synchronous iterables run on a worker thread (use an async iterable if production requires the event loop). Cancellation cannot interrupt a running synchronous callback. During schema discovery, the worker releases the source when that callback returns, independently of the connection. During transfer, `aclose()` waits up to `cleanup_timeout` for the callback to exit.

## Copy a query between connections

The reader holds its session throughout the load, so the writer needs a separate connection.
Use Python rows for per-record transformations, Arrow batches to preserve field metadata,
or raw COPY to transfer matching PostgreSQL types without decoding.
The example writes the same row three ways.

For Python rows, set `json='document'` and `arrays='exact'` **on the reader**.
This preserves array lower bounds and decimal precision, and distinguishes JSON `null`
from SQL `NULL` and the JSON string `"42"` from the number `42`.

```python
import asyncio
from gres import Connection, Decoding, Identifier, Query, join


async def main() -> None:
    async with Connection() as source, Connection() as target:
        await source.execute(
            'CREATE TEMP TABLE events(doc jsonb, ids int[])'
        )
        await source.execute(
            "INSERT INTO events VALUES ('null', '[0:1]={7,8}')"
        )
        await target.execute(
            'CREATE TEMP TABLE archive(doc jsonb, ids int[])'
        )
        columns = ('doc', 'ids')
        projection = join(map(Identifier, columns))
        query = Query('SELECT $fields FROM events', {'fields': projection})

        decoding = Decoding(json='document', arrays='exact')
        async with source.stream(query, decoding=decoding) as rows:
            await target.copy_from_rows('archive', rows, columns=columns)

        async with source.stream_arrow(query) as batches:
            await target.copy_from_arrow('archive', batches)

        export = Query('COPY ($q) TO STDOUT (FORMAT binary)', {'q': query})
        async with source.copy_out(export) as chunks:
            await target.copy_in(
                'COPY archive ($fields) FROM STDIN (FORMAT binary)',
                chunks,
                params={'fields': projection},
            )

        saved = await target.fetch_all(
            'SELECT doc::text, ids::text FROM archive', row=tuple
        )
        assert saved == [('null', '[0:1]={7,8}')] * 3


asyncio.run(main())
```

## COPY input and output

Use [`stream`](#stream-query-results) to export typed Python rows from a `SELECT`,
or [`stream_arrow`](#stream-arrow-record-batches) to export Arrow record batches.
[`copy_out`][gres.Executor.copy_out] is for consumers that expect PostgreSQL's
raw COPY format, such as a file or another database's `COPY FROM STDIN`.

Open `source` and `target` connections to databases that both contain `station`:

```{.python .partial}
export = 'COPY station TO STDOUT (FORMAT binary)'
async with source.copy_out(export) as chunks:
    await target.copy_in('COPY station FROM STDIN (FORMAT binary)', chunks)
```

- `copy_in(sql, chunks)` feeds an iterable or async iterable of readable buffers to `COPY ... FROM STDIN`. Pass `[data]` for one buffer. Gres pulls chunks on demand; chunks may split rows or UTF-8 characters. A producer exception aborts the `COPY` and re-raises.
- `copy_out(sql)` yields owning `bytes` chunks that may split rows. In binary format, the stream includes the PostgreSQL binary COPY header, tuple framing, and trailer. Exiting early drains a bounded amount or discards the connection; pass `timeout=` only to bound the whole export.
- `COPY` rejects bound parameters; substitute identifiers and constants with `Identifier`, `Query`, and `Literal` (e.g. `copy_out('COPY (SELECT $n::int) TO STDOUT', {'n': Literal(7)})`; `copy_in` accepts the same via `params=`).

If cancellation or a deadline interrupts the producer, `copy_in`, `copy_from_rows`, and `copy_from_arrow` abort the load. **Once Gres sends the end of input, cancellation no longer guarantees rollback.**

Gres can discard a queued chunk before writing starts. An interrupted mid-frame write closes the session. Otherwise Gres allows `cleanup_timeout` to resynchronize with PostgreSQL, including rolling back its own transaction. Failed or interrupted cleanup closes the session. Roll back any enclosing transaction or savepoint before continuing.

### Export JSON with COPY

PostgreSQL 19 adds `FORMAT json` (newline-delimited JSON objects, or one JSON array with `FORCE_ARRAY`) to [`COPY TO`](https://www.postgresql.org/docs/19/sql-copy.html). `COPY FROM` does not accept JSON.

Use an open PostgreSQL 19 connection `db` to a database with `station(id int, name text)`:

```{.python .partial}
import json

output = bytearray()
async with db.copy_out('COPY station TO STDOUT (FORMAT json)') as chunks:
    async for chunk in chunks:
        output += chunk
stations = [json.loads(line) for line in output.splitlines()]
```

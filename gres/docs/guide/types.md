---
description: PostgreSQL type mappings for Python and Arrow, exact decoding, custom adapters and codecs, and type metadata after migrations.
---

# Types and adapters

PostgreSQL infers each parameter's type from the SQL. Gres uses native binary codecs to encode Python values for that type, including values inside arrays, composites, and [Arrow batches](bulk.md).

## Everyday types

The Python result is the default decoded value, before [typed column conversions](queries.md#column-conversions). A result annotation doesn't change how Gres binds parameters.

| PostgreSQL | Python result | Also accepted as a parameter |
| --- | --- | --- |
| `boolean` | `bool` | |
| `smallint`, `integer`, `bigint` | `int` | whole `float` such as `3.0` (fractions are rejected) |
| `real`, `double precision` | `float` | `int` |
| `numeric` | `decimal.Decimal` (exact digits, never rounded to the active decimal context) | `int`, `str`, or `float` in its shortest decimal form, which can differ from PostgreSQL's `float8` to `numeric` cast |
| `text`, `varchar`, `char` | `str` | |
| `bytea` | `bytes` | any byte buffer |
| `uuid` | `uuid.UUID` | 16 `bytes` (`UUID.bytes`) |
| `json`, `jsonb` | decoded `dict`, `list`, `str`, number, `bool`, or `None` | JSON text as `str` or UTF-8 `bytes`; `Json(value)` for a JSON string or `null` |
| arrays | nested `list` | rectangular lists and tuples, NumPy arrays, or `Array` for explicit shape and bounds |
| enums | label `str` | Python `Enum` with `EnumBinding` |
| `date` | `datetime.date` | `PgDate` |
| `timestamp` | naive `datetime.datetime` | `PgTimestamp` |
| `timestamptz` | UTC `datetime.datetime` | any aware `datetime`, `PgTimestamp` |
| `time`, `timetz` | `datetime.time` | `PgTime` |
| `interval` | `gres.Interval` | `datetime.timedelta` |
| `inet`, `cidr` | `ipaddress` interface or network | `ipaddress` addresses |
| ranges, multiranges | `Range`, `MultiRange` | |

- Every parameter except `bytea` also accepts a `str` in PostgreSQL's text input form (e.g. `'7 days'`, `'192.0.2.0/24'`, `'2026-01-31T12:00:00Z'`, UUID strings).
- NumPy scalars bind as their Python equivalents. SQL `NULL` is `None`.
- Keep mutable parameter values (including writable buffers and aliases) unchanged while an operation runs. Immutable values can be shared across event loops.

## Exact representations

If the default decoder cannot represent a value, such as a date in year 10000, it raises `DecodingError` before a column constructor can run. Set [`Decoding`](../api/types.md#gres.Decoding) on a `Connection`, `Pool`, or individual call. Unset fields inherit the connection policy.

| `Decoding` field | Default | Alternative | Use for |
| --- | --- | --- | --- |
| `temporal` | `'standard'` (`datetime` types) | `'exact'` (`PgDate`, `PgTimestamp`, `PgTime`, `Infinity`) | BC dates, years > 9999, infinity, `24:00` |
| `arrays` | `'list'` (nested lists) | `'exact'` (`Array` with dimensions and lower bounds) | lower bounds other than `1` |
| `json` | `'parsed'` (Python values) | `'document'` (`JsonDocument`) | JSON `null` vs. SQL `NULL`, exact decimals |
| `geometry` | `'gometry'` (gometry objects) | `'exact'` (`EwkbGeometry`, `EwkbGeography`) | raw EWKB, or no `gometry` installed |
| `unknown` | `'value'` (`PgValue`) | `'error'` (reject before running) | disallowing unmapped types |

`stream_arrow` takes `temporal=` and `geometry=` directly; see [Arrow column types](#arrow-column-types).

## JSON and JSONB

Gres binds and decodes `json` and `jsonb` identically:

- Dictionaries, lists, booleans, and finite numbers (including `Decimal` with full precision) bind directly.
- A `str` or UTF-8 `bytes` value is treated as JSON source text parsed by PostgreSQL (invalid JSON raises `DataError`).
- Use [`Json`](../api/types.md#gres.Json) to bind `Json('text')` as the JSON string `"text"` or `Json(None)` as JSON `null`. Bare `None` sends SQL `NULL`.
- On read, integer tokens become `int`; tokens with a decimal point or exponent become `float`. Overflow and underflow to zero raise `DecodingError`. For duplicate object keys, the last value wins. [Collection annotations](queries.md#collections-and-nullable-fields) leave JSON contents unchanged: `scalar(list[int])` reads `["2"]` as `['2']`, not `[2]`.
- `Decoding(json='document')` returns `JsonDocument` for JSON values and `None` for SQL `NULL`. `scalar(JsonDocument)` alone doesn't recover the original text from a parsed value. Use `decode(numbers='decimal')` to parse fractional and exponent tokens as `Decimal`. `JsonDocument.text` holds the server's text: `jsonb` can rewrite numbers and discards whitespace and duplicate keys on storage.
- `jsonpath` binds and returns as `str`.

## Arrays

Bind lists or tuples for ordinary 1-based arrays. Use [`Array`][gres.Array] and `Decoding(arrays='exact')` when the lower bounds matter. On an open connection `db`, compare the two modes:

```{.python .partial}
from gres import Array, Decoding

sql = 'SELECT $1::integer[]'
print(await db.fetch_one(sql, ([11, None],), row=tuple))  # ([11, None],)
source = Array([11, None], lower_bounds=(0,))
(value,) = await db.fetch_one(
    sql, (source,), row=tuple, decoding=Decoding(arrays='exact')
)
print(value.lower_bounds)  # (0,)
```

- For multiple dimensions, use rectangular nested lists (up to six axes). `None` marks a SQL `NULL` element, not a null subarray. Any zero-length dimension becomes an empty array with no axes. The same shape rules apply to literals and row-based COPY.
- Use lists for axes if tuples are valid elements, such as tuples representing composites or `tid`. Wrap list-valued JSON elements in `Json`, or use flat elements with explicit `dimensions=` on `Array`.
- NumPy arrays and other top-level objects with `tolist()` bind directly. For other iterables, use `Array` or convert to a list in the desired order.
- List decoding rejects lower bounds other than 1. `Array.to_list()` discards lower bounds.
- For arrays containing `None`, bind a parameter instead of using `Literal` when `array_nulls=off`.
- Enum elements use labels and domain elements use their base type. Elements without a native codec return `PgValue`; to bind them, use one format per array (binary for `copy_from_rows`). PostGIS array elements can each have their own SRID; use `Decoding(geometry='exact')` for EWKB.

## Enums and composite types

```python
import asyncio
import enum
from gres import Connection, EnumBinding, Identifier, scalar


class Phase(enum.Enum):
    NEW = 1
    DONE = 2


async def main() -> None:
    phase = EnumBinding(
        Identifier('pg_temp', 'phase'),
        Phase,
        labels={Phase.NEW: 'new', Phase.DONE: 'done'},
    )
    async with Connection() as db:
        await db.execute(
            "CREATE TYPE pg_temp.phase AS ENUM ('new', 'done')"
        )
        label = await db.fetch_one(
            "SELECT 'done'::pg_temp.phase", row=scalar()
        )
        print(label)  # done
        value = await db.fetch_one(
            "SELECT 'done'::pg_temp.phase",
            row=scalar(Phase),
            adapters=(phase,),
        )
        assert value is Phase.DONE
        print(value)  # Phase.DONE


asyncio.run(main())
```

- Unbound enums read and bind as label strings. `EnumBinding` binds a schema-qualified `Identifier` to a Python `Enum` in scalar and array positions (`labels='value'`, `'name'`, or an explicit `{member: label}` mapping). Unknown labels raise `DecodingError`.
- Named composites return `dict`s unless you request a matching dataclass or register a binding. `CompositeBinding(Identifier('app', 'line_item'), Item, fields={'label': 'title'})` maps SQL attribute `label` to Python keyword or attribute `title`; pass `encode=` returning `{sql_attr: value}` to customize encoding. Explicit bindings take precedence over automatic construction.
- A `NULL` composite returns `None`, distinct from a composite whose fields are all `NULL`. Domains over composites preserve the composite layout, including in arrays.
- Pass bindings to `Connection(adapters=...)` or `Pool(adapters=...)`. Per-call `adapters=` replaces that set (`adapters=()` disables bindings for one call).
- Bindings match schema and type names exactly, independent of `search_path`. `Identifier('pg_temp', name)` matches the connection's temporary schema. In a session-mode pool, create and use temporary types on the same lease: returning the connection clears them. Behind a [transaction pooler](pools.md#pgbouncer-transaction-pooling), a lease alone does not pin a backend.
- Composite SQL constants work via `Literal(value, type=Identifier('app', 'line_item'))` when all fields have text encoders.

### Round-trip nested dataclasses

Bind a dataclass directly to a named composite parameter. Constructor keywords must match SQL attribute names, in any order. Gres uses the SQL type of each nested attribute to distinguish composites from JSON objects. To read a composite column, use `scalar(YourClass)` or annotate its field in a typed row.

```{.python data-min-python="3.14"}
import asyncio
from dataclasses import dataclass
from gres import Connection, scalar


@dataclass(frozen=True)
class Line:
    label: str
    quantity: int


@dataclass(frozen=True)
class Order:
    reference: str
    line: Line | None


async def main() -> None:
    async with Connection() as db:
        await db.execute('''
            CREATE TYPE pg_temp.line_data AS (label text, quantity integer);
            CREATE TYPE pg_temp.order_data AS (
                line pg_temp.line_data, reference text
            )
        ''')
        order = Order('A1', Line('tea', 5))
        assert await db.fetch_one(
            t'SELECT {order}::pg_temp.order_data', row=scalar(Order)
        ) == order
        orders = await db.fetch_one(
            t'SELECT {[order, None]}::pg_temp.order_data[]',
            row=scalar(list[Order | None]),
        )
        assert orders == [order, None]


asyncio.run(main())
```

Use `row=Order` for separate `line` and `reference` columns. The attributes of a named composite follow the same [column conversion rules](queries.md#column-conversions) as the outer row, even inside a PostgreSQL array. A JSON array of objects has no SQL attributes, so Gres doesn't construct `Order` instances from it.

Use `Array[Order | None]` with `Decoding(arrays='exact')` to retain dimensions and lower bounds. When decoding records as dataclasses, the inner `| None` is required to accept null elements. To accept a null column, put `| None` outside the collection type.

## Dates, times, and intervals

| PostgreSQL | Bind | `temporal='standard'` | `temporal='exact'` |
| --- | --- | --- | --- |
| `date` | `date` or `PgDate` | `date` | `PgDate` or `Infinity` |
| `timestamp` | naive `datetime` or `PgTimestamp` | naive `datetime` | `PgTimestamp` or `Infinity` |
| `timestamptz` | aware `datetime` or `PgTimestamp` | UTC `datetime` | `PgTimestamp` or `Infinity` |
| `time` | naive `time` or `PgTime` | `time` | `PgTime` (including `PgTime(24)`) |
| `timetz` | fixed-offset `time` or `PgTime` | `time` with offset | `PgTime` with `utc_offset` |
| `interval` | `Interval` or `timedelta` | `Interval` | `Interval` or `Infinity` |

Use an open connection `db`:

```{.python .partial}
from gres import Decoding, Infinity

row = await db.fetch_one(
    "SELECT 'infinity'::timestamptz AS until, "
    "'4713-01-01 BC'::date AS origin",
    decoding=Decoding(temporal='exact'),
)
assert row['until'] is Infinity.POSITIVE
print(row['origin'])  # PgDate(-4712, 1, 1)
```

- `PgDate` uses astronomical year numbering (`0` is 1 BC). `PgDate.from_date()` rejects `datetime` with `TypeError` rather than truncating.
- Aware `datetime` values bind using their date- and `fold`-specific UTC offset. `PgTimestamp(date, time)` normalizes offsets to UTC; `to_datetime()` raises `OverflowError` outside years 1–9999.
- `timetz` requires a fixed UTC offset (never stripped or inferred from the session time zone). `PgTime(24)` represents `24:00:00` and raises `OverflowError` in `to_time()`. `PgTime.utc_offset` is whole seconds east of UTC (`timedelta(0)` differs from `None`).
- `Interval` keeps `months`, `days`, and `microseconds` independent (`Interval(days=1)` is a calendar day; `timedelta(days=1)` is 24 elapsed hours). `to_timedelta()` raises `ValueError` when `months != 0`; `timedelta` values outside signed 64-bit microseconds raise `OverflowError`.

## Ranges and multiranges

- Bind `Range(lower, upper, bounds='[)')` to a range column or explicitly cast the parameter. PostgreSQL canonicalizes discrete ranges: for `int4range`, `Range(1, 3, bounds='[]')` becomes `Range(1, 4)`. Gres does not reorder endpoints or merge `MultiRange` entries.
- `Range.empty()`, `Range()` (unbounded), and `None` (SQL `NULL`) are distinct; inside a `Range`, `None` marks an unbounded endpoint. `MultiRange` preserves element order and distinguishes empty from `NULL`.

## Network addresses and bit strings

- `inet` returns `IPv4Interface`/`IPv6Interface` (preserving host bits and prefix length); `cidr` returns `IPv4Network`/`IPv6Network`. Binding an interface with host bits (e.g. `192.0.2.7/24`) to `cidr` raises `EncodingError` — pass `.network`. IPv6 scope IDs are rejected.
- `macaddr` and `macaddr8` return 6 or 8 `bytes` (fixed-size binary in Arrow). A 6-byte value bound to `macaddr8` receives PostgreSQL's EUI-48 expansion.
- `BitString` accepts binary digit strings (`'101'`) or packed buffers with `bit_length=`, most-significant bit first with unused trailing bits zeroed. Equality and hashing include `bit_length`; indexing yields `bool` and slicing yields `BitString`.

## XML, text search, and catalog types

- **`xml`:** binds and returns as `str` (or Arrow string in `copy_from_arrow`), validated by PostgreSQL; store as `bytea` if original file bytes/encoding declarations must be preserved.
- **`tsvector`, `tsquery`:** bind and return as `str` (use SQL functions like `plainto_tsquery` for raw user input). Not accepted as binary COPY fields without a binary `PgValue` or binary `Codec`.
- **Catalog types:** `tid`/`ctid` maps to `(block, offset)`. OIDs (`regclass`, etc.), XIDs, and `pg_lsn` map to unsigned `int`. `int2vector`/`oidvector` map to `tuple[int, ...]`; bind empty vectors as parameters.

## Geometric types

PostgreSQL's built-in 2D types (`point`, `line`, `lseg`, `box`, `path`, `polygon`, `circle`) map to `PgPoint`, `PgLine`, `PgLineSegment`, `PgBox`, `PgPath`, `PgPolygon`, and `PgCircle` with float64 coordinates, no SRID, and no PostGIS/gometry dependency. For PostGIS types and `box2d`/`box3d`, see [PostGIS](spatial.md).

- Every geometric value is immutable and hashable, matches positionally (`case PgCircle(PgPoint(x, y), radius):`, `case PgPath(points, closed=True):`), and supports `copy.replace()`, which applies the constructor's checks again.
- Values whose fields share a type unpack in that order: `x, y = point`, `a, b, c = line`, `start, end = segment`, `lower, upper = box`. A circle mixes a point and a radius, so read `.center` and `.radius` or match it.
- `PgPath` and `PgPolygon` are sequences of `PgPoint`. Slicing returns a tuple of points. `in`, `count()`, and `index()` match only `PgPoint` values.
- `PgBox` orders each axis independently (with `NaN` above finite ordinates). `PgPath` stays open unless `closed=True` even when endpoints repeat; paths and polygons require at least one point. `PgCircle` rejects negative radii; `PgLine` rejects `abs(a) <= 1e-6 and abs(b) <= 1e-6`.

## Extension types

### hstore

Gres recognizes `hstore` by catalog identity in any schema. It accepts `Mapping[str, str | None]` and returns `dict[str, str | None]`. A missing key differs from a key containing `None` or the string `'NULL'`. An empty mapping differs from SQL `NULL`.

### pgvector

- `vector`, `halfvec`, and `sparsevec` map to `Vector`, `HalfVector`, and `SparseVector`, discovered by catalog identity without NumPy or third-party packages.
- `Vector` (`float32`) and `HalfVector` (`float16`) implement sequence and read-only buffer protocols, reject non-finite values and raw `bytes`/`bytearray`, and own their storage after connection close. All three vector types are hashable, so they can key a dictionary or cache.
- `SparseVector({0: 1.5, 999999: -2.0}, dimensions=1000000)` uses 0-based indices in Python and Arrow (PostgreSQL's text syntax is 1-based), sorts indices, drops zeros, rejects duplicates, and keeps empty vectors distinct from `NULL`.
- `Literal(Vector(...))` resolves the installed extension type even outside `search_path`.

## Qualified PostgreSQL values

Columns without a native codec return `PgValue(data, type=Identifier(schema, name))` holding server text (SQL `NULL` stays `None`). Set `Decoding(unknown='error')` to reject them before execution.

- Bind a `PgValue` back to a parameter of the same qualified type (cast explicitly in standalone `SELECT`).
- Binary `PgValue` bytes go directly to the type's binary receive function, not `bytea`.

## Custom adapters and codecs

- **`Adapter`** transforms between Gres's native Python type for a SQL type and your application type, including inside arrays.
- **`Codec`** reads/writes raw PostgreSQL `'text'` or `'binary'` bytes (decoder receives a read-only `memoryview`; encoder returns a byte buffer). Binary row COPY requires a binary encoder; typed `Literal` requires a text encoder.
- **`column_adapters=`** overrides decoding for one query's result column by unique name or 0-based index (domains can decode their base type without changing SQL semantics).

Here the pool has a custom `Adapter`, `Codec`, and `CompositeBinding` registered:

```{.python .partial}
from dataclasses import dataclass
from gres import Adapter, Codec, CompositeBinding, Identifier, Pool


@dataclass(frozen=True)
class Money:
    cents: int


@dataclass(frozen=True)
class LineItem:
    title: str
    qty: int


money_codec = Codec(
    Identifier('app', 'cents'),
    Money,
    format='text',
    decode=lambda raw: Money(int(raw.tobytes())),
    encode=lambda m: str(m.cents).encode(),
)
item_binding = CompositeBinding(
    Identifier('app', 'line_item'), LineItem, fields={'label': 'title'}
)
tag_adapter = Adapter(
    Identifier('pg_catalog', 'jsonb'),
    frozenset,
    decode=frozenset,
    encode=list,
)
pool = Pool(adapters=(money_codec, item_binding, tag_adapter))
```

SQL `NULL` bypasses all adapter/codec callbacks. Arrow output uses its schema, not Python callbacks.

## Refresh type metadata after a migration

Gres caches custom type metadata per session. DDL issued directly on that session triggers an automatic refresh.

After an external migration **commits**, call `pool.invalidate_types()` on each worker's event loop or `db.invalidate_types()` on a standalone connection. Do the same for DDL inside a function such as `SELECT migrate()`.

Invalidation is synchronous. It sends no SQL and leaves active queries running. Idle and checked-out connections refresh on their next operation that needs the metadata. Session-affine connections also drop stale automatic statement signatures. For tracked proxies, see [PgBouncer transaction pooling](pools.md#pgbouncer-transaction-pooling).

- Gres detects `SET` commands (including `SET ROLE`) and changes PostgreSQL reports, such as `search_path` on PostgreSQL 18 and later. Invalidate manually if `set_config()` changes the role or a function changes `search_path` on a server that does not report it (such as PostgreSQL 17).
- Invalidation does not alter an active transaction snapshot, explicit `PreparedStatement` handles, or already-returned values. If invalidation races with encoding a modified composite, Gres raises `QueryShapeError` (`dispatch_state == 'not_sent'`).

## Arrow column types

`stream_arrow` emits these Arrow types, and `copy_from_arrow` accepts them back unless noted. Keep field metadata when round-tripping batches. SQL `NULL` is always an Arrow null.

| PostgreSQL | Default Arrow type | Notes |
| --- | --- | --- |
| `numeric(p,s)` | `decimal128` when finite values fit; exact decimal text otherwise | `numeric(2,-2)` -> `decimal128(4,0)`; `numeric(2,4)` -> `decimal128(4,4)` |
| `json`, `jsonb` | UTF-8 with `arrow.json` extension metadata | no Python object per row |
| `jsonpath`, `xml` | UTF-8 | no `arrow.json` metadata |
| `tsvector`, `tsquery` | UTF-8 with PostgreSQL type metadata | load with text COPY or `execute_many`, not `copy_from_arrow` |
| `uuid` | `arrow.uuid` on 16-byte fixed-size binary | |
| composites | struct with SQL field names | `NULL` record is a null struct; `copy_from_arrow` matches by name |
| arrays | struct of `values`, `dimensions`, `lower_bounds` | unmapped element types cannot round-trip via `copy_from_arrow` |
| `date` | `date32` | |
| `timestamp`, `timestamptz` | `timestamp[us]` (UTC for `timestamptz`) | overflow/infinity raises `DecodingError` |
| `time` | `time64[us]` | |
| `timetz` | struct of local microseconds and offset seconds | |
| `interval` | struct of `months`, `days`, `microseconds` | |
| ranges | struct of `empty`, `lower`, `upper`, `lower_inclusive`, `upper_inclusive` | multirange is a large list of these |
| `inet`, `cidr` | struct of packed address bytes and `uint8` prefix length | metadata distinguishes `inet` vs. `cidr` |
| `bit`, `varbit` | struct of packed `data` and `bit_length` | |
| geometric types | struct with named fields (`x`/`y`, `center`/`radius`, `points`/`closed`, etc.) | |
| `tid` | struct of unsigned `block` and `offset` | |
| `int2vector`, `oidvector` | large list of `int16` or `uint32` | |
| `hstore` | map of string to nullable string | duplicate keys rejected on import |
| `vector`, `halfvec` | fixed-size list when dimension is declared; large list otherwise | `halfvec` uses `float16` |
| `sparsevec` | struct of `dimensions`, `indices`, `values` | |
| `geometry`, `geography` | GeoArrow | see [Read PostGIS columns as GeoArrow](spatial.md#read-postgis-columns-as-geoarrow) |
| `box2d`, `box3d` | GeoArrow `geoarrow.box` | PostGIS lacks binary box input; cannot load with `copy_from_arrow` |
| other types | `large_utf8` with `gres.postgres.schema`, `.type`, `.format` metadata | not accepted by binary COPY |

Layout overrides (using `arro3.core.DataType` or any Arrow PyCapsule schema):

- **Exact temporal:** `stream_arrow(..., temporal='exact')` preserves infinities and `24:00` (`date` counts `days` from 2000-01-01 with `infinity` in `{-1, 0, 1}`).
- **Decimal storage:** `schema=` can request large string, `decimal128`, or `decimal256` for `numeric` (decimal types reject NaN/infinity/rounding; string keeps all values).
- **Nested lists for arrays:** request a list type of fixed rank (e.g. `DataType.large_list(DataType.list(DataType.int32()))`) when every value has that rank and 1-based bounds.
- **Native intervals:** `schema={'v': DataType.month_day_nano_interval()}` (rejects infinity, 64-bit nanosecond overflow, and sub-microsecond inputs on `copy_from_arrow`).
- **Wider vectors:** request `float32` elements for `halfvec` when downstream consumers lack `float16`.
- `copy_from_arrow` also accepts string, large string, and string view fields for `hstore`.

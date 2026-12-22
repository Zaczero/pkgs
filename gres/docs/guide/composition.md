---
description: Compose SQL with bound parameters, quoted identifiers, optional predicates, multi-row writes, and Python template strings.
---

# SQL composition

In a `Query` binding, a string is data. Use `Identifier` for a name, `Query` for a SQL fragment, and `Literal` for an inline constant.

```python
import asyncio
from gres import Connection, Query, and_, insert, scalar


def search(city: str | None = None, active: bool | None = None) -> Query:
    where = and_(
        {'city': city} if city is not None else None,
        {'active': active} if active is not None else None,
    )
    return Query(
        'SELECT name FROM station WHERE $where ORDER BY id',
        {'where': where},
    )


async def main() -> None:
    async with Connection() as db:
        await db.execute(
            'CREATE TEMP TABLE station('
            'id int PRIMARY KEY, name text, city text, active bool)'
        )
        stations = [
            {'id': 1, 'name': 'Harbour', 'city': 'Oslo', 'active': True},
            {'id': 2, 'name': 'Airport', 'city': 'Oslo', 'active': False},
            {'id': 3, 'name': 'Central', 'city': 'Bergen', 'active': True},
        ]
        await db.execute(insert('station', stations))
        oslo = search(city='Oslo', active=True)
        print(await db.fetch_all(oslo, row=scalar(str)))  # ['Harbour']
        active = await db.fetch_all(search(active=True), row=scalar(str))
        print(active)  # ['Harbour', 'Central']


asyncio.run(main())
```

## Fragments and bindings

Each `Query(sql, params)` snapshots its own [bindings](queries.md#parameter-binding) by mapping key (`$name`) or sequence index (`$1`). Nested fragments can reuse parameter names without collisions. For SQL text, `query.bind(params)` returns a new query with the named overrides or a replacement positional sequence. To change SQL structure, do this before [preparing the statement](queries.md#prepared-statements). Templates and helpers such as `insert()` capture their values and cannot be rebound.

`raw_sql(text, params)` wraps runtime SQL from trusted code (such as a migration file); it does not sanitize untrusted input.

## Names

Use [`Identifier`](../api/composition.md#gres.Identifier) for dynamic table, column, schema, or type names. Each argument is one quoted component:

- `Identifier('app', 'notes')` renders `"app"."notes"`.
- `Identifier('left.value')` renders `"left.value"` (a single column whose name contains a dot).

## Predicates and statements

| Helper | Builds |
| --- | --- |
| `and_(*parts)`, `or_(*parts)` | A parenthesized conjunction or disjunction. |
| `join(items, sep)` | Items separated by trusted SQL, such as a projection of `Identifier` values. |
| `assignments(changes)` | A `SET` list from column names to bound values or fragments. |
| `insert(table, records, columns=)` | A multi-row `INSERT` from mappings. Without `columns`, every record must have the first record's keys. |
| `values(records, columns=, alias=)` | An aliased `VALUES` relation with explicit SQL types, for `UPDATE ... FROM` and joins. Empty input yields a typed relation with no rows. |
| `cast(value, type)` | `CAST(value AS type)` with a bound value; `type` can be an `Identifier`. |

`and_()` and `or_()` rules:

- A mapping compares each column to its bound value; a `None` value becomes `IS NULL`.
- `None` operands are omitted; empty `and_()` is `TRUE` and empty `or_()` is `FALSE`.
- Plain strings raise `TypeError`; wrap trusted SQL fragments in `Query`.

## Inserts and updates

`insert()` takes one mapping or an iterable of mappings. Pass selected columns as a list or tuple of names: `columns=['id']` or `columns=('id',)`, not `columns='id'`. An empty mapping generates `DEFAULT VALUES`. To insert two rows of defaults, use `await db.execute_many(insert('events', {}), [(), ()])`.

`values()` takes one mapping or an iterable of records. Mappings and named tuples match by name; other sequences supply cells by index. Use `tuple(record)` to match a named tuple by position. `columns` is a mapping from names to SQL types.

In a positional row, a bare string supplies characters and a byte buffer such as `memoryview(b'AB')` supplies integers. `values('US', columns={'code': 'text'}, alias='v')` also iterates the outer string, yielding two one-character rows. Use `values([('US',)], columns={'code': 'text'}, alias='v')` for one row containing `US`.

`join()` iterates its input: `join('US')` binds `U` and `S`, while `join(['US'])` binds one value.

For an `UPDATE`, use `assignments()` for one set of changes or `values()` to vary them by row:

With the station table above and an open connection `db`:

```{.python .partial}
from gres import Query, assignments, values

changes = assignments({'city': 'Trondheim', 'active': False})
await db.execute(
    Query(
        'UPDATE station SET $changes WHERE id = $id',
        {'changes': changes, 'id': 3},
    )
)

renamed = values(
    [(1, 'Harbour East'), (2, 'Airport Express')],
    columns={'id': 'int', 'name': 'text'},
    alias='renamed',
)
await db.execute(
    Query(
        'UPDATE station AS s SET name = renamed.name'
        ' FROM $renamed WHERE s.id = renamed.id',
        {'renamed': renamed},
    )
)
```

`insert()` and `values()` send all rows in one statement; for larger loads, use [binary `COPY`](bulk.md#import-python-rows-with-binary-copy).

## Types and constants

Where SQL leaves a parameter's type ambiguous, cast it: `$1::app.phase` in SQL or `cast(value, Identifier('app', 'phase'))` in composed queries. Registering an [adapter](types.md#custom-adapters-and-codecs) changes conversion for that SQL type, not which type PostgreSQL selects.

Use `Literal(value)` only where PostgreSQL requires an inline constant rather than a bound parameter (such as `SET statement_timeout` or `WAIT FOR LSN`). Because it becomes part of the SQL text, its value can appear in query logs.

- Without `type=`, `Literal` accepts `None`, booleans, integers, floats, `Decimal`, strings, byte buffers (`bytea`), and `uuid.UUID`.
- `Literal(value, type=...)` encodes the value for that SQL type (e.g. `Literal({'enabled': True}, type='jsonb')`); PostgreSQL resolves the type name and enforces domain constraints and type modifiers.
- Statements whose literal types the database must resolve execute standalone rather than in a multi-statement script.
- A text `PgValue` works as a literal of its qualified type; bind a binary `PgValue` as a parameter.

## Template strings

On CPython 3.14+, [template strings](https://peps.python.org/pep-0750/) (`t'...'`) compose queries directly from locals: values bind as parameters while `Identifier`, `Query`, and `Literal` insert SQL structure.

Templates capture their own values. In `Query(template)` and direct calls such as `db.fetch_one(template)`, omit `params` or pass `None`. Supplying a separate set, even `()`, or calling `Query(template).bind(...)` raises `TypeError` before execution. Type checkers can flag `Query(template, params)` but may miss `db.fetch_one(template, params)`.

For values that vary across executions of a [prepared statement](queries.md#prepared-statements) or [batch](queries.md#batched-execution), use `$1` or `$name` placeholders. With a template, each empty parameter set repeats the captured values. A nonempty set raises `EncodingError`.

On CPython 3.14 or newer, use a template string with the same connection and table:

```{.python .partial data-min-python="3.14"}
from gres import Identifier, scalar

column, city = Identifier('name'), 'Oslo'
names = await db.fetch_all(
    t'SELECT {column} FROM station WHERE city = {city}', row=scalar(str)
)
```

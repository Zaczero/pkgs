---
description: Pool PostgreSQL sessions, run transactions with typed dataclass rows and error handling, and bulk-load with binary COPY.
---

# Quickstart

Open a PostgreSQL pool and read one row into a Python dataclass. The first
example needs a database you can connect to, but no tables.

Install [Gres](installation.md) and set `PGHOST`, `PGDATABASE`, and `PGUSER`.
If the server requires a password, use a password file or `PGPASSWORD`. For TCP
connections, Gres [verifies the server certificate](guide/connections.md#tls-and-authentication).

## Fetch a typed row

Run this on Python 3.14 or newer. The query selects literal values so you can run it against an empty database.

```{.python data-min-python="3.14"}
import asyncio
from dataclasses import dataclass

from gres import Pool


@dataclass
class Station:
    id: int
    name: str


async def main() -> None:
    station_id = 1
    async with Pool() as pool:
        station = await pool.fetch_one(
            t"SELECT {station_id}::int AS id, 'Harbour' AS name",
            row=Station,
        )
        print(station)  # Station(id=1, name='Harbour')


asyncio.run(main())
```

Save it as `stations.py` and run `uv run python stations.py`. `Pool()` reads
your connection settings on entry and opens more sessions as needed. Run
independent queries directly on the pool.

`row=Station` takes the named `id` and `name` columns. Without `row=`, Gres
returns a dictionary. For one column, use `row=scalar(int)` or the appropriate
scalar type. See [row shapes](guide/queries.md#row-shapes) for other choices.

### Positional placeholders

A template string (`t'...'`) sends Python values as query parameters. An
f-string inserts them into the SQL text instead, so don't use one for binding
values. On Python 3.11–3.13, replace each value interpolation with `$1`, `$2`,
and so on, and pass the values in a tuple. For example, replace the
`fetch_one` call above with:

```{.python .partial}
station = await pool.fetch_one(
    "SELECT $1::int AS id, 'Harbour' AS name",
    (station_id,),
    row=Station,
)
```

## Pool sessions, transactions, and typed rows

Use a [transaction](guide/queries.md#transactions-and-savepoints) when writes
must commit or roll back together. The next two examples need permission to
create temporary tables. Use `pool.connection()` to keep the same session
when you need a temporary table across transactions.

`transaction()` commits on normal exit and rolls back on exception. Here, `execute_many` inserts both accounts atomically. The attempted overdraft raises `CheckViolation`, so the second transaction leaves the balances unchanged.

```{.python data-min-python="3.14"}
import asyncio
from dataclasses import dataclass
from gres import Pool, errors


@dataclass
class Account:
    id: int
    balance: int


async def main() -> None:
    async with Pool() as pool:
        async with pool.connection() as db:
            async with db.transaction() as tx:
                await tx.execute(
                    'CREATE TEMP TABLE account('
                    'id int PRIMARY KEY, balance int CHECK (balance >= 0))'
                )
                await tx.execute_many(
                    'INSERT INTO account VALUES ($1, $2)',
                    [(1, 100), (2, 0)],
                )
            amount = 150
            account_id = 1
            try:
                async with db.transaction() as tx:
                    await tx.execute(
                        t'UPDATE account SET balance = balance - {amount}'
                        t' WHERE id = {account_id}'
                    )
            except errors.CheckViolation as error:
                print(error.constraint_name)  # account_balance_check
            accounts = await db.fetch_all(
                'SELECT id, balance FROM account ORDER BY id', row=Account
            )
    print(accounts[0])  # Account(id=1, balance=100)
    print(accounts[1])  # Account(id=2, balance=0)


asyncio.run(main())
```

## Import rows with COPY

On a standalone `Connection`, `copy_from_rows` loads 10,000 readings from a generator using PostgreSQL binary `COPY`:

```python
import asyncio
from gres import Connection, scalar


async def main() -> None:
    async with Connection() as db:
        await db.execute(
            'CREATE TEMP TABLE reading(sensor int, value float8)'
        )
        await db.copy_from_rows(
            'reading',
            ((n % 8, n / 10) for n in range(10_000)),
            columns=['sensor', 'value'],
        )
        count = await db.fetch_one(
            'SELECT count(*) FROM reading', row=scalar(int)
        )
        print(count)  # 10000


asyncio.run(main())
```

## Next steps

- [Queries and transactions](guide/queries.md): binding styles, row shapes, prepared statements, and nested transactions.
- [Errors and retries](guide/errors.md): diagnostics and retry safety.
- [Streaming, Arrow and COPY](guide/bulk.md): incremental row streams, Arrow batches, and binary `COPY`.

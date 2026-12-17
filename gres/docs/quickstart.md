---
description: Pool PostgreSQL sessions, run transactions with typed dataclass rows and error handling, and bulk-load with binary COPY.
---

# Quickstart

**Prerequisites:** Set `PGHOST`, `PGDATABASE`, and `PGUSER` for a role that can create temporary tables. If a password is required, use `PGPASSWORD` or a password file. Unix sockets do not use TLS; TCP connections verify the server by default. See [TLS and authentication](guide/connections.md#tls-and-authentication).

## Pool sessions, transactions, and typed rows

By default, `async with Pool()` opens and authenticates the first session on entry. The pool opens more sessions on demand. Run independent queries directly on the pool. For a temporary table, use `pool.connection()` to keep the same session across transactions.

`transaction()` commits on normal exit and rolls back on exception. Here, `execute_many` inserts both accounts atomically. The attempted overdraft raises `CheckViolation`, so the second transaction leaves the balances unchanged.

```python
import asyncio
from dataclasses import dataclass
from gres import Pool, errors


@dataclass
class Account:
    id: int
    balance: int


async def main() -> None:
    async with Pool(max_size=4) as pool:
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
            try:
                async with db.transaction() as tx:
                    await tx.execute(
                        'UPDATE account SET balance = balance - $1'
                        ' WHERE id = $2',
                        (150, 1),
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

Rows default to `dict`. Pass `row=Account` to match fields by name, `row=tuple[int, int]` by position, or `row=scalar(int)` for a single integer. The same [row shapes](guide/queries.md#row-shapes) work for ordinary queries, streams and prepared statements.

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

- [Queries and transactions](guide/queries.md) — binding styles, row shapes, prepared statements, and nested transactions.
- [Errors and retries](guide/errors.md) — diagnostics and retry safety.
- [Streaming, Arrow and COPY](guide/bulk.md) — incremental row streams, Arrow batches, and binary `COPY`.

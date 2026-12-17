---
description: Manage a gres.Pool in ASGI lifespans (FastAPI, Starlette, Litestar) and test with rolled-back transactions in pytest-asyncio.
---

# Web apps and testing

Type query helpers against [`Executor`](../api/queries.md#gres.Executor) to reuse them with a pool, a checked-out connection, or a transaction.

## ASGI lifespan

Open one pool per event loop in the application [lifespan](https://starlette.dev/lifespan/) and close it on shutdown. FastAPI, Starlette and Litestar all accept a lifespan context manager.

This FastAPI app and the tests below use `station(id int PRIMARY KEY, name text NOT NULL)`.

```python
# Partial: requires FastAPI and the station table.
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Request
from gres import Executor, Pool


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with Pool(max_size=20) as pool:
        app.state.pool = pool
        yield


app = FastAPI(lifespan=lifespan)


async def database(request: Request) -> Pool:
    return request.app.state.pool


async def find_station(
    db: Executor, station: int
) -> dict[str, object] | None:
    return await db.fetch_optional(
        'SELECT id, name FROM station WHERE id = $1', (station,)
    )


@app.get('/stations/{station}')
async def get_station(
    station: int, pool: Annotated[Pool, Depends(database)]
) -> dict[str, object]:
    row = await find_station(pool, station)
    if row is None:
        raise HTTPException(status_code=404, detail='Station not found')
    return row


@app.post('/stations/{station}/rename', status_code=204)
async def rename_station(
    station: int, name: str, pool: Annotated[Pool, Depends(database)]
) -> None:
    async with pool.transaction() as tx:
        command = await tx.execute(
            'UPDATE station SET name = $1 WHERE id = $2', (name, station)
        )
        if command.row_count == 0:
            raise HTTPException(status_code=404, detail='Station not found')
        await tx.execute(
            "SELECT pg_notify('stations', $1)", (str(station),)
        )
```

Run single queries directly on `pool`. Keep `pool.transaction()` inside the handler so a commit failure reaches the application before it sends a response. PostgreSQL delivers the [notification](notifications.md) only on commit.

When all `max_size` sessions are busy and `max_waiters` callers are queued, the pool raises `PoolBusyError` for new requests. Map it to HTTP 503.

## Testing with pytest-asyncio

Share a session-scoped pool and roll back each test's transaction on teardown. Both [pytest-asyncio](https://pytest-asyncio.readthedocs.io/) loop scopes must match the pool fixture's scope so tests and fixtures use the event loop that opened the pool:

```toml
# Configuration: pyproject.toml. Fixtures and tests share the session
# event loop that owns the pool.
[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "session"
asyncio_default_test_loop_scope = "session"
```

```python
# Partial: conftest.py and a test module. Set PGHOST, PGDATABASE and
# PGUSER for a test database with an empty station table.
from collections.abc import AsyncIterator

import pytest_asyncio
from gres import Pool, Transaction, scalar


@pytest_asyncio.fixture(scope='session')
async def pool() -> AsyncIterator[Pool]:
    async with Pool() as pool:
        yield pool


@pytest_asyncio.fixture
async def db(pool: Pool) -> AsyncIterator[Transaction]:
    async with pool.transaction() as tx:
        yield tx
        await tx.rollback()


async def test_rename(db: Transaction) -> None:
    await db.execute("INSERT INTO station VALUES (1, 'Harbour')")
    await db.execute("UPDATE station SET name = 'Port' WHERE id = 1")
    name = await db.fetch_one(
        'SELECT name FROM station WHERE id = 1', row=scalar(str)
    )
    assert name == 'Port'
```

Pass `db` to helpers that accept an `Executor`. Nested `transaction()` calls create savepoints that roll back with the fixture. For tests that need a separate session, such as `LISTEN`, use `pool` directly and clean up their tables or isolate databases per worker.

---
description: Open a PostgreSQL pool in a FastAPI lifespan and test the app against a database.
---

# Web apps and testing

Open a [`Pool`](../api/connections.md#gres.Pool) when your app starts, reuse
it in request handlers, and close it on shutdown. FastAPI, Starlette, and
Litestar all accept a lifespan context manager.

## ASGI lifespan

This FastAPI app looks up a station by ID and returns 404 if it is missing.
Use Python 3.14 or newer for template strings. If you're on an older Python,
[pass the query values separately](../quickstart.md#positional-placeholders).

```bash
uv add gres fastapi h2corn
```

Set `PGHOST`, `PGDATABASE`, and `PGUSER` for a development database, as in the
[Quickstart](../quickstart.md). Run this SQL there once:

```sql
CREATE TABLE station (id int PRIMARY KEY, name text NOT NULL);
INSERT INTO station VALUES (1, 'Harbour');
```

Save this as `app.py`:

```{.python .partial data-min-python="3.14"}
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from gres import Executor, Pool


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with Pool() as pool:
        app.state.pool = pool
        yield


app = FastAPI(lifespan=lifespan)


async def find_station(db: Executor, station_id: int) -> dict | None:
    return await db.fetch_optional(
        t'SELECT id, name FROM station WHERE id = {station_id}'
    )


@app.get('/stations/{station_id}')
async def get_station(station_id: int, request: Request) -> dict:
    row = await find_station(request.app.state.pool, station_id)
    if row is None:
        raise HTTPException(status_code=404, detail='Station not found')
    return row
```

```bash
uv run h2corn app:app
```

`GET http://127.0.0.1:8000/stations/1` returns `{"id":1,"name":"Harbour"}`.
The server opens one pool per event loop through `lifespan`.

Use the pool directly for independent queries. For writes that must succeed
together, use [`pool.transaction()`](queries.md#transactions-and-savepoints)
inside the handler so a commit failure occurs before it returns the response.
Helpers typed against [`Executor`](../api/queries.md#gres.Executor), like
`find_station`, can take a pool, a connection, or a transaction.

If all pool sessions are busy and the waiting queue is full, the pool raises
`PoolBusyError`. Map it to HTTP 503 rather than treating it as a missing row.

## Test the app {#testing-with-pytest-asyncio}

Point the app at a test database and run the same SQL setup there. Use
`TestClient` as a context manager so the test runs the app's lifespan and
closes the pool afterward.

```bash
uv add --dev pytest httpx2
```

Save this as `test_app.py` next to `app.py`:

```{.python .partial}
from fastapi.testclient import TestClient

from app import app


def test_get_station() -> None:
    with TestClient(app) as client:
        response = client.get('/stations/1')
        assert response.status_code == 200
        assert response.json() == {'id': 1, 'name': 'Harbour'}
        assert client.get('/stations/2').status_code == 404
```

Run `uv run pytest test_app.py`. This test only reads the database. For
integration tests of helpers that accept an `Executor`, pass them a
transaction and roll it back at teardown. The HTTP client and application
run on different event loops, so don't share a pool opened by the test with
the app.

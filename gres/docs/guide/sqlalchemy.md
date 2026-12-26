---
description: Use Gres's async and sync SQLAlchemy 2.1 dialects (postgresql+gres) and run migrations with Alembic.
---

# SQLAlchemy and Alembic

Gres ships an asyncio dialect and a native synchronous dialect (no `greenlet` required) for [SQLAlchemy 2.1+](https://docs.sqlalchemy.org/en/21/orm/extensions/asyncio.html) under the same `postgresql+gres` URL scheme.

```bash
uv add 'gres[sqlalchemy]'
```

## Run a query

=== "Async"

    ```python
    import asyncio
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine


    async def main() -> None:
        engine = create_async_engine('postgresql+gres://')
        try:
            async with engine.begin() as db:
                result = await db.execute(
                    text(
                        "SELECT name FROM (VALUES (1, 'Harbour'), (2, 'Airport'))"
                        ' AS s(id, name) WHERE id = :id'
                    ),
                    {'id': 1},
                )
                print(result.scalar_one())  # Harbour
        finally:
            await engine.dispose()


    asyncio.run(main())
    ```

=== "Sync"

    ```python
    from sqlalchemy import create_engine, text

    engine = create_engine('postgresql+gres://')
    try:
        with engine.begin() as db:
            result = db.execute(
                text(
                    "SELECT name FROM (VALUES (1, 'Harbour'), (2, 'Airport'))"
                    ' AS s(id, name) WHERE id = :id'
                ),
                {'id': 1},
            )
            print(result.scalar_one())  # Harbour
    finally:
        engine.dispose()
    ```

SQLAlchemy manages the pool and transactions. Use `AsyncConnection.stream()` for streaming and `begin_nested()` for savepoints.

Pass Gres options to `create_async_engine` or `create_engine` via `connect_args`. For PgBouncer transaction pooling, use `connect_args={'pool_mode': 'transaction'}`. The dialect applies isolation, read-only, and deferrable settings at each `BEGIN`, so they still apply if PgBouncer assigns a different backend.

## Use the Gres connection directly

For features SQLAlchemy has no API for, such as [`fetch_arrow` and `copy_from_arrow`](bulk.md) or [`listen`](notifications.md), take the underlying `Connection` or `SyncConnection` from a SQLAlchemy connection:

=== "Async"

    ```python
    import asyncio
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine


    async def main() -> None:
        engine = create_async_engine('postgresql+gres://')
        try:
            async with engine.begin() as conn:
                db = (await conn.get_raw_connection()).driver_connection
                await conn.execute(text('CREATE TEMP TABLE item(id int)'))
                await db.copy_from_rows('item', [(1,), (2,)], columns=['id'])
                table = await db.fetch_arrow('SELECT id FROM item')
                print(table.num_rows)  # 2
        finally:
            await engine.dispose()


    asyncio.run(main())
    ```

=== "Sync"

    ```python
    from sqlalchemy import create_engine, text

    engine = create_engine('postgresql+gres://')
    try:
        with engine.begin() as conn:
            db = conn.connection.driver_connection
            conn.execute(text('CREATE TEMP TABLE item(id int)'))
            db.copy_from_rows('item', [(1,), (2,)], columns=['id'])
            print(db.fetch_arrow('SELECT id FROM item').num_rows)  # 2
    finally:
        engine.dispose()
    ```

- SQLAlchemy still owns the connection: do not close it or keep it after the block.
- Calls join the transaction SQLAlchemy has begun. A connection from `engine.connect()` begins one at its first statement, so a direct call made before that commits on its own.
- `listen` requires a connection outside a transaction. Use one with `isolation_level='AUTOCOMMIT'`.

## Pydantic database URLs

Pydantic's [`PostgresDsn`](https://docs.pydantic.dev/latest/api/networks/#pydantic.networks.PostgresDsn), often used in FastAPI and SQLModel settings, accepts a fixed list of schemes and rejects `postgresql+gres://`. Declare a URL type that allows it:

```{.python .partial}
from typing import Annotated

from pydantic import UrlConstraints
from pydantic_core import MultiHostUrl

GresDsn = Annotated[
    MultiHostUrl,
    UrlConstraints(
        host_required=True,
        allowed_schemes=['postgres', 'postgresql', 'postgresql+gres'],
    ),
]
```

Or keep `postgresql://` in your configuration and choose the driver when you create the engine:

```{.python .partial}
from sqlalchemy import make_url
from sqlalchemy.ext.asyncio import create_async_engine

url = make_url(str(settings.database_url)).set(drivername='postgresql+gres')
engine = create_async_engine(url)
```

## Migrations with Alembic

Initialize [Alembic](https://alembic.sqlalchemy.org/en/latest/cookbook.html#using-asyncio-with-alembic) with `alembic init -t async migrations` for async applications or `alembic init migrations` for synchronous ones. Set the URL in `alembic.ini`; Gres reads the host, user, and password from the `PG*` environment variables:

```ini
sqlalchemy.url = postgresql+gres:///inventory?auto_prepare=false
```

`auto_prepare=false` forces fresh type inference on every statement, including those after `ALTER TABLE`. Once migrations commit, call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration) on running application pools or restart workers.

## Column types

The dialect converts native Gres values to the Python types SQLAlchemy expects:

| SQLAlchemy type | Python value | Note |
| --- | --- | --- |
| `Interval`, `postgresql.INTERVAL` | `datetime.timedelta` | Months count as 30 days (matching other PostgreSQL dialects). Use a Gres connection directly for exact `gres.Interval`. |
| `Uuid`, `postgresql.UUID(as_uuid=False)` | `uuid.UUID` or `str` | |
| `postgresql.HSTORE` | `dict[str, str | None]` | Requires the `hstore` extension. |
| `postgresql.INT4RANGE` and other range types | `postgresql.Range` | |
| `postgresql.INT4MULTIRANGE` and other multirange types | `postgresql.MultiRange` | |
| `JSON`, `JSONB` | Decoded JSON | Honors `json_serializer` and `json_deserializer` on the engine. |
| [GeoAlchemy2](https://geoalchemy-2.readthedocs.io/) `Geometry`, `Geography` | `geoalchemy2.WKBElement` | Spatial functions and table reflection work as with other PostgreSQL dialects. |

URL query parameters accept libpq settings plus `auto_prepare`, `open_timeout`, `operation_timeout`, `cleanup_timeout`, and `max_value_bytes` (e.g. `postgresql+gres://db.example/app?operation_timeout=5`).

## Errors

Catch SQLAlchemy exceptions and inspect the underlying `gres.errors.Error` via `error.orig`. For example, an `IntegrityError` wrapping `UniqueViolation` exposes `error.orig.sqlstate` and `error.orig.constraint_name`.

If the connection fails during commit, check `error.orig.transaction_outcome` before reconciling. See [Retry safety](errors.md#retry-safety).

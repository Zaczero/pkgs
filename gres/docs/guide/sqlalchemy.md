---
description: Use Gres's async SQLAlchemy 2.1 dialect (postgresql+gres) and run migrations with Alembic.
---

# SQLAlchemy and Alembic

Gres ships an asyncio dialect for [SQLAlchemy 2.1+](https://docs.sqlalchemy.org/en/21/orm/extensions/asyncio.html) under the `postgresql+gres` URL scheme.

=== "uv"

    ```bash
    uv add 'gres[sqlalchemy]'
    ```

=== "pip"

    ```bash
    pip install 'gres[sqlalchemy]'
    ```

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
                    'SELECT name FROM '
                    "(VALUES (1, 'Harbour'), (2, 'Airport')) "
                    'AS s(id, name) WHERE id = :id'
                ),
                {'id': 1},
            )
            print(result.scalar_one())  # Harbour
    finally:
        await engine.dispose()


asyncio.run(main())
```

SQLAlchemy manages the pool and transactions. Use `AsyncConnection.stream()` for streaming and `begin_nested()` for savepoints.

Pass Gres options to `create_async_engine` via `connect_args`. For PgBouncer transaction pooling, use `connect_args={'pool_mode': 'transaction'}`. The dialect applies isolation, read-only, and deferrable settings at each `BEGIN`, so they still apply if PgBouncer assigns a different backend.

## Migrations with Alembic

Initialize [Alembic](https://alembic.sqlalchemy.org/en/latest/cookbook.html#using-asyncio-with-alembic) with `alembic init -t async migrations`, then set the URL in `alembic.ini`:

```ini
# Configuration: alembic.ini. Host, user, and password come from PG*
# environment variables.
sqlalchemy.url = postgresql+gres:///inventory?auto_prepare=false
```

`auto_prepare=false` forces fresh type inference for each statement, including those after `ALTER TABLE`. After commit, call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration) on each Gres `Pool` in the application or restart workers.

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

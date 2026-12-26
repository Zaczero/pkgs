---
description: Connect to PostgreSQL, query typed data, stream Arrow batches, and run Gres in production.
---

# User guide

Examples use `asyncio`. For blocking calls, see the [synchronous API](connections.md#synchronous-api). For signatures and defaults, see the [API reference](../api/index.md).

## Connect and query

- [Connections](connections.md) — configuration precedence, TLS, multi-host routing, authentication, and session defaults.
- [Queries and transactions](queries.md) — binding parameters, choosing row shapes, preparing statements, and nesting transactions.
- [SQL composition](composition.md) — dynamic statements from `Query`, `Identifier`, optional predicates, and `Literal`.
- [Errors and retries](errors.md) — exception hierarchy, server and local diagnostics, and retry safety.
- [LISTEN and NOTIFY](notifications.md) — subscriptions, pattern matching, and reconnect catch-up.

## Data and types

- [Types and adapters](types.md) — Python and Arrow type mappings, exact representations, adapters, and schema refreshes.
- [Streaming, Arrow and COPY](bulk.md) — incremental row streams, Arrow record batches, and binary `COPY`.
- [PostGIS](spatial.md) — exact EWKB transport, GeoArrow, and computational geometry with gometry.

## Run in production

- [Pools and PgBouncer](pools.md) — session pooling, sizing, monitoring, and transaction-pooling proxies.
- [Observability](observability.md) — OpenTelemetry spans and metrics, and `gres.notice` logging.

## Integrate with your stack

- [Web apps and testing](applications.md) — pool lifetimes in ASGI apps and testing with FastAPI's `TestClient`.
- [SQLAlchemy and Alembic](sqlalchemy.md) — async and sync dialects and migrations.

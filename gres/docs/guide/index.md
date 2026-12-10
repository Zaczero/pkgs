---
description: Overview of the Gres guides — connections, queries, SQL composition, errors, types, pools and PgBouncer, Arrow and COPY, LISTEN/NOTIFY, PostGIS, web apps, observability, and SQLAlchemy.
---

# User guide

For signatures and defaults, see the [API reference](../api/index.md).

## Connect and query

- [Connections](connections.md) — configuration precedence, TLS, multi-host routing, authentication, and session defaults.
- [Queries and transactions](queries.md) — fetching rows, binding parameters, prepared statements, transactions, and retries.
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

- [Web apps and testing](applications.md) — ASGI lifespan management and rolled-back pytest fixtures.
- [SQLAlchemy and Alembic](sqlalchemy.md) — the async dialect and migrations.

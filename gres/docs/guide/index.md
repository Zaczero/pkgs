---
description: Overview of the Gres guides — connections, queries, SQL composition, errors, types, pools and PgBouncer, Arrow and COPY, LISTEN/NOTIFY, PostGIS, web apps, observability, and SQLAlchemy.
---

# Guide

Use these guides to connect Gres to your database, run queries, and work with PostgreSQL types. Look up signatures and defaults in the [API reference](../api/index.md).

| Guide | Topic |
| --- | --- |
| [Connections](connections.md) | Configuration precedence, TLS, multi-host routing, authentication, and session defaults. |
| [Queries and transactions](queries.md) | Fetching rows, binding parameters, prepared statements, transactions, and retries. |
| [SQL composition](composition.md) | Dynamic statements from `Query`, `Identifier`, optional predicates, and `Literal`. |
| [Errors and retries](errors.md) | Exception hierarchy, server and local diagnostics, and retry safety. |
| [Types and adapters](types.md) | Python and Arrow type mappings, exact representations, adapters, and schema refreshes. |
| [Pools and PgBouncer](pools.md) | Session pooling, sizing, monitoring, and transaction-pooling proxies. |
| [Streaming, Arrow and COPY](bulk.md) | Incremental row streams, Arrow record batches, and binary `COPY`. |
| [LISTEN and NOTIFY](notifications.md) | Subscriptions, pattern matching, and reconnect catch-up. |
| [PostGIS](spatial.md) | Exact EWKB transport, GeoArrow, and computational geometry with gometry. |
| [Web apps and testing](applications.md) | ASGI lifespan management and rolled-back pytest fixtures. |
| [Observability](observability.md) | OpenTelemetry spans and metrics, and `gres.notice` logging. |
| [SQLAlchemy and Alembic](sqlalchemy.md) | The async dialect and migrations. |

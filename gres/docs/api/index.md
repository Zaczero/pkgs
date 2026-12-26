---
description: Public Python API reference for Gres.
---

# API reference

Import classes, functions and type aliases such as [`TransactionOutcome`][gres.TransactionOutcome] from `gres`, and exceptions from `gres.errors`.

| Page | Use it for |
| --- | --- |
| [Connections and pools](connections.md) | Open a `Connection` or `Pool` (`SyncConnection` or `SyncPool` for blocking calls), share a `ConnectionConfig`, read `PoolStats`, and supply credentials through provider callbacks. |
| [Queries and results](queries.md) | The `Executor` and `SyncExecutor` methods shared by connections, pools, and transactions; `Transaction`, `PreparedStatement`, result objects, and notifications. |
| [SQL composition](composition.md) | Build statements from `Query`, `Identifier`, `Literal`, and the composition helpers. |
| [Types and adapters](types.md) | PostgreSQL value types, ranges, arrays, vectors, and the `Decoding`, `Codec`, and `Adapter` controls. |
| [PostGIS](spatial.md) | `EwkbGeometry`, `EwkbGeography`, and `SpatialParameter`. |
| [Errors](errors.md) | The `gres.errors` exception hierarchy. |

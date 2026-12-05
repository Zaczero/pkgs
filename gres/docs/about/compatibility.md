---
description: Python, PostgreSQL, platform and connection-pooler compatibility for Gres, and its versioning policy.
---

# Compatibility

Check which Python runtimes, PostgreSQL versions, and connection poolers you can use with Gres.

## Python

Gres supports CPython 3.11 and newer, including free-threaded builds, in the main interpreter only. Subinterpreters and other Python implementations are not supported. Each connection and pool belongs to the asyncio event loop that opened it.

## PostgreSQL

Gres is tested with PostgreSQL 19.0 and PostGIS 3.7.0 on Linux, macOS and Windows, and with pgvector on Linux and macOS. Older PostgreSQL releases are untested.

Gres requests protocol 3.2 and can fall back to 3.0. [Requiring protocol 3.2](../guide/connections.md#lifecycle-and-timeouts) disables that fallback. [OAuth authentication](../guide/connections.md#oauth-bearer-tokens) requires server support, available in PostgreSQL 18 and later.

Extension types are supported when the extension is installed in the database:

| Extension | Types |
| --- | --- |
| PostGIS | `geometry`, `geography` |
| pgvector | `vector`, `halfvec`, `sparsevec` |
| hstore | `hstore` |

PostgreSQL 19 additions work through ordinary calls: [JSON output from `COPY`](../guide/bulk.md#export-json-with-copy), [`WAIT FOR LSN` on a standby](../guide/connections.md#read-your-own-writes-from-a-standby), the `oid8` and `regdatabase` types, and [login warnings](../guide/observability.md#log-server-notices) such as an expiring password.

## Connection poolers

Direct connections and session pooling need no configuration. Behind PgBouncer transaction pooling, set `pool_mode='transaction'`; see [PgBouncer transaction pooling](../guide/pools.md#pgbouncer-transaction-pooling). `LISTEN` requires a direct connection or session pooling.

## Platforms

Gres supports Linux, macOS and Windows. Unix domain sockets are available on Linux and macOS.

## Versioning

Gres follows semantic versioning. Names exported from `gres` and `gres.errors` and their documented behavior are the public interface. Names beginning with an underscore, including the `gres._lib` extension module, can change in any release.

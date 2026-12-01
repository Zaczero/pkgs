---
description: Python, PostgreSQL, platform and connection-pooler compatibility for Gres, and its versioning policy.
---

# Compatibility

## Python

Gres supports CPython 3.11 and newer, including free-threaded builds, in the main interpreter only. Subinterpreters and other Python implementations are not supported. Each connection and pool belongs to the asyncio event loop that opened it.

## PostgreSQL

Gres supports PostgreSQL 19, 18 and 17: the major versions first released in 2024 or later that the PostgreSQL project still [maintains](https://www.postgresql.org/support/versioning/). The test suite runs against each of them with PostGIS and pgvector installed. Gres speaks protocol 3 and does not refuse an older server, but older servers are outside the tested range. Extension types are supported when the extension is installed in the database:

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

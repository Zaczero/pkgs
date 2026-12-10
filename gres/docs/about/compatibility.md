---
description: Python, PostgreSQL, platform and connection-pooler compatibility for Gres, and its versioning policy.
---

# Compatibility

Check which Python runtimes, PostgreSQL versions, and connection poolers you can use with Gres.

## Python and wheels {#python}

| Distribution | Coverage |
| --- | --- |
| Interpreter-specific wheels | Standard CPython 3.11+ and free-threaded CPython 3.14t+. |
| Stable-ABI wheels | One wheel per platform for standard and free-threaded CPython 3.15+, tagged `abi3` and `abi3t`. |

Gres runs in the main interpreter only. Each connection and pool belongs to the `asyncio` event loop that opened it.

## Platforms

Prebuilt wheels cover Linux (glibc and musl), macOS, and Windows on `x86-64-v2` and Arm64. Unix domain sockets are available on Linux and macOS.

## PostgreSQL

By default, Gres requests wire protocol 3.2 and falls back to 3.0 when the server does not support 3.2. [Requiring protocol 3.2](../guide/connections.md#lifecycle-and-timeouts) disables that fallback. [OAuth authentication](../guide/connections.md#oauth-bearer-tokens) requires PostgreSQL 18 or later.

CI runs against PostgreSQL 19.0 with PostGIS 3.7.0 on Linux, macOS, and Windows, and tests pgvector on Linux and macOS.

Extension types are supported when the extension is installed in the database:

| Extension | Types |
| --- | --- |
| PostGIS | `geometry`, `geography` |
| pgvector | `vector`, `halfvec`, `sparsevec` |
| hstore | `hstore` |

PostgreSQL 19 additions work through ordinary calls: [JSON output from `COPY`](../guide/bulk.md#export-json-with-copy), [`WAIT FOR LSN` on a standby](../guide/connections.md#read-your-own-writes-from-a-standby), the `oid8` and `regdatabase` types, and [login warnings](../guide/observability.md#log-server-notices) such as an expiring password.

## Connection poolers

Direct connections and session pooling need no configuration. Behind PgBouncer transaction pooling, set `pool_mode='transaction'`; see [PgBouncer transaction pooling](../guide/pools.md#pgbouncer-transaction-pooling). `LISTEN` requires a direct connection or session pooling.

## Versioning

Gres follows semantic versioning. Names exported from `gres` and `gres.errors` and their documented behavior are the public interface. Names beginning with an underscore, including the `gres._lib` extension module, can change in any release.

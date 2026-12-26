---
description: Python, PostgreSQL, platform and connection-pooler compatibility for Gres, and its versioning policy.
---

# Compatibility

## Python and wheels {#python}

| Distribution | Coverage |
| --- | --- |
| Interpreter-specific wheels | Standard CPython 3.11+ and free-threaded CPython 3.14t+. |
| Stable-ABI wheels | One wheel per platform for standard and free-threaded CPython 3.15+, tagged `abi3` and `abi3t`. |

Gres runs in the main interpreter only. `Connection` and `Pool` belong to the `asyncio` event loop that opened them. For blocking calls, use one `SyncConnection` per thread or [share a `SyncPool`](../guide/pools.md#share-sessions-across-threads).

## Platforms

Prebuilt wheels cover Linux (glibc and musl), macOS, and Windows on `x86-64-v2` and Arm64. Unix domain sockets are available on Linux and macOS.

## PostgreSQL

By default, Gres requests wire protocol 3.2 and falls back to 3.0 when the server does not support 3.2. [Requiring protocol 3.2](../guide/connections.md#lifecycle-and-timeouts) disables that fallback. [OAuth authentication](../guide/connections.md#oauth-bearer-tokens) requires PostgreSQL 18 or later.

CI tests PostgreSQL 19.0 with PostGIS 3.7.1 on Linux and macOS, and PostGIS 3.7.0 on Windows. It also tests pgvector on Linux and macOS.

Install the corresponding extension in each database that uses these types:

| Extension | Types |
| --- | --- |
| PostGIS | `geometry`, `geography` |
| pgvector | `vector`, `halfvec`, `sparsevec` |
| hstore | `hstore` |

PostgreSQL 19 additions work through ordinary calls: [JSON output from `COPY`](../guide/bulk.md#export-json-with-copy), [`WAIT FOR LSN` on a standby](../guide/connections.md#read-your-own-writes-from-a-standby), the `oid8` and `regdatabase` types, and [login warnings](../guide/observability.md#log-server-notices) such as an expiring password.

## Connection poolers

For [PgBouncer transaction pooling](../guide/pools.md#pgbouncer-transaction-pooling), set `pool_mode='transaction'`. Direct connections and session pooling use the default and support `LISTEN`; transaction pooling does not.

## Versioning

Gres follows semantic versioning. Names exported from `gres` and `gres.errors` and their documented behavior are the public interface. Names beginning with an underscore, including the `gres._lib` extension module, can change in any release.

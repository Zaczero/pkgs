---
description: Gres is a typed PostgreSQL and PostGIS driver for Python, with a Rust core, Arrow streaming and binary COPY.
hide:
  - navigation
  - toc
---

<div class="hero hero-statement" markdown>

<img src="assets/wordmark.svg#only-light" alt="Gres" class="hero-wordmark">
<img src="assets/wordmark-light.svg#only-dark" alt="Gres" class="hero-wordmark">

# <span>Rust speed.</span> <span>Python feel.</span> <span>All of PostgreSQL.</span>

Gres is an asyncio driver for PostgreSQL and PostGIS, with typed query results, Arrow streaming, and binary COPY. It runs on [CPython 3.11 and newer](installation.md#requirements), including free-threaded builds.

[Install Gres](installation.md){ .md-button .md-button--primary }
[User guide](guide/index.md){ .md-button }

</div>

<div class="grid cards" markdown>

-   :material-flash:{ .lg .middle } **Queries and transactions**

    ---

    Gres prepares repeated statements automatically and pipelines batches of
    writes. By default, Rust handles database I/O on a dedicated thread.

    [:octicons-arrow-right-24: Queries and transactions](guide/queries.md)

-   :material-code-braces:{ .lg .middle } **Static typing**

    ---

    Select a scalar, tuple or dataclass as the row type. Use exact
    representations when you need to retain array bounds, infinite dates
    or the JSON text returned by PostgreSQL.

    [:octicons-arrow-right-24: Types and adapters](guide/types.md)

-   :material-table-arrow-right:{ .lg .middle } **Arrow and COPY**

    ---

    Results stream as [Apache Arrow](https://arrow.apache.org/) record
    batches. Binary `COPY` loads tables from Python rows or Arrow data.
    Memory stays bounded in both directions.

    [:octicons-arrow-right-24: Streaming, Arrow and COPY](guide/bulk.md)

-   :material-earth:{ .lg .middle } **PostGIS**

    ---

    `geometry` and `geography` values arrive as
    [gometry](https://gometry.monicz.dev/) objects carrying the database's
    CRS, as [GeoArrow](https://geoarrow.org/) columns, or as exact EWKB.

    [:octicons-arrow-right-24: PostGIS](guide/spatial.md)

-   :material-shield-lock:{ .lg .middle } **TLS and authentication**

    ---

    TCP connections verify the server certificate and host name by default.
    SCRAM-SHA-256 with channel binding, OAuth, Kerberos, and client
    certificates are supported.

    [:octicons-arrow-right-24: Connections](guide/connections.md)

-   :material-cog-sync:{ .lg .middle } **Decide when to retry**

    ---

    Gres distinguishes a statement it did not send from one that may have
    executed. It never replays a write. After cancellation, a pool reuses
    the session only if it can restore a known state.

    [:octicons-arrow-right-24: Errors and retries](guide/errors.md) ·
    [Pools and PgBouncer](guide/pools.md)

</div>

## A first query

Set `PGHOST`, `PGDATABASE`, and `PGUSER` for a PostgreSQL database you can connect to. Use a password file or `PGPASSWORD` if your server requires a password. The query needs no existing tables.

```python
import asyncio
from dataclasses import dataclass
from gres import Pool


@dataclass
class Station:
    id: int
    name: str


async def main() -> None:
    async with Pool() as db:
        station = await db.fetch_one(
            "SELECT id, name FROM (VALUES (1, 'Harbour'), (2, 'Airport'))"
            ' AS s(id, name) WHERE id = $1',
            (1,),
            row=Station,
        )
        print(station)  # Station(id=1, name='Harbour')


asyncio.run(main())
```

- [Quickstart](quickstart.md) — pooling, transactions, error handling, and binary `COPY`.
- [Migrating](migrating.md) — asyncpg and Psycopg 3 equivalents.
- [API reference](api/index.md) — public classes and functions.
- [Support](about/support.md) — bug reports and security disclosures.

## Benchmarks

--8<-- "README.md:pooled-summary"

See the [benchmarks](benchmarks.md) for workloads, timings, and the test environment.

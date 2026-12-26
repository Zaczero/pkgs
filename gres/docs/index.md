---
description: Gres is a typed PostgreSQL and PostGIS driver for Python, with a Rust core, Arrow streaming and binary COPY.
hide:
  - navigation
  - toc
---

<div class="hero hero-split hero-statement" markdown>
<div class="hero-copy" markdown>

<img src="assets/wordmark.svg#only-light" alt="Gres" class="hero-wordmark" width="1903" height="540">
<img src="assets/wordmark-light.svg#only-dark" alt="Gres" class="hero-wordmark" width="1903" height="540">

# <span>Rust speed.</span> <span>Python feel.</span> <span>All of PostgreSQL.</span>

Gres is a PostgreSQL and PostGIS driver for Python with async and sync APIs. Fetch typed rows, stream Arrow batches, or load tables with binary COPY.

[Get started](installation.md){ .md-button .md-button--primary }
[User guide](guide/index.md){ .md-button }

```bash
uv add gres
```

</div>
<div class="hero-panel" markdown>

```{.python data-min-python="3.14" title="app.py"}
import asyncio
from dataclasses import dataclass
from gres import Pool

@dataclass
class Station:
    id: int
    name: str

async def main() -> None:
    station_id = 1
    async with Pool() as db:
        row = await db.fetch_one(
            t"SELECT {station_id}::int AS id, "
            t"'Harbour' AS name",
            row=Station,
        )
        print(row.name)  # Harbour

asyncio.run(main())
```

`Pool()` reads `PGHOST`, `PGDATABASE`, and `PGUSER` from the environment.
The [quickstart](quickstart.md) shows how to run this on Python 3.14+ and
how to [pass parameters on older Python](quickstart.md#positional-placeholders).
For blocking calls, use [SyncPool](guide/connections.md#synchronous-api).

</div>
</div>

<div class="proof" markdown>

--8<-- "README.md:pooled-summary"
[Explore the benchmarks](benchmarks.md).

</div>

<div class="grid cards" markdown>

-   :material-flash:{ .lg .middle } **Rust core**

    ---

    Rust handles the wire protocol and type conversion. Gres automatically
    prepares repeated statements and pipelines batched writes.

    [:octicons-arrow-right-24: Queries and transactions](guide/queries.md)

-   :material-code-braces:{ .lg .middle } **Static typing**

    ---

    Return a tuple or dataclass per row, or use `row=scalar(int)` for one integer column.
    Exact representations
    preserve array bounds, infinite dates or the JSON text returned by
    PostgreSQL.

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

-   :material-cog-sync:{ .lg .middle } **Retries and cancellation**

    ---

    Gres distinguishes a statement it did not send from one that may have
    executed. It never replays a write. After cancellation, a pool reuses
    the session only if it can restore a known state.

    [:octicons-arrow-right-24: Errors and retries](guide/errors.md) ·
    [Pools and PgBouncer](guide/pools.md)

</div>

## Start with what you need

<nav class="docs-map" aria-label="Documentation starting points">
  <a href="quickstart/">
    <strong>Quickstart</strong>
    <span>Run your first transaction.</span>
    <small>Pooling, typed rows, error handling, and binary COPY</small>
  </a>
  <a href="migrating/">
    <strong>Migrating</strong>
    <span>Switch from asyncpg or Psycopg&nbsp;3.</span>
    <small>Compare calls, return types and transaction behavior</small>
  </a>
  <a href="api/">
    <strong>API reference</strong>
    <span>Look up a class or function.</span>
    <small>Signatures and behavior grouped by concept</small>
  </a>
  <a href="about/support/">
    <strong>Support</strong>
    <span>Report a bug or a vulnerability.</span>
    <small>Issue tracker and private security disclosure</small>
  </a>
</nav>

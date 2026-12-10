---
description: Gres is a typed PostgreSQL and PostGIS driver for Python, with a Rust core, Arrow streaming and binary COPY.
hide:
  - navigation
  - toc
---

<div class="hero hero-split hero-statement" markdown>
<div class="hero-copy" markdown>

<img src="assets/wordmark.svg#only-light" alt="Gres" class="hero-wordmark">
<img src="assets/wordmark-light.svg#only-dark" alt="Gres" class="hero-wordmark">

# <span>Rust speed.</span> <span>Python feel.</span> <span>All of PostgreSQL.</span>

Gres is an async PostgreSQL and PostGIS driver for Python, with a Rust core, strict types end to end, and Arrow, COPY and spatial data built in.

[Get started](installation.md){ .md-button .md-button--primary }
[User guide](guide/index.md){ .md-button }

```bash
uv add gres
```

</div>
<div class="hero-panel" markdown>

```python title="app.py"
import asyncio
from dataclasses import dataclass
from gres import Pool

STATION = """
    SELECT id, name
    FROM (VALUES (1, 'Harbour'), (2, 'Airport')) AS s(id, name)
    WHERE id = $1
"""


@dataclass
class Station:
    id: int
    name: str


async def main() -> None:
    async with Pool() as db:
        station = await db.fetch_one(STATION, (1,), row=Station)
        print(station)  # Station(id=1, name='Harbour')


asyncio.run(main())
```

Reads `PGHOST`, `PGDATABASE`, and `PGUSER` from the environment, like libpq clients.

</div>
</div>

<div class="proof" markdown>

--8<-- "README.md:pooled-summary"
[Explore the benchmarks](benchmarks.md).

</div>

<div class="grid cards" markdown>

-   :material-flash:{ .lg .middle } **Rust core**

    ---

    The wire protocol, type codecs and bulk transfer are implemented in Rust
    and run on a dedicated I/O thread. Repeated statements are prepared
    automatically, and batched writes are pipelined.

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

-   :material-cog-sync:{ .lg .middle } **Defined failure behavior**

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
    <span>Coming from asyncpg or Psycopg&nbsp;3?</span>
    <small>Equivalent calls and value conventions, side by side</small>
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

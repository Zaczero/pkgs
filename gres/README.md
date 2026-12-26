<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/wordmark-light.svg">
    <img src="docs/assets/wordmark.svg" alt="Gres" width="300">
  </picture>
</h1>

<p align="center">
  <strong>Rust speed. Python feel. All of PostgreSQL.</strong>
</p>

<p align="center">
  Gres is a PostgreSQL and PostGIS driver for Python with async and sync APIs.<br>
  Fetch typed rows, stream Arrow batches, or load tables with binary COPY.
</p>

<p align="center">
  <!-- --8<-- [start:pooled-summary] -->
  Gres delivered <strong>up to 2.5× the pooled throughput</strong> and <strong>up to 2.4× the binary COPY speed</strong> of asyncpg and Psycopg.
  <!-- --8<-- [end:pooled-summary] -->
  <a href="https://gres.monicz.dev/benchmarks/">Explore the benchmarks</a>.
</p>

<p align="center">
  <a href="https://pypi.org/p/gres"><img src="https://shields.monicz.dev/pypi/pyversions/gres" alt="PyPI - Python Version"></a>
  <a href="https://liberapay.com/Zaczero/"><img src="https://shields.monicz.dev/liberapay/patrons/Zaczero?logo=liberapay&amp;label=Patrons" alt="Liberapay Patrons"></a>
  <a href="https://github.com/sponsors/Zaczero"><img src="https://shields.monicz.dev/github/sponsors/Zaczero?logo=github&amp;label=Sponsors&amp;color=%23db61a2" alt="GitHub Sponsors"></a>
</p>

<p align="center">
  <a href="https://gres.monicz.dev/">Documentation</a> ·
  <a href="https://gres.monicz.dev/installation/">Installation</a> ·
  <a href="https://gres.monicz.dev/quickstart/">Quickstart</a> ·
  <a href="https://gres.monicz.dev/guide/">User guide</a> ·
  <a href="https://gres.monicz.dev/api/">API reference</a> ·
  <a href="https://gres.monicz.dev/migrating/">Migrating</a>
</p>

---

- **Rust core** — Rust handles the wire protocol, type codecs, and bulk transfers. Gres automatically prepares repeated statements and pipelines batched writes.
- **Typed results** — return a tuple or dataclass per row, or use `row=scalar(int)` for one integer column. Use exact representations to preserve array bounds, infinite dates, or raw JSON text.
- **Arrow and COPY** — results stream as [Apache Arrow](https://arrow.apache.org/) record batches, and binary `COPY` loads tables from Python rows or Arrow data.
- **PostGIS** — `geometry` and `geography` values arrive as [gometry](https://gometry.monicz.dev/) objects carrying the database's CRS, as [GeoArrow](https://geoarrow.org/) columns, or as exact EWKB.
- **TLS and authentication** — TCP connections verify the server certificate and host name by default. SCRAM-SHA-256 with channel binding, OAuth, Kerberos, and client certificates are supported.
- **Retry safety** — Gres distinguishes a statement it did not send from one that may have executed and never replays a write.
- **Integrations** — connection pooling, [PgBouncer](https://www.pgbouncer.org/) transaction mode, `LISTEN`/`NOTIFY`, [OpenTelemetry](https://opentelemetry.io/), async and sync [SQLAlchemy](https://www.sqlalchemy.org/) dialects, and free-threaded CPython.

## Installation

```bash
uv add gres
```

Requires CPython 3.11+. Tested with [PostgreSQL 19.0](https://gres.monicz.dev/about/compatibility/#postgresql). See [Installation](https://gres.monicz.dev/installation/) for pip and optional extras.

## Example

```python data-min-python="3.14"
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
        station = await db.fetch_one(
            t"""SELECT id, name
                FROM (VALUES (1, 'Harbour'), (2, 'Airport')) AS s(id, name)
                WHERE id = {station_id}""",
            row=Station,
        )
        print(station)  # Station(id=1, name='Harbour')


asyncio.run(main())
```

`Pool()` reads `PGHOST`, `PGDATABASE`, and `PGUSER` from the environment. The template string (`t'...'`, Python 3.14+) sends `station_id` as a query parameter. On Python 3.11–3.13, use [positional placeholders](https://gres.monicz.dev/quickstart/#positional-placeholders).

For blocking calls, use [`SyncPool` or `SyncConnection`](https://gres.monicz.dev/guide/connections/#synchronous-api) with `with` instead of `async with`, and omit `await`.

## Documentation

- [Quickstart](https://gres.monicz.dev/quickstart/) — pooling, transactions, error handling, and binary `COPY`.
- [User guide](https://gres.monicz.dev/guide/) — connections, queries, types, PgBouncer, Arrow, PostGIS, and SQLAlchemy.
- [Migrating](https://gres.monicz.dev/migrating/) — asyncpg and Psycopg 3 equivalents.
- [API reference](https://gres.monicz.dev/api/) — public classes and functions.
- [Benchmarks](https://gres.monicz.dev/benchmarks/) — comparisons with asyncpg and Psycopg.

## Support

Report issues in the [issue tracker](https://github.com/Zaczero/pkgs/issues), omitting credentials, cancellation keys, and sensitive values. See [Support](https://gres.monicz.dev/about/support/) for security disclosures.

## License

Apache-2.0 OR MIT.

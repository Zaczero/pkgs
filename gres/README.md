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
  Gres is an asyncio driver for PostgreSQL and PostGIS, with typed query results,
  Arrow streaming, and binary COPY.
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

- **Queries and transactions** — Gres prepares repeated statements automatically and pipelines batches of writes. By default, Rust handles database I/O on a dedicated thread.
- **Typed results** — select a scalar, tuple, or dataclass as the row type. Use exact representations to preserve array bounds, infinite dates, or raw JSON text.
- **Arrow and COPY** — results stream as [Apache Arrow](https://arrow.apache.org/) record batches, and binary `COPY` loads tables from Python rows or Arrow data.
- **PostGIS** — read `geometry` and `geography` as [gometry](https://gometry.monicz.dev/) objects with the database's coordinate reference system, as [GeoArrow](https://geoarrow.org/) columns, or as exact EWKB bytes.
- **TLS and authentication** — TCP connections verify the server certificate and host name by default. SCRAM-SHA-256 with channel binding, OAuth, Kerberos, and client certificates are supported.
- **Retry safety** — Gres distinguishes a statement it did not send from one that may have executed and never replays a write.
- **Integrations** — connection pooling, [PgBouncer](https://www.pgbouncer.org/) transaction mode, `LISTEN`/`NOTIFY`, [OpenTelemetry](https://opentelemetry.io/), an async [SQLAlchemy](https://www.sqlalchemy.org/) dialect, and free-threaded CPython.

## Installation

```bash
pip install gres
```

Requires CPython 3.11+. Tested with PostgreSQL 19.0; see [PostgreSQL compatibility](https://gres.monicz.dev/about/compatibility/#postgresql) and [Installation](https://gres.monicz.dev/installation/) for optional extras.

## Example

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

## Documentation

- [Quickstart](https://gres.monicz.dev/quickstart/) — pooling, transactions, error handling, and binary `COPY`.
- [User guide](https://gres.monicz.dev/guide/) — connections, queries, types, PgBouncer, Arrow, PostGIS, and SQLAlchemy.
- [Migrating](https://gres.monicz.dev/migrating/) — asyncpg and Psycopg 3 equivalents.
- [API reference](https://gres.monicz.dev/api/) — public classes and functions.

## Benchmarks

  <!-- --8<-- [start:pooled-summary] -->
  In local PostgreSQL benchmarks, Gres delivered <strong>up to 2.5× the pooled throughput</strong> and <strong>up to 2.4× the binary COPY speed</strong> of asyncpg and Psycopg.
  <!-- --8<-- [end:pooled-summary] -->

See the [benchmarks](https://gres.monicz.dev/benchmarks/) for workloads, timings, and the test environment.

## Support

Report issues in the [issue tracker](https://github.com/Zaczero/pkgs/issues), omitting credentials, cancellation keys, and sensitive values. See [Support](https://gres.monicz.dev/about/support/) for security disclosures.

## License

Apache-2.0 OR MIT.

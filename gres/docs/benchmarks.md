---
description: Compare Gres, asyncpg and Psycopg on pooled queries, sequential reads, bulk writes, memory use and PostGIS exports.
hide:
  - navigation
---

# Benchmarks

Compare Gres, asyncpg, and Psycopg on the same workloads over a local PostgreSQL Unix socket. These results do not include network or TLS latency.

--8<-- "bench/published.md"

## Measurement method {#measurement-method}

Each block runs all three drivers in fresh processes. Each round covers all six
driver orders. A process warms up once, then times three batches; setup and
correctness checks are outside the timer.

Batch results show the median of the block medians. To compare drivers, divide
each peer's time by Gres's time within the same block. Confidence intervals
apply to each comparison separately. The eight-process test uses the same CPUs
as the one-process test and collects 24 batch timings per driver per block.

### Workload notes {#workloads}

- **Inventory service.** Each request updates stock and inserts a reservation in one transaction on logged tables. PostgreSQL keeps `fsync`, `synchronous_commit` and `full_page_writes` enabled. A separate connection verifies both tables after commit. Client pools keep their native sizes, reset policies, and statement caches. PgBouncer runs in transaction mode with named-statement tracking and its default backend pool size. Measurements use local Unix sockets, not a remote network.
- **Fixed-size pool throughput.** [Gres](guide/pools.md#reset-on-return) resets the session before its next query and can keep automatically prepared statements. [asyncpg](https://magicstack.github.io/asyncpg/current/api/index.html#asyncpg.pool.create_pool) runs its reset query on release. [Psycopg](https://www.psycopg.org/psycopg3/docs/advanced/pool.html#connections-life-cycle) uses autocommit here, with no custom reset.
- **Lookups** return frozen dataclasses with parsed JSONB using Gres's default connection. [Explicit preparation](guide/queries.md#prepared-statements) prepares the statement before timing; the cache-off case disables automatic reuse in each driver.
- **Bulk writes** use temporary tables. Timings include client encoding and acknowledged commit, not durable table writeback.
- **Spatial exports** return the same points as EWKB or GeoArrow. The EWKB query calls `ST_AsEWKB` on the server and times fetching `(id, bytea)` tuples; it does not measure geometry-object decoding. Gres produces GeoArrow directly; asyncpg and Psycopg read through cursors and convert with [gometry](https://gometry.monicz.dev/).

<span id="data-and-reproduction"></span>

### Run the benchmarks

Use the [Gres benchmark harness](https://github.com/Zaczero/pkgs/tree/main/gres/bench)
to run these workloads against a disposable local PostgreSQL database. Its setup
covers the driver wheels, database socket, and separate PgBouncer and eight-process runs.

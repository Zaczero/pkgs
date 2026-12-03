---
description: Compare Gres, asyncpg and Psycopg on pooled queries, sequential reads, bulk writes, memory use and PostGIS exports.
hide:
  - navigation
---

# Benchmarks

--8<-- "bench/published.md"

## Measurement method {#measurement-method}

Each block runs the drivers in fresh processes. Every round uses all six driver orders. Each process warms up once, then times three batches. Batch results show the median of the block medians; individual-read latency is measured separately. In the eight-process comparison, all eight clients share one logical CPU. Each block includes 24 batch timings per driver; the results are per-batch times under contention, not aggregate throughput. Setup and correctness checks are outside the timer. The [comparison data (CSV)](assets/benchmarks/comparisons.csv) includes every workload, observed range and paired 95% interval. Ratios divide peer time by Gres time within a block; intervals apply to individual comparisons.

### Workload notes {#workloads}

- **Inventory service.** Each request updates stock and inserts a reservation in one transaction on logged tables. PostgreSQL keeps `fsync`, `synchronous_commit` and `full_page_writes` enabled. A separate connection verifies both tables after commit. Client pools keep their native sizes, reset policies, and statement caches. PgBouncer runs in transaction mode with named-statement tracking and its default backend pool size. Measurements use local Unix sockets, not a remote network.
- **Fixed-size pool throughput.** [Gres](guide/pools.md#reset-on-return) resets the session before its next query and can keep automatically prepared statements. [asyncpg](https://magicstack.github.io/asyncpg/current/api/index.html#asyncpg.pool.create_pool) runs its reset query on release. [Psycopg](https://www.psycopg.org/psycopg3/docs/advanced/pool.html#connections-life-cycle) uses autocommit here, with no custom reset.
- **Lookups** return frozen dataclasses with parsed JSONB using Gres's default connection. [Explicit preparation](guide/queries.md#prepared-statements) prepares the statement before timing; the cache-off case disables automatic reuse in each driver.
- **Bulk writes** use temporary tables. Timings include client encoding and acknowledged commit, not durable table writeback.
- **Spatial exports** return the same points as EWKB or GeoArrow. The EWKB query calls `ST_AsEWKB` on the server and times fetching `(id, bytea)` tuples; it does not measure geometry-object decoding. Gres produces GeoArrow directly; asyncpg and Psycopg read through cursors and convert with [gometry](https://gometry.monicz.dev/).

### Data and reproduction

The [benchmark source](https://github.com/Zaczero/pkgs/tree/main/gres/bench) defines the workloads, checks their results, and includes collection and reporting commands.

| Client processes | Measurements | Software and CPU placement |
| --- | --- | --- |
| One (direct service) | [Reservation samples](assets/benchmarks/samples-reservation-direct.jsonl) | [Direct deployment](assets/benchmarks/manifest-reservation-direct.json) |
| One (transaction pooler) | [Reservation samples through PgBouncer](assets/benchmarks/samples-reservation-pgbouncer.jsonl) | [PgBouncer deployment](assets/benchmarks/manifest-reservation-pgbouncer.json) |
| One (individual read latency) | [Per-read samples](assets/benchmarks/samples-latency.jsonl) | [Latency manifest](assets/benchmarks/manifest-latency.json) |
| One (batch time and memory) | [Single-process samples](assets/benchmarks/samples.jsonl) | [Single-process manifest](assets/benchmarks/manifest.json) |
| Eight | [Concurrent samples](assets/benchmarks/samples-saturated.jsonl) | [Concurrent manifest](assets/benchmarks/manifest-saturated.json) |

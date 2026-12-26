---
description: Compare async and sync PostgreSQL drivers on single reads, connection pools, Python rows, binary COPY and SQLAlchemy.
hide:
  - navigation
---

# Benchmarks

With 16 callers sharing four PostgreSQL connections, Gres handled **1.8× as many queries
per second as Psycopg** in both [async](#async) and [sync](#sync) tests. Gres also loaded
8,192 rows with binary COPY in less than half the time.

For single async reads, Gres and Psycopg were within 3 µs of each other at the median.
With async SQLAlchemy, asyncpg finished 128 lookups in 15.1 ms versus 19.2 ms for Gres.

--8<-- "bench/comparison.md"

For single lookups, **p95** is the time by which 95% of reads finished in a typical run.
Elsewhere, bars and dots show medians. The bars for tuples and dataclasses share a scale
within each table. The thin lines and ranges in parentheses
show 95% confidence intervals for the median. Small differences may not repeat.

### Workloads {#workloads}

- **Single lookups** read one row by primary key on an open connection and return a dataclass with decoded JSON.
- **Pools** serve 16 tasks or threads sharing four connections. Each query borrows a connection, reads an integer and returns the connection. Each driver keeps its own [session reset policy](guide/pools.md#reset-on-return).
- **Python rows** come from four queries of 10,000 rows each. Both formats contain the same integer, optional text and floating-point values.
- **Binary COPY** includes encoding and commit to a temporary table. It doesn’t measure durable storage speed.
- **SQLAlchemy** runs 128 lookups in one transaction and returns SQLAlchemy rows.

Only drivers with comparable operations appear in each chart. PSQLPy’s COPY test didn’t consistently finish, so it has no COPY timing.

<span id="data-and-reproduction"></span>
[See the benchmark code](https://github.com/Zaczero/pkgs/tree/main/gres/bench)

## Earlier async results {#environment}

--8<-- "bench/published.md"

# Compare PostgreSQL drivers on the same application work

See the [benchmark results](https://gres.monicz.dev/benchmarks/) for the measured versions. Use [`interfaces.py`](interfaces.py) to compare async and sync drivers. The earlier async comparison below uses [`benchmark.py`](benchmark.py) and [these workloads](workloads.py) to compare Gres, asyncpg and Psycopg 3 on one local PostgreSQL server.

## Compare the async and sync interfaces

[`interfaces.py`](interfaces.py) compares Gres with asyncpg, Psycopg 3 and PSQLPy for async calls, and with Psycopg 3, psycopg2 and pg8000 for sync calls. Use a clean CPython environment on Linux. Set `GRES_WHEEL` to the release wheel to measure. Put PostgreSQL's `initdb`, `postgres`, `pg_ctl` and `psql` on `PATH` and run as a non-root user from the repository root.

To regenerate the benchmark page's comparison, choose a new output directory:

```sh
uv pip install "$GRES_WHEEL" asyncpg 'psycopg[binary,pool]' psqlpy \
  psycopg2-binary pg8000 'sqlalchemy[asyncio]>=2.1' ./benchroom
DIR=.cache/gres-interfaces
python gres/bench/interfaces.py collect "$DIR" --local \
  --case lookup-latency --case fetch-tuple --case fetch-dataclass \
  --case pool --case row-copy --case sa-lookup
python gres/bench/interfaces.py report "$DIR"
python gres/bench/comparison.py "$DIR" --output gres/bench/comparison.md
```

`--local` starts and removes a private PostgreSQL server. To use an existing disposable server instead, omit `--local` and set `PGHOST` to its absolute socket directory, plus `PGPORT`, `PGDATABASE` and `PGUSER`. The role needs `CONNECT` and `TEMP`.

Each block runs every participating driver in a fresh process. One warm-up precedes three samples, all checked outside the timer. `collect` rotates driver order to balance positions and preceding drivers. `report` shows medians and ranges; `comparison.py` requires complete rotations for all six cases and checks reference lookup times before rendering.

- `lookup-latency` measures individual reads of the same 128 keys used in `lookup`, including JSONB decoding and frozen dataclass construction. `sa-lookup` executes the same lookups through SQLAlchemy Core, returning SQLAlchemy rows in one transaction per batch. It uses the dialects supplied by SQLAlchemy and Gres, so excludes PSQLPy.
- `fetch-tuple` and `fetch-dataclass` each materialize four lists of 10,000 rows per sample, including nullable text.
- `pool` runs 16 tasks or threads sharing four sessions, with a checkout per query. It requires a pool that waits for an available session, so it excludes psycopg2 and pg8000.
- `row-copy` loads 8,192 records into a temporary table by binary COPY, including commit. The COPY cases exclude psycopg2 and pg8000 because they need pre-encoded input. PSQLPy 0.13.1 did not consistently complete `row-copy` or `arrow-copy`, so neither comparison includes it.

Install `arro3-core` and omit `--case` for the wider [workload set](interface_workloads.py), including prepared reads and Arrow transfers. Arrow timings include conversion to or from Python rows where the driver has no Arrow interface.

`pool-scale` (one scalar read per checkout) and `pool-scale-rows` (200 dataclass rows per checkout) run only when named, with threads equal to pool size. Run them under a GIL and a free-threaded interpreter, each with its own installed wheels:

```sh
python gres/bench/interfaces.py collect .cache/gres-scale --local --case pool-scale --case pool-scale-rows --threads 1 2 4 8 16
```

## Earlier async comparison (Gres 1.0)

| Case | Timed result | Correctness check outside the timer |
| --- | --- | --- |
| `lookup` | 128 sequential primary-key reads from a 2,048-row relation, materialized as frozen dataclasses with parsed JSONB | Each field of every requested object, in request order |
| `uuid-lookup` | The same reads and typed results, binding Python `UUID` objects to a PostgreSQL `uuid` primary key | The same ordered objects as the integer-key lookup |
| `uncached-lookup` | The same reads with automatic statement reuse disabled in all three drivers | The same typed rows; this compares the uncached interfaces, not identical parameter inference or wire exchanges |
| `prepared-lookup` | The same 128 reads on one held session, explicitly prepared in each driver | The same typed rows; statement setup and the first warm-up precede timing |
| `pool` | [16 concurrent tasks](pooled.py) share four connections, borrowing and releasing for each of 256 scalar queries | Verify each result for its requesting task; each pool keeps its default reset and statement caching |
| `large-fetch` | Materialize 524,288 ordered `(int, bytes or None)` tuples in a Python list | Verify every tuple against its row number and four-byte network representation, including NULLs |
| `repeated-insert` | Execute one parameterized `INSERT` for each of 2,048 prebuilt records in one transaction, through acknowledged commit | Read back every primary key and nullable label; this exercises repeated DML, not COPY |
| `row-copy` | One explicit transaction: binary COPY of 8,192 prebuilt Python records through acknowledged commit | Read back every integer, nullable string and array, including null elements |
| `spatial-export` | Fetch 8,192 ordered `(id, bytes or None)` tuples, with PostGIS rendering EWKB in network byte order | Compare every byte against independently packed points, including SRID, coordinates and null positions |
| `geoarrow` | Export 8,192 nullable geography points into retained Arrow columns in one transaction. [Gres requests GeoArrow; the other clients use cursors and Gometry](geoarrow.py). | Verify IDs, null positions, coordinates, point layout, EPSG:4326 and spherical edges for every batch |

### Inventory reservations

The inventory service has 16 concurrent tasks. Each request borrows from the driver's default pool, decrements stock, inserts a reservation and waits for commit. After timing, a separate connection checks the remaining inventory and committed reservations. Unlike the bulk fixtures, these tables are permanent, WAL-logged tables. `fsync`, `synchronous_commit` and `full_page_writes` must all be on. This is a local service workload, not a network or storage capacity forecast.

Use a disposable database with a schema named `gres_bench` in which the benchmark role can create tables. Workers create uniquely named tables there and drop them on exit. Set `PGHOST`, `PGPORT`, `PGDATABASE` and `PGUSER` for the direct PostgreSQL socket. Collect `--case reservation-direct`. Then point `PGHOST` and `PGPORT` at a PgBouncer socket serving the same database, with `pool_mode=transaction` and `max_prepared_statements` nonzero, and collect `--case reservation-pgbouncer`. Neither arm adjusts client pool sizes. For this local Linux comparison, run the collector as the socket server's OS user and put the running PgBouncer binary on `PATH` so the collector can verify both endpoints. Keep the two collection directories as `DIRECT` and `PGBOUNCER` for the report.

### Collect and render

Use a disposable local database. The connecting role needs `CONNECT` and `TEMP`, not superuser rights. The spatial cases need PostGIS already installed on the search path and read access to its CRS definitions. The driver-only comparison uses temporary tables. This measures a local warm service, not TLS latency, durable table writeback, remote-network pool latency, or a remote production deployment.

From the monorepo root, activate a clean CPython environment supported by all participants. Set `GRES_WHEEL` to the path of the Gres release wheel to measure and `GOMETRY_WHEEL` to a matching release-build Space-capable Gometry wheel. Set `PGHOST` to the absolute socket directory and set `PGPORT`, `PGDATABASE` and `PGUSER` for that server. Use standard password-file discovery if authentication requires it. Then run:

```sh
uv pip install "$GRES_WHEEL" "$GOMETRY_WHEEL" asyncpg 'psycopg[binary,pool]' ./benchroom
python gres/bench/benchmark.py collect .cache/gres-comparison --wheel "$GRES_WHEEL" --gometry-wheel "$GOMETRY_WHEEL"
python gres/bench/benchmark.py report .cache/gres-comparison
```

For the Gres 1.0 comparison, the main and single-read runs used `--rounds 6`. Collect the following in separate directories with the same software and server:

- `--case lookup-latency --rounds 6` measures individual reads. The chart shows the median and 95th percentile of 384 reads per process, taking the median of each statistic across processes.
- `--processes 8` measures eight simultaneous clients. The report shows time per batch under contention, not total throughput or memory.

Use a new directory for each collection. Add `--case lookup` for just the relational lookup, or repeat `--case` to select several. GeoArrow requires `--gometry-wheel` so all drivers use the same geometry library. A result mismatch or a different installed wheel stops collection.

To regenerate the full report, set `MAIN`, `LATENCY` and `SATURATED` to the single-process, latency and eight-process collection directories. Include both inventory deployments. For a profile-guided wheel, set `PGO_RECEIPT` to the matching profile-use `.build.json` or tagged `release.json`:

```sh
python gres/bench/benchmark.py report "$MAIN" --latency "$LATENCY" --saturated "$SATURATED" --deployments "$DIRECT" "$PGBOUNCER" --pgo-receipt "$PGO_RECEIPT" --publish gres
```

Omit `--pgo-receipt` for an ordinary build. `--publish gres` overwrites `gres/bench/published.md` and the throughput summary in `gres/README.md`; it does not deploy a site. Raw measurements and statistics stay in the collection directories. The command rejects incomplete reports and receipts for a different wheel.

### Interpret the results

Timings exclude startup, table creation, input preparation and correctness checks. Bulk writes include encoding and commit to temporary tables, not durable writeback. Pool comparisons use each driver's default session reset policy. GeoArrow exports preserve point order and nulls, but batch sizes may differ.

`samples.jsonl` and `manifest.json` retain the measurements and environment. `comparisons.csv` includes estimates, observed ranges and 95% intervals. Each block contributes one median per driver. Ratios compare a peer’s time or memory with Gres’s in the same block; values above 1× favor Gres. Intervals apply to individual comparisons, not all workloads together.

For `large-fetch`, memory growth is the increase in peak client resident memory during the first fetch on Linux. Fetch times measure repeats after warm-up.

## Release profile-guided optimization

On a release tag, standard CPython 3.15 manylinux wheels for x86-64 and AArch64
train separately on their native runners. Other interpreter and platform builds
use the ordinary distribution profile. Training uses the installed driver and
a private Unix-socket PostgreSQL 19.0 server with PostGIS 3.7.0. It does not need a DSN,
production data, Gometry, or either comparison driver.

The [training plan](pgo/adapter.py) weights **completed application calls**.
Out of 10,000 calls the design mix is 5,000 ordinary typed reads, 1,600 prepared
reads, 3,300 pooled checkouts with a query, 75 committed 2,048-row inserts,
15 binary COPY operations of 8,192 rows, and 10 Arrow streams of 4,096 nullable
PostGIS points. A batch or stream counts once, not once per row. Weights apply
after normalizing for the number of completed calls collected in each process.

To build a wheel with the same profile settings, put `initdb`, `pg_ctl`, `postgres`, and `psql` from
the same PostgreSQL 19.0 and PostGIS 3.7.0 installation on `PATH` and use the [shared wheel
build, collection and verification commands](../../tools/pgo.md#local-qualification)
with `gres` as the package. Run as a non-root user.

Training focuses on established connections, not connection startup or TLS
negotiation.

## Measure individual Gres operations

With the same disposable database and Gres environment, run `python gres/bench/latency.py .cache/gres-latency.json`. The file must not already exist. It retains individual nanosecond samples; the terminal shows median, 95th percentile and maximum in microseconds. Checkout, query and reset are timed separately under contention (32 tasks sharing four sessions). Cancellation is measured only after the server confirms a lock wait; obtaining a usable replacement session is a separate measurement. The probe also sends and consumes local notifications. These latencies include server time.

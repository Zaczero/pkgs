# Compare PostgreSQL drivers on the same application work

Compare Gres, asyncpg and Psycopg 3's async interface on one PostgreSQL server over a Unix socket. [The worker](workloads.py) shows the actual calls each driver makes; there is no driver-neutral query layer in the timed code. The [benchmarks page](../docs/benchmarks.md) publishes one complete collection.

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

## Application deployments

The inventory service has 16 concurrent tasks. Each request borrows from the driver's default pool, decrements stock, inserts a reservation and waits for commit. After timing, a separate connection checks the remaining inventory and committed reservations. Unlike the bulk fixtures, these tables are permanent, WAL-logged tables. `fsync`, `synchronous_commit` and `full_page_writes` must all be on. This is a local service workload, not a network or storage capacity forecast.

Use a disposable database with a schema named `gres_bench` in which the benchmark role can create tables. Workers create uniquely named tables there and drop them on exit. Set `PGHOST`, `PGPORT`, `PGDATABASE` and `PGUSER` for the direct PostgreSQL socket. Collect `--case reservation-direct`. Then point `PGHOST` and `PGPORT` at a PgBouncer socket serving the same database, with `pool_mode=transaction` and `max_prepared_statements` nonzero, and collect `--case reservation-pgbouncer`. Neither arm adjusts client pool sizes. For this local Linux comparison, run the collector as the socket server's OS user and put the running PgBouncer binary on `PATH` so the collector can verify both endpoints. Keep the two collection directories as `DIRECT` and `PGBOUNCER` for the report.

## Collect and render

Use a disposable local database. The connecting role needs `CONNECT` and `TEMP`, not superuser rights. The spatial cases need PostGIS already installed on the search path and read access to its CRS definitions. The driver-only comparison uses temporary tables. This measures a local warm service, not TLS latency, durable table writeback, remote-network pool latency, or a remote production deployment.

From the monorepo root, activate a clean CPython environment supported by all participants. Set `GRES_WHEEL` to the path of the Gres release wheel to measure and `GOMETRY_WHEEL` to a matching release-build Space-capable Gometry wheel. Set `PGHOST` to the absolute socket directory and set `PGPORT`, `PGDATABASE` and `PGUSER` for that server. Use standard password-file discovery if authentication requires it. Then run:

```sh
python -m pip install "$GRES_WHEEL" "$GOMETRY_WHEEL" asyncpg 'psycopg[binary,pool]' ./benchroom
python gres/bench/benchmark.py collect .cache/gres-comparison --wheel "$GRES_WHEEL" --gometry-wheel "$GOMETRY_WHEEL"
python gres/bench/benchmark.py report .cache/gres-comparison
```

`--rounds` sets how many times the six driver orders repeat (default 2, twelve blocks); the published collection uses `--rounds 6`. On a shared host, pin the PostgreSQL server and the collector to separate idle cores, for example with `taskset`: the manifest records both CPU sets and visible cgroup v2 CPU quotas, including limits shared between processes. Use the same client and database placement and bandwidth for all collections in a report. A PgBouncer process can share the database CPU; its socket and CPU set are recorded separately. Reports can be rendered for a subset of workloads. Publishing requires the full single-process collection, individual read timings, memory measurements and the eight-process comparison.

`--processes N` runs N copies of each driver's workload at once in every block, to compare overlapping application processes on the same client CPUs. The published page adds such a collection with `report MAIN --saturated SATURATED`, which requires the same measured software; `--rounds 2 --processes 8` measures eight client **processes**, not necessarily eight CPUs. Their batch times under contention are not aggregate throughput. A multi-process block omits memory, since its copies share the host.

The output directory must be new. Add `--case lookup` to collect just the relational lookup; repeat `--case` to select several. GeoArrow requires `--gometry-wheel` so all three drivers use the same verified geometry code. A failed equivalence check or mismatched installation stops collection. A partial file remains inspectable but cannot generate a comparison. Keep the wheels, environment lock or `pip freeze`, raw files and generated tables together.

To compare individual read latency, collect `--case lookup-latency --rounds 6` in a separate directory with the same wheel, CPU placement and server. Pass that directory as `report MAIN --latency LATENCY` (optionally alongside `--saturated SATURATED`). After the uninstrumented batch timings, each worker times three passes over the same 128 keys, checking the typed row outside each timer. The latency chart shows the median of the process medians and the median of their inclusive 95th percentiles; individual calls are not independent process replicates.

To publish the complete page, set `MAIN`, `LATENCY` and `SATURATED` to those three collection directories. For a profile-guided wheel, set `PGO_RECEIPT` to the matching profile-use `.build.json` or tagged `release.json`:

```sh
python gres/bench/benchmark.py report "$MAIN" --latency "$LATENCY" --saturated "$SATURATED" --deployments "$DIRECT" "$PGBOUNCER" --pgo-receipt "$PGO_RECEIPT" --publish gres
```

Omit `--pgo-receipt` for an ordinary build. The report updates `bench/published.md`, which contains the charts and tables, and the throughput summary in `README.md`, which the docs home page includes. Raw measurements and local statistics stay in the collection directories. A partial suite or a receipt for another wheel is rejected before publication.

## Interpret the results

Each case runs all six permutations of driver order, starting a new interpreter and connection for each driver in each block. A worker creates its fixture, warms the complete workload once, then measures three repetitions with the same connection. Input production for COPY, correctness checks, startup, and table creation are outside the timer. COPY timings include client encoding and commit, but temporary tables do not measure durable bulk load throughput. Except where a case explicitly selects a preparation policy, driver defaults for prepared statement caching and lease reset remain in effect. On every return, Gres clears session state while keeping its own prepared statements, asyncpg runs its reset query, and Psycopg's pool ends any open transaction. The pool case compares these ordinary application calls, not identical isolation guarantees. All GeoArrow arms read the same binary geography column: the comparison clients get the fixture's known CRS mapping; Gres checks the database mapping itself. Batch boundaries may differ.

`samples.jsonl` retains warm-up and measured wall times, work counts, process user/system CPU time, voluntary and involuntary context switches, driver identities, runtime, server and extension information. `manifest.json` identifies the benchmark sources, the measured wheels, and the client and server CPU sets. The report shows completed queries per second, single-read latency, time versus client memory, and batch times at one and eight processes. `comparisons.csv` retains every displayed estimate, its block count, observed range and median interval. Paired ratios divide a peer’s measurement by Gres’s in the same block. For time and memory, above 1× favours Gres. Repetitions in one process are not independent runs. Each ratio's 95% order-statistic interval is per comparison, not simultaneous across workloads. A chart is not a pairwise significance test, and there is no overall driver score.

For `large-fetch`, the time–memory plot reports peak resident memory growth during the first full fetch on Linux when the process can reset its high-water mark. The worker records starting RSS and peak RSS before verifying the result. This measures the client process, including allocator retention, not PostgreSQL memory. Elapsed-time comparisons still use the three warmed repetitions.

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
PostGIS points. These are engineering weights, not an estimate of customer
traffic. A batch or stream counts once, not once per row. Weights apply after
normalizing for the number of completed calls collected in each process.

For native qualification, put `initdb`, `pg_ctl`, `postgres`, and `psql` from
the same PostgreSQL 19.0 and PostGIS 3.7.0 installation on `PATH` and use the [shared wheel
build, collection and verification commands](../../tools/pgo.md#local-qualification)
with `gres` as the package. Run as a non-root user. The optimized wheel must
read UUID keys and uncached statements, materialize a large result, complete
transactional inserts and COPY, and stream spatial rows with their coordinates,
SRIDs and nulls intact. The downstream package tests also exercise that wheel.

Training focuses on established connections, not connection startup or TLS
negotiation. Compare changes to the corpus on separate read and batch fixtures;
profile coverage alone does not establish a latency or throughput improvement.

## Measure individual Gres operations

With the same disposable database and Gres environment, run `python gres/bench/latency.py .cache/gres-latency.json`. The file must not already exist. It retains individual nanosecond samples; the terminal shows median, 95th percentile and maximum in microseconds. Checkout, query and reset are timed separately under contention (32 tasks sharing four sessions). Cancellation is measured only after the server confirms a lock wait; obtaining a usable replacement session is a separate measurement. The probe also sends and consumes local notifications. These latencies include local scheduling and server time, not just driver CPU.

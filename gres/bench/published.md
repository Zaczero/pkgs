Gres reached **28,000 [pooled queries per second](#results)** (up to 2.5× the throughput of asyncpg and Psycopg), **52.1 µs** median [single-read latency](#result-latency), **5.01 ms** for [8,192-row binary COPY](#result-bulk) (up to 2.4× the speed of asyncpg and Psycopg), and **216 ms / 82 MiB** peak client memory growth for [524,288 rows](#result-memory).

**Reading the charts.** Values are medians. Capped whiskers show 95% confidence intervals across process blocks; the latency chart instead shows the median and p95 of individual reads. A dagger (†) or a note of no clear difference means the paired runs did not resolve a difference.

## Inventory reservations {#deployments}

Time to commit 128 inventory reservations on local PostgreSQL 19. Sixteen tasks share each driver's default pool. Each reservation updates stock and inserts a row in one transaction on logged tables. Lower times are better.

<table class="bench-matrix">
<thead><tr><th scope="col">Deployment</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">Direct PostgreSQL</span><small class="bench-matrix-detail">128 committed writes · 16 pooled tasks</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">13.9 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:69.64%"></i></span><span class="bench-badge faster">up to 1.44× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">20.0 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">19.8 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:99.30%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">PgBouncer transaction pooling</span><small class="bench-matrix-detail">128 committed writes · transaction mode</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">13.5 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:66.31%"></i></span><span class="bench-badge faster">1.51× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">20.2 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:99.48%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">20.3 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
</tbody>
</table>

The second deployment uses PgBouncer 1.25.2 in transaction mode with named-statement tracking; Gres declares that capability with `auto_prepare=True`. Client pinned to CPUs 12,14,28,30 and server to CPUs 13,15,29,31. PgBouncer runs on CPUs 13,15,29,31 (shared with PostgreSQL). Cgroup CPU budget (client, proxy, server): 400000 µs per 100000 µs period. See [Workload notes](#workloads).

## Pooled query throughput {#results}

<span id="result-pooling"></span>

Sixteen tasks share four connections using [default pool settings](#workloads). Each query checks out a connection, reads one value, and returns the connection to the pool.

<figure class="bench-rate"><figcaption>Queries per second</figcaption><ul><li><span>Gres</span><span class="bench-track" aria-hidden="true"><i style="width:99.238%"></i><em class="bench-whisker" style="left:97.627%;width:2.373%"></em></span><b>28,048</b></li><li><span>asyncpg</span><span class="bench-track" aria-hidden="true"><i style="width:39.879%"></i><em class="bench-whisker" style="left:39.216%;width:1.263%"></em></span><b>11,271</b></li><li><span>Psycopg</span><span class="bench-track" aria-hidden="true"><i style="width:52.059%"></i><em class="bench-whisker" style="left:51.777%;width:0.738%"></em></span><b>14,714</b></li></ul></figure>

## Single-read latency {#result-latency}

One connection reads one primary key at a time and returns a typed Python row with decoded JSONB. The solid bar ends at the median. The line ends at p95: 95% of reads in a process finished within that time.

<figure class="bench-lat"><figcaption>Time per lookup (µs)</figcaption><div class="bench-lat-head"><span>Driver</span><span>Median</span><span></span><span>p95</span></div><div><span>Gres</span><b>52.1</b><span class="bench-lat-track" aria-hidden="true"><i style="width:77.793%"></i><em style="width:13.018%"></em></span><b>60.8</b></div><div><span>asyncpg</span><b>56.9</b><span class="bench-lat-track" aria-hidden="true"><i style="width:85.043%"></i><em style="width:12.606%"></em></span><b>65.4</b></div><div><span>Psycopg</span><b>57.1</b><span class="bench-lat-track" aria-hidden="true"><i style="width:85.338%"></i><em style="width:14.662%"></em></span><b>66.9</b></div></figure>

**Median and p95:** Gres is faster than asyncpg and Psycopg.

384 reads per process, 36 fresh processes per driver.

## Time and memory for a large result {#result-memory}

Lower left means a faster fetch **and** less client memory. Time measures a warmed fetch; memory is the increase in peak resident set size during the first fetch, excluding PostgreSQL.

<figure class="bench-cost"><figcaption>524,288 rows returned as Python tuples</figcaption><div class="bench-cost-layout"><svg viewBox="0 0 308 208" aria-hidden="true" focusable="false"><text x="40" y="14">Peak memory growth (MiB)</text><path class="bench-grid" d="M40 162h242"/><text x="32" y="166" text-anchor="end">60</text><path class="bench-grid" d="M40 128.75h242"/><text x="32" y="132.75" text-anchor="end">80</text><path class="bench-grid" d="M40 95.5h242"/><text x="32" y="99.5" text-anchor="end">100</text><path class="bench-grid" d="M40 62.25h242"/><text x="32" y="66.25" text-anchor="end">120</text><path class="bench-grid" d="M40 29h242"/><text x="32" y="33" text-anchor="end">140</text><path class="bench-grid" d="M40 29v133"/><text x="40" y="180" text-anchor="middle">200</text><path class="bench-grid" d="M120.667 29v133"/><text x="120.667" y="180" text-anchor="middle">250</text><path class="bench-grid" d="M201.333 29v133"/><text x="201.333" y="180" text-anchor="middle">300</text><path class="bench-grid" d="M282 29v133"/><text x="282" y="180" text-anchor="middle">350</text><g class="bench-point gres"><path d="M64.54 125.16H68.64 M64.54 122.16v6 M68.64 122.16v6 M65.81 125.43V125.00 M62.81 125.43h6 M62.81 125.00h6"/><circle cx="65.81" cy="125.16" r="2.7"/><text x="65.81" y="117.16" text-anchor="middle">Gres</text></g><g class="bench-point asyncpg"><path d="M208.79 63.71H212.62 M208.79 60.71v6 M212.62 60.71v6 M211.01 63.83V63.68 M208.01 63.83h6 M208.01 63.68h6"/><circle cx="211.01" cy="63.71" r="2.7"/><text x="211.01" y="55.71" text-anchor="middle">asyncpg</text></g><g class="bench-point psycopg"><path d="M84.58 92.38H89.16 M84.58 89.38v6 M89.16 89.38v6 M86.45 92.55V92.15 M83.45 92.55h6 M83.45 92.15h6"/><circle cx="86.45" cy="92.38" r="2.7"/><text x="86.45" y="84.38" text-anchor="middle">Psycopg</text></g><text x="282" y="201" text-anchor="end">Fetch time (ms)</text></svg><table aria-label="Fetch time and peak client memory growth"><thead><tr><th scope="col">Driver</th><th scope="col">Fetch (ms)</th><th scope="col">Growth (MiB)</th></tr></thead><tbody><tr><th scope="row">Gres</th><td>216</td><td>82.2</td></tr><tr><th scope="row">asyncpg</th><td>306</td><td>119.1</td></tr><tr><th scope="row">Psycopg</th><td>229</td><td>101.9</td></tr></tbody></table></div></figure>

**Fetch time:** Gres is faster than asyncpg and Psycopg. **Memory growth:** Gres uses less memory than asyncpg and Psycopg.

## One client process versus 8 {#result-saturated}

The client CPU set stays fixed. Each process runs its own batch: 256 queries through a pool, or 128 lookups on a dedicated connection. Values are **milliseconds per batch**, not aggregate throughput. Each pair compares the two measured process counts.

<div class="bench-scales">
<figure class="bench-scale"><figcaption>Pooled queries <small>· ms per batch</small></figcaption><p class="bench-col-key"><span>1 process</span><span>8 processes</span></p><div class="bench-columns"><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:10.009%"></span><i aria-hidden="true" style="bottom:9.932%;height:0.241%"></i><b style="bottom:10.174%"><span class="bench-sr">Gres, 1 process: </span>9.13</b></span><span class="bench-lane"><span class="bench-col many" style="height:73.489%"></span><i aria-hidden="true" style="bottom:63.988%;height:15.498%"></i><b style="bottom:79.487%"><span class="bench-sr">Gres, 8 processes: </span>67.0</b></span></span><span>Gres</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:24.906%"></span><i aria-hidden="true" style="bottom:24.537%;height:0.790%"></i><b style="bottom:25.327%"><span class="bench-sr">asyncpg, 1 process: </span>22.7</b></span><span class="bench-lane"><span class="bench-col many" style="height:94.680%"></span><i aria-hidden="true" style="bottom:87.027%;height:12.973%"></i><b style="bottom:100.000%"><span class="bench-sr">asyncpg, 8 processes: </span>86.3</b></span></span><span>asyncpg</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:19.079%"></span><i aria-hidden="true" style="bottom:18.913%;height:0.270%"></i><b style="bottom:19.183%"><span class="bench-sr">Psycopg, 1 process: </span>17.4</b></span><span class="bench-lane"><span class="bench-col many" style="height:63.382%"></span><i aria-hidden="true" style="bottom:47.978%;height:19.801%"></i><b style="bottom:67.779%"><span class="bench-sr">Psycopg, 8 processes: </span>57.8</b></span></span><span>Psycopg</span></div></div></figure>
<figure class="bench-scale"><figcaption>Primary-key lookup <small>· ms per batch</small></figcaption><p class="bench-col-key"><span>1 process</span><span>8 processes</span></p><div class="bench-columns"><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:24.321%"></span><i aria-hidden="true" style="bottom:23.722%;height:1.408%"></i><b style="bottom:25.130%"><span class="bench-sr">Gres, 1 process: </span>6.89</b></span><span class="bench-lane"><span class="bench-col many" style="height:95.918%"></span><i aria-hidden="true" style="bottom:79.464%;height:20.536%"></i><b style="bottom:100.000%"><span class="bench-sr">Gres, 8 processes: </span>27.2</b></span></span><span>Gres</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:26.361%"></span><i aria-hidden="true" style="bottom:25.989%;height:0.882%"></i><b style="bottom:26.872%"><span class="bench-sr">asyncpg, 1 process: </span>7.46</b></span><span class="bench-lane"><span class="bench-col many" style="height:74.726%"></span><i aria-hidden="true" style="bottom:70.109%;height:16.159%"></i><b style="bottom:86.268%"><span class="bench-sr">asyncpg, 8 processes: </span>21.2</b></span></span><span>asyncpg</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:26.177%"></span><i aria-hidden="true" style="bottom:25.770%;height:0.900%"></i><b style="bottom:26.670%"><span class="bench-sr">Psycopg, 1 process: </span>7.41</b></span><span class="bench-lane"><span class="bench-col many" style="height:69.399%"></span><i aria-hidden="true" style="bottom:62.862%;height:15.682%"></i><b style="bottom:78.545%"><span class="bench-sr">Psycopg, 8 processes: </span>19.6</b></span></span><span>Psycopg</span></div></div></figure>
</div>

## Workload timings

One client process, median milliseconds per batch. Lookups return 128 typed rows. Writes include commit; spatial exports preserve point order and nulls. A dagger (†) marks a comparison with no clear difference from Gres.

### Application lookups {#result-lookups}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">Primary-key lookup</span><small class="bench-matrix-detail">128 typed dataclass rows · parsed JSONB</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">6.89 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:92.26%"></i></span><span class="bench-badge faster">up to 1.09× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.46 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.41 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:99.30%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">UUID-key lookup</span><small class="bench-matrix-detail">128 typed rows · UUID key & JSONB</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">7.01 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:91.98%"></i></span><span class="bench-badge faster">up to 1.08× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.59 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:99.62%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.62 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
</tbody>
</table>

### Bulk writes {#result-bulk}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">2,048 batched inserts</span><small class="bench-matrix-detail">2,048 parameterized inserts · 1 transaction</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">6.34 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:53.29%"></i></span><span class="bench-badge faster">up to 1.87× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.73 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:64.90%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">11.91 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">COPY of 8,192 rows</span><small class="bench-matrix-detail">8,192 Python rows · binary COPY & commit</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">5.01 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:40.91%"></i></span><span class="bench-badge faster">up to 2.4× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">12.25 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">11.50 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:93.93%"></i></span></td></tr>
</tbody>
</table>

### PostGIS exports {#result-spatial}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">8,192 points as EWKB</span><small class="bench-matrix-detail">8,192 nullable points · ST_AsEWKB tuples</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">2.89 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:72.10%"></i></span><span class="bench-badge faster">up to 1.39× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">4.01 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">3.33 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:83.00%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">8,192 points as GeoArrow</span><small class="bench-matrix-detail">8,192 nullable points · Arrow batches</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">3.56 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:52.55%"></i></span><span class="bench-badge faster">up to 1.92× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">6.49 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:95.79%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">6.78 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
</tbody>
</table>

### Preparation controls {#lookup-controls}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">Prepared lookup</span><small class="bench-matrix-detail">128 typed rows · explicitly prepared</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">6.26 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:87.30%"></i></span><span class="bench-badge faster">up to 1.13× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.06 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:98.47%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.17 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
<tr class="bench-row-mixed"><th scope="row"><span class="bench-matrix-label">Lookup, statement cache off</span><small class="bench-matrix-detail">128 typed rows · automatic reuse disabled</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">13.04 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:68.39%"></i></span><span class="bench-badge mixed">1.47× vs asyncpg</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">19.07 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">10.90 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:57.16%"></i></span></td></tr>
</tbody>
</table>

## Test environment {#environment}

Gres 1.0.0, asyncpg 0.32.0, Psycopg 3.3.9. PostgreSQL 19.0 with PostGIS 3.6.4 over a Unix socket. CPython 3.15.1 on Linux-7.3.6-x86_64-with-glibc2.44.

AMD Ryzen 9 5950X 16-Core Processor. Client pinned to CPUs 12,14,28,30 and server to CPUs 13,15,29,31. Cgroup CPU budget (client, server): 400000 µs per 100000 µs period.

Gres used the release profile with profile-guided optimization.

CPU contention check: 2 of 590 three-driver blocks were discarded and retried as whole blocks. The decision used CPU load, not benchmark timings.

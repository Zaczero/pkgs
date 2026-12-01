Gres reached **36,600 [pooled queries per second](#results)** (up to 3.1× peers), **51.7 µs** median [single-read latency](#result-latency), **4.88 ms** for [8,192-row binary COPY](#result-bulk) (up to 2.5× faster), and **216 ms / 82 MiB** peak client memory growth for [524,288 rows](#result-memory).

**Reading the charts.** Values are medians. Capped whiskers show 95% confidence intervals across process blocks; the latency chart instead shows the median and p95 of individual reads. A dagger (†) or a note of no clear difference means the paired runs did not resolve a difference.

## Inventory reservations {#deployments}

Time to commit 128 inventory reservations on local PostgreSQL 19. Sixteen tasks share each driver's default pool. Each reservation updates stock and inserts a row in one transaction on logged tables. Lower times are better.

<table class="bench-matrix">
<thead><tr><th scope="col">Deployment</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">Direct PostgreSQL</span><small class="bench-matrix-detail">128 committed writes · 16 pooled tasks</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">14.6 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:74.03%"></i></span><span class="bench-badge faster">up to 1.34× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">19.1 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:97.42%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">19.7 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">PgBouncer transaction pooling</span><small class="bench-matrix-detail">128 committed writes · transaction mode</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">14.6 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:71.27%"></i></span><span class="bench-badge faster">up to 1.41× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">19.8 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:96.51%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">20.5 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
</tbody>
</table>

The second deployment uses PgBouncer 1.25.2 in transaction mode with named-statement tracking; Gres declares that capability with `auto_prepare=True`. See [Workload notes](#workloads).

## Pooled query throughput {#results}

<span id="result-pooling"></span>

Sixteen tasks share four connections using [default pool settings](#workloads). Each query checks out a connection, reads one value, and returns the connection to the pool.

<figure class="bench-rate"><figcaption>Queries per second</figcaption><ul><li><span>Gres</span><span class="bench-track" aria-hidden="true"><i style="width:98.520%"></i><em class="bench-whisker" style="left:92.893%;width:7.107%"></em></span><b>36,635</b></li><li><span>asyncpg</span><span class="bench-track" aria-hidden="true"><i style="width:30.664%"></i><em class="bench-whisker" style="left:30.328%;width:0.804%"></em></span><b>11,402</b></li><li><span>Psycopg</span><span class="bench-track" aria-hidden="true"><i style="width:39.564%"></i><em class="bench-whisker" style="left:39.203%;width:0.560%"></em></span><b>14,712</b></li></ul></figure>

## Single-read latency {#result-latency}

One connection reads one primary key at a time and returns a typed Python row with decoded JSONB. The solid bar ends at the median. The line ends at p95: 95% of reads in a process finished within that time.

<figure class="bench-lat"><figcaption>Time per lookup (µs)</figcaption><div class="bench-lat-head"><span>Driver</span><span>Median</span><span></span><span>p95</span></div><div><span>Gres</span><b>51.7</b><span class="bench-lat-track" aria-hidden="true"><i style="width:81.575%"></i><em style="width:11.147%"></em></span><b>58.8</b></div><div><span>asyncpg</span><b>56.1</b><span class="bench-lat-track" aria-hidden="true"><i style="width:88.457%"></i><em style="width:11.543%"></em></span><b>63.4</b></div><div><span>Psycopg</span><b>52.8</b><span class="bench-lat-track" aria-hidden="true"><i style="width:83.279%"></i><em style="width:16.276%"></em></span><b>63.1</b></div></figure>

**Median and p95:** Gres is faster than asyncpg and Psycopg.

384 reads per process, 36 fresh processes per driver.

## Time and memory for a large result {#result-memory}

Lower left means a faster fetch **and** less client memory. Time measures a warmed fetch; memory is the increase in peak resident set size during the first fetch, excluding PostgreSQL.

<figure class="bench-cost"><figcaption>524,288 rows returned as Python tuples</figcaption><div class="bench-cost-layout"><svg viewBox="0 0 308 208" aria-hidden="true" focusable="false"><text x="40" y="14">Peak memory growth (MiB)</text><path class="bench-grid" d="M40 162h242"/><text x="32" y="166" text-anchor="end">60</text><path class="bench-grid" d="M40 128.75h242"/><text x="32" y="132.75" text-anchor="end">80</text><path class="bench-grid" d="M40 95.5h242"/><text x="32" y="99.5" text-anchor="end">100</text><path class="bench-grid" d="M40 62.25h242"/><text x="32" y="66.25" text-anchor="end">120</text><path class="bench-grid" d="M40 29h242"/><text x="32" y="33" text-anchor="end">140</text><path class="bench-grid" d="M40 29v133"/><text x="40" y="180" text-anchor="middle">200</text><path class="bench-grid" d="M120.667 29v133"/><text x="120.667" y="180" text-anchor="middle">250</text><path class="bench-grid" d="M201.333 29v133"/><text x="201.333" y="180" text-anchor="middle">300</text><path class="bench-grid" d="M282 29v133"/><text x="282" y="180" text-anchor="middle">350</text><g class="bench-point gres"><path d="M65.20 125.39H67.78 M65.20 122.39v6 M67.78 122.39v6 M66.37 125.46V125.24 M63.37 125.46h6 M63.37 125.24h6"/><circle cx="66.37" cy="125.39" r="2.7"/><text x="66.37" y="117.39" text-anchor="middle">Gres</text></g><g class="bench-point asyncpg"><path d="M203.21 63.89H209.54 M203.21 60.89v6 M209.54 60.89v6 M203.72 63.94V63.83 M200.72 63.94h6 M200.72 63.83h6"/><circle cx="203.72" cy="63.89" r="2.7"/><text x="203.72" y="55.89" text-anchor="middle">asyncpg</text></g><g class="bench-point psycopg"><path d="M81.10 92.41H84.81 M81.10 89.41v6 M84.81 89.41v6 M83.20 92.52V92.19 M80.20 92.52h6 M80.20 92.19h6"/><circle cx="83.20" cy="92.41" r="2.7"/><text x="83.20" y="84.41" text-anchor="middle">Psycopg</text></g><text x="282" y="201" text-anchor="end">Fetch time (ms)</text></svg><table aria-label="Fetch time and peak client memory growth"><thead><tr><th scope="col">Driver</th><th scope="col">Fetch (ms)</th><th scope="col">Growth (MiB)</th></tr></thead><tbody><tr><th scope="row">Gres</th><td>216</td><td>82.0</td></tr><tr><th scope="row">asyncpg</th><td>301</td><td>119.0</td></tr><tr><th scope="row">Psycopg</th><td>227</td><td>101.9</td></tr></tbody></table></div></figure>

**Fetch time:** Gres is faster than asyncpg and Psycopg. **Memory growth:** Gres uses less memory than asyncpg and Psycopg.

## One client process versus 8 {#result-saturated}

The client CPU set stays fixed. Each process runs its own batch: 256 queries through a pool, or 128 lookups on a dedicated connection. Values are **milliseconds per batch**, not aggregate throughput. Each pair compares the two measured process counts.

<div class="bench-scales">
<figure class="bench-scale"><figcaption>Pooled queries <small>· ms per batch</small></figcaption><p class="bench-col-key"><span>1 process</span><span>8 processes</span></p><div class="bench-columns"><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:20.755%"></span><i aria-hidden="true" style="bottom:20.447%;height:1.564%"></i><b style="bottom:22.012%"><span class="bench-sr">Gres, 1 process: </span>6.99</b></span><span class="bench-lane"><span class="bench-col many" style="height:65.856%"></span><i aria-hidden="true" style="bottom:65.041%;height:1.448%"></i><b style="bottom:66.489%"><span class="bench-sr">Gres, 8 processes: </span>22.2</b></span></span><span>Gres</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:66.683%"></span><i aria-hidden="true" style="bottom:65.678%;height:1.742%"></i><b style="bottom:67.421%"><span class="bench-sr">asyncpg, 1 process: </span>22.5</b></span><span class="bench-lane"><span class="bench-col many" style="height:99.530%"></span><i aria-hidden="true" style="bottom:99.185%;height:0.815%"></i><b style="bottom:100.000%"><span class="bench-sr">asyncpg, 8 processes: </span>33.5</b></span></span><span>asyncpg</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:51.682%"></span><i aria-hidden="true" style="bottom:51.424%;height:0.735%"></i><b style="bottom:52.158%"><span class="bench-sr">Psycopg, 1 process: </span>17.4</b></span><span class="bench-lane"><span class="bench-col many" style="height:80.058%"></span><i aria-hidden="true" style="bottom:79.838%;height:0.375%"></i><b style="bottom:80.213%"><span class="bench-sr">Psycopg, 8 processes: </span>27.0</b></span></span><span>Psycopg</span></div></div></figure>
<figure class="bench-scale"><figcaption>Primary-key lookup <small>· ms per batch</small></figcaption><p class="bench-col-key"><span>1 process</span><span>8 processes</span></p><div class="bench-columns"><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:48.046%"></span><i aria-hidden="true" style="bottom:47.272%;height:1.715%"></i><b style="bottom:48.988%"><span class="bench-sr">Gres, 1 process: </span>6.86</b></span><span class="bench-lane"><span class="bench-col many" style="height:98.701%"></span><i aria-hidden="true" style="bottom:98.246%;height:1.754%"></i><b style="bottom:100.000%"><span class="bench-sr">Gres, 8 processes: </span>14.1</b></span></span><span>Gres</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:51.812%"></span><i aria-hidden="true" style="bottom:51.296%;height:1.058%"></i><b style="bottom:52.354%"><span class="bench-sr">asyncpg, 1 process: </span>7.40</b></span><span class="bench-lane"><span class="bench-col many" style="height:71.155%"></span><i aria-hidden="true" style="bottom:70.107%;height:2.171%"></i><b style="bottom:72.279%"><span class="bench-sr">asyncpg, 8 processes: </span>10.2</b></span></span><span>asyncpg</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:49.855%"></span><i aria-hidden="true" style="bottom:49.202%;height:1.616%"></i><b style="bottom:50.818%"><span class="bench-sr">Psycopg, 1 process: </span>7.12</b></span><span class="bench-lane"><span class="bench-col many" style="height:74.368%"></span><i aria-hidden="true" style="bottom:73.810%;height:3.880%"></i><b style="bottom:77.691%"><span class="bench-sr">Psycopg, 8 processes: </span>10.6</b></span></span><span>Psycopg</span></div></div></figure>
</div>

## Workload timings

One client process, median milliseconds per batch. Lookups return 128 typed rows. Writes include commit; spatial exports preserve point order and nulls. A dagger (†) marks a comparison with no clear difference from Gres.

### Application lookups {#result-lookups}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">Primary-key lookup</span><small class="bench-matrix-detail">128 typed dataclass rows · parsed JSONB</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">6.86 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:92.73%"></i></span><span class="bench-badge faster">up to 1.08× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.40 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.12 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:96.22%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">UUID-key lookup</span><small class="bench-matrix-detail">128 typed rows · UUID key & JSONB</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">7.06 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:94.13%"></i></span><span class="bench-badge faster">1.06× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.44 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:99.29%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.50 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
</tbody>
</table>

### Bulk writes {#result-bulk}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">2,048 batched inserts</span><small class="bench-matrix-detail">2,048 parameterized inserts · 1 transaction</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">6.35 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:53.62%"></i></span><span class="bench-badge faster">up to 1.87× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.68 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:64.90%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">11.84 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">COPY of 8,192 rows</span><small class="bench-matrix-detail">8,192 Python rows · binary COPY & commit</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">4.88 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:40.61%"></i></span><span class="bench-badge faster">up to 2.5× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">12.01 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">11.30 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:94.10%"></i></span></td></tr>
</tbody>
</table>

### PostGIS exports {#result-spatial}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">8,192 points as EWKB</span><small class="bench-matrix-detail">8,192 nullable points · ST_AsEWKB tuples</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">2.85 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:73.59%"></i></span><span class="bench-badge faster">up to 1.38× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">3.87 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">3.27 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:84.51%"></i></span></td></tr>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">8,192 points as GeoArrow</span><small class="bench-matrix-detail">8,192 nullable points · Arrow batches</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">3.16 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:51.40%"></i></span><span class="bench-badge faster">up to 2.0× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">5.82 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:94.45%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">6.16 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td></tr>
</tbody>
</table>

### Preparation controls {#lookup-controls}

<table class="bench-matrix">
<thead><tr><th scope="col">Workload</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>
<tbody>
<tr class="bench-row-faster"><th scope="row"><span class="bench-matrix-label">Prepared lookup</span><small class="bench-matrix-detail">128 typed rows · explicitly prepared</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">6.05 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:85.74%"></i></span><span class="bench-badge faster">up to 1.18× faster</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">7.06 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">6.99 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:99.12%"></i></span></td></tr>
<tr class="bench-row-mixed"><th scope="row"><span class="bench-matrix-label">Lookup, statement cache off</span><small class="bench-matrix-detail">128 typed rows · automatic reuse disabled</small></th><td class="bench-cell-gres"><span class="bench-matrix-head"><span class="bench-matrix-val">12.93 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="gres" style="width:68.62%"></i></span><span class="bench-badge mixed">1.46× vs asyncpg</span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">18.85 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:100.00%"></i></span></td><td class="bench-cell-peer"><span class="bench-matrix-head"><span class="bench-matrix-val">11.34 ms</span></span><span class="bench-matrix-track" aria-hidden="true"><i class="peer" style="width:60.18%"></i></span></td></tr>
</tbody>
</table>

## Test environment {#environment}

Gres 1.0.0, asyncpg 0.32.0, Psycopg 3.3.9. PostgreSQL 19.0 with PostGIS 3.6.4 over a Unix socket. CPython 3.15.1 on Linux-7.3.6-x86_64-with-glibc2.44.

AMD Ryzen 9 5950X 16-Core Processor. Client pinned to CPUs 8-11,24-27 and server to CPUs 12-15,28-31.

Gres used the release profile with profile-guided optimization ([wheel and profile identities](assets/benchmarks/build.json)).

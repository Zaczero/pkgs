With four connections shared by 16 tasks, Gres completed about 27,400 [pooled queries per second](#results). Fetching [524,288 rows](#result-memory) took 236 ms and added 82 MiB to peak client memory. The [single-read comparison](#result-latency) measures a different workload: one connection waiting for one typed row at a time.

**Reading the charts.** Values are medians. Capped whiskers show 95% confidence intervals across process blocks; the latency chart instead shows the median and p95 of individual reads. A dagger (†) or a note of no clear difference means the paired runs did not resolve a difference.

## Inventory reservations {#deployments}

Time to commit 128 inventory reservations on local PostgreSQL 19. Sixteen tasks share each driver's default pool. Each reservation updates stock and inserts a row in one transaction on logged tables. Lower times are better.

| Deployment | Gres (ms) | asyncpg (ms) | Psycopg (ms) |
| --- | ---: | ---: | ---: |
| Direct PostgreSQL | 20.2 | 26.3 | 24.7 |
| PgBouncer transaction pooling | 21.0 | 31.8 | 31.1 |

The second deployment uses PgBouncer 1.25.2 in transaction mode with named-statement tracking; Gres declares that capability with `auto_prepare=True`. See [Workload notes](#workloads).

## Pooled query throughput {#results}

<span id="result-pooling"></span>

Sixteen tasks share four connections using [default pool settings](#workloads). Each query checks out a connection, reads one value, and returns the connection to the pool.

<figure class="bench-rate"><figcaption>Queries per second</figcaption><ul><li><span>Gres</span><span class="bench-track" aria-hidden="true"><i style="width:96.831%"></i><em class="bench-whisker" style="left:91.652%;width:8.348%"></em></span><b>27,388</b></li><li><span>asyncpg</span><span class="bench-track" aria-hidden="true"><i style="width:37.153%"></i><em class="bench-whisker" style="left:36.068%;width:1.630%"></em></span><b>10,508</b></li><li><span>Psycopg</span><span class="bench-track" aria-hidden="true"><i style="width:48.003%"></i><em class="bench-whisker" style="left:47.211%;width:2.185%"></em></span><b>13,577</b></li></ul></figure>

## Single-read latency {#result-latency}

One connection reads one primary key at a time and returns a typed Python row with decoded JSONB. The solid bar ends at the median. The line ends at p95: 95% of reads in a process finished within that time.

<figure class="bench-lat"><figcaption>Time per lookup (µs)</figcaption><div class="bench-lat-head"><span>Driver</span><span>Median</span><span></span><span>p95</span></div><div><span>Gres</span><b>77.0</b><span class="bench-lat-track" aria-hidden="true"><i style="width:71.848%"></i><em style="width:28.152%"></em></span><b>107</b></div><div><span>asyncpg</span><b>73.9</b><span class="bench-lat-track" aria-hidden="true"><i style="width:68.991%"></i><em style="width:27.775%"></em></span><b>104</b></div><div><span>Psycopg</span><b>77.1</b><span class="bench-lat-track" aria-hidden="true"><i style="width:71.946%"></i><em style="width:26.209%"></em></span><b>105</b></div></figure>

**Median and p95:** No clear difference between Gres and either peer.

384 reads per process, 36 fresh processes per driver.

## Time and memory for a large result {#result-memory}

Lower left means a faster fetch **and** less client memory. Time measures a warmed fetch; memory is the increase in peak resident set size during the first fetch, excluding PostgreSQL.

<figure class="bench-cost"><figcaption>524,288 rows returned as Python tuples</figcaption><div class="bench-cost-layout"><svg viewBox="0 0 308 208" aria-hidden="true" focusable="false"><text x="40" y="14">Peak memory growth (MiB)</text><path class="bench-grid" d="M40 162h242"/><text x="32" y="166" text-anchor="end">60</text><path class="bench-grid" d="M40 128.75h242"/><text x="32" y="132.75" text-anchor="end">80</text><path class="bench-grid" d="M40 95.5h242"/><text x="32" y="99.5" text-anchor="end">100</text><path class="bench-grid" d="M40 62.25h242"/><text x="32" y="66.25" text-anchor="end">120</text><path class="bench-grid" d="M40 29h242"/><text x="32" y="33" text-anchor="end">140</text><path class="bench-grid" d="M40 29v133"/><text x="40" y="180" text-anchor="middle">200</text><path class="bench-grid" d="M100.5 29v133"/><text x="100.5" y="180" text-anchor="middle">250</text><path class="bench-grid" d="M161 29v133"/><text x="161" y="180" text-anchor="middle">300</text><path class="bench-grid" d="M221.5 29v133"/><text x="221.5" y="180" text-anchor="middle">350</text><path class="bench-grid" d="M282 29v133"/><text x="282" y="180" text-anchor="middle">400</text><g class="bench-point gres"><path d="M78.81 125.61H90.56 M78.81 122.61v6 M90.56 122.61v6 M82.97 125.82V125.21 M79.97 125.82h6 M79.97 125.21h6"/><circle cx="82.97" cy="125.61" r="2.7"/><text x="82.97" y="117.61" text-anchor="middle">Gres</text></g><g class="bench-point asyncpg"><path d="M201.43 63.87H222.23 M201.43 60.87v6 M222.23 60.87v6 M211.09 63.91V63.83 M208.09 63.91h6 M208.09 63.83h6"/><circle cx="211.09" cy="63.87" r="2.7"/><text x="211.09" y="55.87" text-anchor="middle">asyncpg</text></g><g class="bench-point psycopg"><path d="M96.93 93.34H128.74 M96.93 90.34v6 M128.74 90.34v6 M109.03 93.96V92.81 M106.03 93.96h6 M106.03 92.81h6"/><circle cx="109.03" cy="93.34" r="2.7"/><text x="109.03" y="85.34" text-anchor="middle">Psycopg</text></g><text x="282" y="201" text-anchor="end">Fetch time (ms)</text></svg><table aria-label="Fetch time and peak client memory growth"><thead><tr><th scope="col">Driver</th><th scope="col">Fetch (ms)</th><th scope="col">Growth (MiB)</th></tr></thead><tbody><tr><th scope="row">Gres</th><td>236</td><td>81.9</td></tr><tr><th scope="row">asyncpg</th><td>341</td><td>119.0</td></tr><tr><th scope="row">Psycopg</th><td>257</td><td>101.3</td></tr></tbody></table></div></figure>

**Fetch time:** Gres is faster than asyncpg and Psycopg. **Memory growth:** Gres uses less memory than asyncpg and Psycopg.

## One client process versus 8 {#result-saturated}

The client CPU set stays fixed. Each process runs its own batch: 256 queries through a pool, or 128 lookups on a dedicated connection. Values are **milliseconds per batch**, not aggregate throughput. Each pair compares the two measured process counts.

<div class="bench-scales">
<figure class="bench-scale"><figcaption>Pooled queries <small>· ms per batch</small></figcaption><p class="bench-col-key"><span>1 process</span><span>8 processes</span></p><div class="bench-columns"><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:25.445%"></span><i aria-hidden="true" style="bottom:24.638%;height:2.244%"></i><b style="bottom:26.883%"><span class="bench-sr">Gres, 1 process: </span>9.35</b></span><span class="bench-lane"><span class="bench-col many" style="height:68.250%"></span><i aria-hidden="true" style="bottom:66.727%;height:7.887%"></i><b style="bottom:74.614%"><span class="bench-sr">Gres, 8 processes: </span>25.1</b></span></span><span>Gres</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:66.317%"></span><i aria-hidden="true" style="bottom:65.358%;height:2.953%"></i><b style="bottom:68.311%"><span class="bench-sr">asyncpg, 1 process: </span>24.4</b></span><span class="bench-lane"><span class="bench-col many" style="height:98.133%"></span><i aria-hidden="true" style="bottom:96.389%;height:3.611%"></i><b style="bottom:100.000%"><span class="bench-sr">asyncpg, 8 processes: </span>36.0</b></span></span><span>asyncpg</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:51.327%"></span><i aria-hidden="true" style="bottom:49.879%;height:2.309%"></i><b style="bottom:52.188%"><span class="bench-sr">Psycopg, 1 process: </span>18.9</b></span><span class="bench-lane"><span class="bench-col many" style="height:76.782%"></span><i aria-hidden="true" style="bottom:75.802%;height:2.586%"></i><b style="bottom:78.388%"><span class="bench-sr">Psycopg, 8 processes: </span>28.2</b></span></span><span>Psycopg</span></div></div></figure>
<figure class="bench-scale"><figcaption>Primary-key lookup <small>· ms per batch</small></figcaption><p class="bench-col-key"><span>1 process</span><span>8 processes</span></p><div class="bench-columns"><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:60.405%"></span><i aria-hidden="true" style="bottom:56.409%;height:7.450%"></i><b style="bottom:63.859%"><span class="bench-sr">Gres, 1 process: </span>9.31</b></span><span class="bench-lane"><span class="bench-col many" style="height:97.829%"></span><i aria-hidden="true" style="bottom:95.825%;height:4.175%"></i><b style="bottom:100.000%"><span class="bench-sr">Gres, 8 processes: </span>15.1</b></span></span><span>Gres</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:58.598%"></span><i aria-hidden="true" style="bottom:53.511%;height:8.339%"></i><b style="bottom:61.850%"><span class="bench-sr">asyncpg, 1 process: </span>9.04</b></span><span class="bench-lane"><span class="bench-col many" style="height:72.646%"></span><i aria-hidden="true" style="bottom:67.129%;height:8.128%"></i><b style="bottom:75.258%"><span class="bench-sr">asyncpg, 8 processes: </span>11.2</b></span></span><span>asyncpg</span></div><div class="bench-col-group"><span class="bench-col-area"><span class="bench-lane"><span class="bench-col single" style="height:56.214%"></span><i aria-hidden="true" style="bottom:53.187%;height:7.845%"></i><b style="bottom:61.032%"><span class="bench-sr">Psycopg, 1 process: </span>8.67</b></span><span class="bench-lane"><span class="bench-col many" style="height:74.923%"></span><i aria-hidden="true" style="bottom:70.532%;height:7.034%"></i><b style="bottom:77.566%"><span class="bench-sr">Psycopg, 8 processes: </span>11.6</b></span></span><span>Psycopg</span></div></div></figure>
</div>

## Workload timings

One client process, median milliseconds per batch. Lookups return 128 typed rows. Writes include commit; spatial exports preserve point order and nulls. A dagger (†) marks a comparison with no clear difference from Gres.

### Application lookups {#result-lookups}

| Workload | Gres (ms) | asyncpg (ms) | Psycopg (ms) |
| --- | ---: | ---: | ---: |
| Primary-key lookup | 9.31 | 9.04 † | 8.67 † |
| UUID-key lookup | 13.47 | 12.08 | 10.53 |

### Bulk writes {#result-bulk}

| Workload | Gres (ms) | asyncpg (ms) | Psycopg (ms) |
| --- | ---: | ---: | ---: |
| 2,048 batched inserts | 7.54 | 9.31 | 12.75 |
| COPY of 8,192 rows | 5.64 | 12.72 | 12.21 |

### PostGIS exports {#result-spatial}

| Workload | Gres (ms) | asyncpg (ms) | Psycopg (ms) |
| --- | ---: | ---: | ---: |
| 8,192 points as EWKB | 2.98 | 3.90 | 3.33 |
| 8,192 points as GeoArrow | 3.73 | 6.23 | 6.98 |

### Preparation controls {#lookup-controls}

| Workload | Gres (ms) | asyncpg (ms) | Psycopg (ms) |
| --- | ---: | ---: | ---: |
| Prepared lookup | 7.86 | 8.33 | 8.27 |
| Lookup, statement cache off | 19.17 | 25.75 | 15.32 |

## Test environment {#environment}

Gres 1.0.0, asyncpg 0.32.0, Psycopg 3.3.9. PostgreSQL 19.0 with PostGIS 3.6.4 over a Unix socket. CPython 3.15.1 on Linux-7.3.6-x86_64-with-glibc2.44.

AMD Ryzen 9 5950X 16-Core Processor. Client pinned to CPUs 8-11,24-27 and server to CPUs 12-15,28-31.

Gres used the release profile with profile-guided optimization ([wheel and profile identities](assets/benchmarks/build.json)).

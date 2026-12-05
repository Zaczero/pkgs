---
description: Compare gometry with Shapely, Spherely, GeoPandas, pyproj, H3, and other Python libraries across planar, spherical, CRS, grid, and spatial-index workloads.
hide:
  - navigation
---

# Benchmarks

Compare call times for planar geometry, great-circle geometry, coordinate
transforms, grids, and spatial-index queries. Each workload pairs gometry
with a reference implementation or a Python library such as
[Shapely](https://shapely.readthedocs.io/),
[Spherely](https://spherely.readthedocs.io/),
[GeoPandas](https://geopandas.org/), or [pyproj](https://pyproj4.github.io/pyproj/).
The tables name the comparator and the inputs for each operation.

<!-- benchmark-verdict -->

## API comparisons

<!-- benchmark-comparisons -->

## Reference implementations

Ellipsoidal area and length along straight longitude/latitude edges are
compared with a Python/[NumPy](https://numpy.org/) quadrature reference.

<!-- benchmark-references -->

## Scaling

Each point shows the median call time at that size. The shaded band shows the
range of medians from individual rounds, not a confidence interval. Below each
chart, the ratio at the largest size divides the comparator's time by gometry's
time in each round and takes the median. A ratio above 1 favors gometry; the
label accounts for uncertainty.

<!-- benchmark-scaling -->

## Methodology

Each round measures both libraries in separate processes, alternating which
goes first. Before timing, the harness checks the result of each workload
for equivalent values, such as row counts, coordinates, or topology. Some
gometry calls do extra work: predicates and overlays use exact topology,
[`coverage_union_all`][gometry.coverage_union_all] validates the coverage,
geographic operations check coordinate domains, and
[`from_geojson`][gometry.from_geojson] keeps feature properties and IDs.

A separate MVT profile compares tile-local [`to_mvt`][gometry.to_mvt] encoding
and [`from_mvt`][gometry.from_mvt] decoding with the Python
[`mapbox-vector-tile`](https://github.com/tilezen/mapbox-vector-tile) package,
using point and mixed-geometry layers.
These codec measurements start with prepared tile-local geometry and exclude
source selection, projection, and clipping. The libraries encode and decode
equivalent values but return different Python representations.

Ratios summarize paired call times. Labels use confidence intervals with at
least 95% coverage and a 3% practical-equivalence margin:

| Label | Meaning |
| --- | --- |
| Faster / slower | The entire interval is beyond the 3% margin. |
| Similar | The entire interval is within the margin. |
| Inconclusive | The interval is too wide or crosses a decision boundary. |

The processes are pinned to one CPU. Pairing helps account for changes in host
load, but CPU frequency and contention can still affect timings.

<!-- benchmark-environment -->

To run the comparisons yourself, use the [gometry benchmark harness](https://github.com/Zaczero/pkgs/blob/main/gometry/benches/drivers/bench.py).

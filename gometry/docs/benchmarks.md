---
description: Compare gometry with Shapely, Spherely, GeoPandas, pyproj, H3, and other Python libraries across planar, spherical, CRS, grid, and spatial-index workloads.
hide:
  - navigation
---

# Benchmarks

**gometry is faster on 81 of 86 measured workloads**, comparing against
[Shapely](https://shapely.readthedocs.io/),
[Spherely](https://spherely.readthedocs.io/),
[GeoPandas](https://geopandas.org/),
[pyproj](https://pyproj4.github.io/pyproj/),
[h3-py](https://uber.github.io/h3-py/),
[pygeohash](https://github.com/wdm0006/pygeohash),
[Mercantile](https://mercantile.readthedocs.io/), and
[mapbox-vector-tile](https://github.com/tilezen/mapbox-vector-tile) across
planar geometry, spherical great-circle geometry, coordinate transforms, grids,
and [`SpatialIndex`][gometry.SpatialIndex] queries. gometry is faster on every
compared Shapely, pyproj, h3-py, pygeohash, Mercantile, and NumPy reference
workload, on 3 of 4 GeoPandas workloads (fixed-precision district dissolve is
inconclusive), and on 12 of 16 Spherely spherical workloads (holed multipart
spherical polygon containment is slower than Spherely).

## API comparisons

--8<-- "benches/results/current/summary.md:comparisons"

## Reference implementations

Ellipsoidal area and length along straight longitude/latitude edges are
compared with a Python/[NumPy](https://numpy.org/) quadrature reference.

--8<-- "benches/results/current/summary.md:references"

## Scaling

Call time as input or output size grows. Shaded bands show the range across
paired process blocks.

<!-- benchmark-scaling -->

## Methodology

Each workload uses six to twelve paired measurements after warm-up, alternating
which library runs first. Outputs are checked for equivalent rows, types,
coordinates, and topology before timing. Where gometry performs stricter work
than a comparator—such as exact arithmetic predicates and overlay, occupied-support
semantics, automatic coverage validation in
[`coverage_union_all`][gometry.coverage_union_all], geographic
domain admission, or retaining full feature properties and IDs in
[`from_geojson`][gometry.from_geojson]—those guarantees stay enabled during timing rather than being
bypassed for benchmark parity.

A separate MVT profile compares tile-local [`to_mvt`][gometry.to_mvt] encoding
and [`from_mvt`][gometry.from_mvt] decoding with the Python
[`mapbox-vector-tile`](https://github.com/tilezen/mapbox-vector-tile) package,
using point and mixed-geometry layers.
These codec measurements start with prepared tile-local geometry; source
selection, projection, and clipping are outside their timing boundary.
Encoding and decoding compare equivalent values, while their Python result
representations differ.

Ratios summarize paired call times. Labels use confidence intervals with at
least 95% coverage and a 3% practical-equivalence margin:

| Label | Meaning |
| --- | --- |
| Faster / slower | The entire interval is beyond the 3% margin. |
| Similar | The entire interval is within the margin. |
| Inconclusive | The interval is too wide or crosses a decision boundary. |

Measurements used one pinned CPU with the powersave governor and concurrent
host activity.

--8<-- "benches/results/current/summary.md:environment"

--8<-- "benches/results/current/summary.md:evidence"

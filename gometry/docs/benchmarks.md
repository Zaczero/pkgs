---
description: Compare gometry with Shapely, pyproj, H3, and other Python libraries across geometry, CRS transforms, grids, and spatial indexes.
hide:
  - navigation
---

# Benchmarks

**gometry is faster than every compared library across all 63 measured paired
workloads** on the recorded single-host run, comparing against
[Shapely](https://shapely.readthedocs.io/),
[GeoPandas](https://geopandas.org/),
[pyproj](https://pyproj4.github.io/pyproj/),
[h3-py](https://uber.github.io/h3-py/),
[pygeohash](https://github.com/wdm0006/pygeohash),
[Mercantile](https://mercantile.readthedocs.io/), and
[mapbox-vector-tile](https://github.com/tilezen/mapbox-vector-tile) across
geometry, coordinate transforms, grids, and
[`SpatialIndex`][gometry.SpatialIndex] queries. Spherical great-circle engines
such as [Spherely](https://spherely.readthedocs.io/) solve a different geometry
model and are not paired against planar-chart or ellipsoidal workloads here.

## API comparisons {#all-measured-comparisons}

--8<-- "benches/results/current/summary.md:comparisons"

## Reference implementations

Ellipsoidal area and length along straight longitude/latitude edges are
compared with a Python/[NumPy](https://numpy.org/) quadrature reference.

--8<-- "benches/results/current/summary.md:references"

## Scaling

<span id="scaling-curves"></span>

Call time as input or output size grows. Shaded bands show the range across
paired process blocks.

<!-- benchmark-scaling -->

## Methodology {#what-the-run-measures}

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

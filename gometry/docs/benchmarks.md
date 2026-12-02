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

--8<-- "benches/results/current/summary.md:comparisons"

## Reference implementations

Ellipsoidal area and length along straight longitude/latitude edges are
compared with a Python/[NumPy](https://numpy.org/) quadrature reference.

--8<-- "benches/results/current/summary.md:references"

## Scaling

Each point is a median call time at the indicated input or output size. The
shaded band spans the paired process blocks; it is not a confidence interval.
The caption reports the median of the paired time ratios at the rightmost
point. A ratio above 1 favors gometry; the verdict accounts for uncertainty.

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

Timings use one pinned CPU. Paired blocks reduce shared host drift; they do
not remove the effects of CPU frequency changes or contention.

--8<-- "benches/results/current/summary.md:environment"

--8<-- "benches/results/current/summary.md:evidence"

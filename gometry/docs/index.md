---
description: A geospatial engine for Python, written in Rust. Self-contained wheels for geometry, geodesy, coordinate systems, grids, and spatial indexing — no system libraries to install.
hide:
  - navigation
  - toc
---

<div class="hero hero-split" markdown>
<div class="hero-copy" markdown>

# Geospatial computing <span>for Python</span>

Geometry, geodesy, coordinate systems, grids, and spatial indexing, built in
Rust. Self-contained wheels — no system libraries to install.

[Get started](installation.md){ .md-button .md-button--primary }
[User guide](guide/index.md){ .md-button }

```bash
uv add gometry
```

</div>
<div class="hero-panel" markdown>

```python exec="on" source="block" result="text"
import gometry as gm

wgs84 = gm.Space(crs=4326)
origin = gm.Point(2.2945, 48.8584, space=wgs84)
landmarks = {
    "Arc de Triomphe": (2.2950, 48.8738),
    "Louvre": (2.3376, 48.8606),
    "Notre-Dame": (2.3499, 48.8530),
    "Versailles": (2.1204, 48.8049),
}

print("Within 5 km of the Eiffel Tower")
for name, coordinates in landmarks.items():
    place = gm.Point(*coordinates, space=wgs84)
    distance = gm.distance(origin, place)
    if distance <= 5_000:
        print(f"{name:<18} {distance / 1_000:>4.1f} km")
```

With EPSG:4326 attached, [`distance`][gometry.distance] is geodesic and in meters.

</div>
</div>

<div class="grid cards" markdown>

-   :material-earth:{ .lg .middle } **Explicit Earth model**

    ---

    Every geometry carries its CRS, curve model, and epoch in a [`Space`][gometry.Space].
    No guessing whether [`area`][gometry.Geometry.area] is degrees² or m², or whether
    [`buffer(100)`][gometry.Geometry.buffer] means meters.

    [:octicons-arrow-right-24: Measurement & the CRS](guide/crs.md)

-   :material-flash:{ .lg .middle } **Native, vectorized**

    ---

    Batched Rust kernels, [NumPy](https://numpy.org/)-native outputs, [GeoArrow](https://geoarrow.org/)-compatible interchange, and
    [vectorized array methods](guide/arrays.md). Scalar calls stay a single, ordinary method call.

    [:octicons-arrow-right-24: Benchmarks](benchmarks.md)

-   :material-vector-polygon:{ .lg .middle } **Grids, indexes, geodesy**

    ---

    [H3](https://h3geo.org/), [S2](https://s2geometry.io/), geohash, and tile covers with configurable coverage rules, spatial indexing,
    and ellipsoidal geodesics — all on one geometry type.

    [:octicons-arrow-right-24: Discrete grids](guide/grids.md)

</div>

## Why gometry

<div class="rationale" markdown>

### Explicit CRS and exact queries

[`with_space`][gometry.Geometry.with_space] reinterprets coordinates in a
complete CRS, curve model and epoch;
[`to_space`][gometry.Geometry.to_space] transforms the represented shape into
another complete Space.
[Index candidates](guide/indexing.md#candidates-vs-query) and grid cells narrow
a search; exact predicates on the source geometry decide membership.

### Predictable, Pythonic API

Properties read geometry facts, methods run unary transforms, and free functions
evaluate binary relations across scalars and arrays alike. Find familiar
operations in the [migration cheatsheet](migrating/cheatsheet.md).

</div>

## Start with what you need

<nav class="docs-map" aria-label="Documentation starting points">
  <a href="quickstart/">
    <strong>Quickstart</strong>
    <span>Build your first spatial query.</span>
    <small>Geometry, buffers, indexing, and H3 grid covers</small>
  </a>
  <a href="migrating/">
    <strong>Migrating</strong>
    <span>Coming from Shapely or pyproj?</span>
    <small>Equivalent calls for Shapely, pyproj, h3-py, s2sphere, and rtree</small>
  </a>
  <a href="ecosystem/">
    <strong>Ecosystem</strong>
    <span>Move data in and out.</span>
    <small>NumPy, GeoArrow, DataFrames, PostGIS, and vector tiles</small>
  </a>
  <a href="api/">
    <strong>API reference</strong>
    <span>Look up a class or function.</span>
    <small>Signatures and behavior grouped by concept</small>
  </a>
</nav>

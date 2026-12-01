---
description: Native architecture, bundled PROJ, geographic numerical tolerances, and concurrency in gometry.
---

# Engine and concurrency

gometry runs geometry operations in Rust and uses Python for ecosystem
integration, keeping array work out of Python loops and bundling its geometry
and CRS engines in one wheel.

## Native and Python responsibilities

| Layer | Responsibility |
| --- | --- |
| Native geometry core | Construction, predicates, overlay, measurement, CRS handling, geodesy, grids, indexing, validation, repair, and geometry I/O. |
| Python interface | Python protocols, type annotations, and optional adapters. |
| CRS authority | Bundled [PROJ](https://proj.org/) supplies CRS definitions, datum pipelines, grid-aware transforms, and standards parsing. gometry owns frame checks, X/Y ordering, Z/M policy, and Python errors around that boundary. |
| Interchange adapters | Arrow/[GeoArrow](https://geoarrow.org/), WKB, dataframe, [GeoParquet](https://geoparquet.org/), and map adapters translate at explicit boundaries and state when they copy or lose metadata. |

## Bundled CRS transformations

gometry bundles PROJ and its CRS database; no system installation is required.
The Python API uses X/Y even when an authority definition declares a different
native axis order. See [CRS, units & measurement](../guide/crs.md) for frame
matching, units, and transformation resources.

## Geographic topology and numerical precision

Geographic topology treats seam-equivalent longitudes and longitude aliases at
the poles as the same locations while keeping edges straight in the source
coordinate chart. Overlay and constructive outputs use binary64 coordinates and
raise [`RepresentabilityError`][gometry.RepresentabilityError] rather than
silently changing topology when rounded coordinates cannot preserve exact
incidences. See [Geographic topology & antimeridian](../guide/geographic.md).

### Ellipsoidal geodesic domain and search tolerances

- **Ellipsoid domain** — GeographicLib's binary64 geodesic series requires
  positive finite semi-axes `a` and `b = a (1 - f)` with flattening
  `|f| <= 0.02`, and finite normal binary64 values for squared axes, authalic
  radius squared, and full ellipsoid area. Unsupported ellipsoids raise
  [`CRSError`][gometry.CRSError]. Within `|f| <= 0.02`, GeographicLib reports an
  approximate maximum point-to-point distance error of `30 nm`.
- **Point-to-segment search** — geographic linework `distance`, `nearest_points`,
  `shortest_line`, and `line_locate` search each straight longitude/latitude edge
  with a radius-scaled convergence gap of `4e-11 × a` and a cap of `128`
  evaluations per point-edge query. If the cap is reached, those operations
  return their best attained witness; `dwithin` instead raises `CRSError` if it
  cannot certify whether the pair is within or outside the threshold. These are
  numerical quality budgets, not universal real-arithmetic certificates; exact
  chart topology establishes contact.
- **Geographic Hausdorff** — continuous geographic `hausdorff_distance` (points
  and linework only) targets an algorithmic gap of `a × (0.01 / 6_378_137)`
  (~1 cm on WGS 84) and raises `CRSError` if coordinate precision prevents
  closing that gap. Planar Hausdorff defaults to a certified `1e-9` relative
  bound (or a caller-supplied absolute `max_error`).

## Data interchange

Exchange geometry with dataframes and databases through Arrow, GeoArrow, or
WKB. gometry does not provide a storage or SQL engine. The Arrow C Data
Interface is an ABI boundary: providers must conform to the interface, and
gometry copies and validates their buffers before decoding. See
[Arrow & storage](../ecosystem/arrow.md) and
[Security & untrusted input](security.md).

## Runtime concurrency

On standard CPython, native work can release the GIL after Python inputs are
captured, including bulk array work and scalar predicate and nearest-point
evaluation (an implementation detail, not a per-API parallelism guarantee). On
[free-threaded builds](compatibility.md#runtime-and-platform-matrix), the same
API works without separate thread-specific entry points.

Immutable geometries, arrays, cells, CRS values, and grouped containers can be
shared across threads after construction, including the internal indexes a
geometry builds when probed repeatedly. [`SpatialIndex`][gometry.SpatialIndex]
supports concurrent read-only queries; callers must serialize writes and
queries that need to observe a specific write boundary.

Use processes when hard isolation, independent resource budgets, or standard
CPython process-level parallelism is required.
[`pickle`](https://docs.python.org/3/library/pickle.html) carries durable values
and containers while reconstructing derived index or prepared state on load.

---
description: "How gometry's Space separates curve model (Planar, Chart, Spherical), measurement metric, and spatial candidates — plus declare, transform, and refine."
---

# The mental model

Every geometry carries a complete [`Space`][gometry.Space]: its coordinate
reference system, optional coordinate epoch, and curve model (`planar`, `chart`,
or `spherical`). The curve model defines the path between stored vertices; the
measurement metric decides how that path is measured. Changing the metric never
changes the curve.

## Declare, transform, refine

Three rules govern every pipeline:

1. **Declare** with [`with_space`][gometry.Geometry.with_space] — attaches or
   replaces the complete `Space` without moving numeric coordinates.
2. **Transform** with [`to_space`][gometry.Geometry.to_space] — converts the
   represented shape into another target `Space` (reprojecting through PROJ
   and/or converting curve models).
3. **Refine** spatial candidates — a [`SpatialIndex.candidates`][gometry.SpatialIndex.candidates]
   bbox lookup or a grid cover narrows the search; it is not an exact geometry
   answer. Keep the source geometry and refine candidates with an exact
   predicate ([`SpatialIndex.query`][gometry.SpatialIndex.query],
   [`gm.covers`][gometry.covers], [`gm.intersects`][gometry.intersects]).

See [CRS, units & measurement](guide/crs.md),
[Candidates vs query](guide/indexing.md#candidates-vs-query), and
[Exact membership with the source geometry](guide/grids.md#exact-membership-with-the-source-geometry).

## Curve models, metrics, and candidates

gometry separates curve interpretation, measurement, and discrete grid keys
instead of conflating them:

- **Curve model (`Space.model`)** — chooses what each edge represents:
  - `'planar'` — straight segments (and ISO SQL/MM [curves & surfaces](guide/curves.md)) in literal X/Y coordinates; matches PostGIS `geometry`.
  - `'chart'` — straight longitude/latitude segments in a geographic CRS with periodic longitude, antimeridian seam, and polar-ring handling. See [Geographic topology & antimeridian](guide/geographic.md).
  - `'spherical'` — minor great-circle arcs evaluated on the sphere without a longitude seam (backed by S2); matches PostGIS `geography`.
- **Measurement metric** — on a geographic CRS, the default measuring surface is
  the CRS ellipsoid: length and distance are in meters, area in square meters.
  An explicit [`Sphere`][gometry.Sphere] selects a sphere instead.
  Projected CRSs use native linear units (with optional `unit='meters'`), unreferenced geometries use raw coordinate units,
  and `metric='cartesian'` measures planar coordinates directly. See
  [CRS, units & measurement](guide/crs.md).
- **Discrete grid keys** — [H3](https://h3geo.org/),
  [S2](https://s2geometry.io/), geohash, and XYZ tiles assign typed
  [`CellArray`][gometry.CellArray] keys for grouping, joins, and prefiltering.
  Cell covers return candidates that should be refined with exact predicates
  against the source geometry. See [Grids & geocodes](guide/grids.md).

```python exec="on" html="true"
from _figures import panels
import gometry as gm

chart = gm.Space(crs=4326, model="chart")
region = gm.box(2.20, 48.80, 2.45, 48.92, space=chart)
start = gm.Point(2.22, 48.82, space=chart)
end = gm.Point(2.43, 48.90, space=chart)
geodesic_route = gm.LineString([(start.x, start.y), (end.x, end.y)], space=chart).segmentize(
    2_000, path='geodesic'
)
window = gm.box(2.30, 48.84, 2.52, 48.96, space=chart)
overlap = gm.intersection(region, window)
cells = gm.h3_cover(region, resolution=8)

print(panels(
    [
        (
            f'1. Ellipsoidal measurement ({round(region.area / 1e6)} km², {gm.distance(start, end) / 1000:.1f} km)',
            {'source': region, 'result': geodesic_route, 'anchor': [start, end]},
            'Ellipsoidal measurement evaluates area on the source chart region and geodesic distance between two anchor points.',
        ),
        (
            '2. Chart topology (intersection)',
            {'source': region, 'query': window, 'result': overlap},
            'Chart topology intersects the source region and query window to produce the overlapping polygon.',
        ),
        (
            f'3. Discrete grid keys ({len(cells)} H3 cells)',
            {'candidate': cells.polygon, 'source': region},
            'Discrete grid keys cover the source region with candidate H3 cells that extend past its edges and require predicate refinement.',
        ),
    ],
    caption='One geographic region viewed through gometry’s spatial layers: ellipsoidal measurement, topology, and discrete grid keys.',
    alt='Three side-by-side panels compare ellipsoidal measurement of area and geodesic distance, chart polygon intersection, and candidate H3 grid cells covering the same geographic region.',
    labels={
        'source': 'source region',
        'query': 'query window',
        'candidate': 'grid candidates',
        'result': 'measured / exact result',
        'anchor': 'geodesic endpoints',
    },
))
```

For naming rules, Python protocols, equality, and error types, see
[API conventions](api/conventions.md).

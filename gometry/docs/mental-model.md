---
description: "gometry's three spatial models — CRS-driven measurement, coordinate-plane topology, and discrete grid keys — plus declare, transform, and refine."
---

# The mental model

A geometry carries its coordinate frame (CRS + optional coordinate epoch), so
measurement units follow from the data rather than from separate function names.

## Declare, transform, refine

Three rules govern every pipeline:

1. **Declare** with [`with_crs`][gometry.Geometry.with_crs] — attaches or
   relabels CRS metadata without moving numeric coordinates.
2. **Transform** with [`to_crs`][gometry.Geometry.to_crs] — reprojects
   coordinates into another CRS through PROJ.
3. **Refine** spatial candidates — a [`SpatialIndex.candidates`][gometry.SpatialIndex.candidates]
   bbox lookup or a grid cover narrows the search; it is not an exact geometry
   answer. Keep the source geometry and refine candidates with an exact
   predicate ([`SpatialIndex.query`][gometry.SpatialIndex.query],
   [`gm.covers`][gometry.covers], [`gm.intersects`][gometry.intersects]).

See [`with_crs` vs `to_crs`](guide/crs.md#with_crs-vs-to_crs),
[Candidates vs query](guide/indexing.md#candidates-vs-query), and
[Exact membership with the source geometry](guide/grids.md#exact-membership-with-the-source-geometry).

## Three spatial models

gometry separates measurement, topology, and spatial partitioning instead of
forcing one Earth model onto every operation:

- **CRS-driven measurement** — on a geographic CRS, shape area, length, and
  linear referencing integrate along straight longitude/latitude chart edges on
  the CRS ellipsoid, while point-to-point distance follows ellipsoidal
  geodesics. Projected CRSs use native linear units, CRS-free geometries use raw
  coordinate units, and `unit='planar'` forces Cartesian coordinate math. See
  [CRS, units & measurement](guide/crs.md).
- **Coordinate-plane X/Y topology** — predicates, overlays, validation, and
  constructive topology operate on X/Y coordinates. In a geographic CRS,
  topology first resolves CRS-native longitude periods, seams, and poles
  (splitting seam-crossing inputs into straight chart pieces rather than
  geodesic arcs). See [Geographic topology & antimeridian](guide/geographic.md).
- **Discrete grid keys** — [H3](https://h3geo.org/),
  [S2](https://s2geometry.io/), geohash, and XYZ tiles assign typed
  [`CellArray`][gometry.CellArray] keys for grouping, joins, and prefiltering.
  S2 cell selection and hierarchy are spherical and seam-free, while boolean
  predicates and overlays stay in gometry's planar-chart model rather than
  spherical great-circle topology (as in
  [Spherely](https://spherely.readthedocs.io/)). See
  [Grids & geocodes](guide/grids.md).

```python exec="on" html="true"
from _figures import panels
import gometry as gm

region = gm.box(2.20, 48.80, 2.45, 48.92, crs=4326)
start = gm.Point(2.22, 48.82, crs=4326)
end = gm.Point(2.43, 48.90, crs=4326)
geodesic_route = gm.LineString([(start.x, start.y), (end.x, end.y)], crs=4326).segmentize(
    2_000, path='geodesic'
)
window = gm.box(2.30, 48.84, 2.52, 48.96, crs=4326)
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
            '2. Planar chart topology (intersection)',
            {'source': region, 'query': window, 'result': overlap},
            'Planar chart topology intersects the source region and query window in coordinate space to produce the overlapping polygon.',
        ),
        (
            f'3. Discrete grid keys ({len(cells)} H3 cells)',
            {'candidate': cells.polygon, 'source': region},
            'Discrete grid keys cover the source region with candidate H3 cells that extend past its edges and require predicate refinement.',
        ),
    ],
    caption='One geographic region viewed through gometry’s three spatial models: ellipsoidal measurement, planar chart topology, and discrete grid keys.',
    alt='Three side-by-side panels compare ellipsoidal measurement of area and geodesic distance, planar chart polygon intersection, and candidate H3 grid cells covering the same geographic region.',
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

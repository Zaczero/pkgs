---
description: Geographic topology in gometry — native angular units, periodic longitude aliases, polar rings, antimeridian splitting, geographic boxes, and polygon boundaries.
---

# Geographic topology & antimeridian

On a geographic CRS, gometry's topology operations — predicates,
[`relate`][gometry.relate], overlays, [`centroid`][gometry.Geometry.centroid],
[`point_on_surface`][gometry.Geometry.point_on_surface],
[`bounds`][gometry.Geometry.bounds], shape distance/[`dwithin`][gometry.dwithin],
[`SpatialIndex`][gometry.SpatialIndex], and validation/repair — resolve
coordinates in the CRS-native periodic longitude and pole frame while keeping
edges straight in the longitude/latitude chart.

## Native angular units and periodic aliases

Geographic frames are read from the CRS rather than assuming WGS 84 degrees:
`EPSG:4326` uses degrees (seam at ±180°, poles at ±90°), `EPSG:4807` uses grads
(seam at ±200, poles at ±100, Paris prime meridian), and radian CRSs use ±π /
±π/2. Periodic longitude aliases denote the same physical location across
topology, metrics, indexes, and transforms:

```python exec="on" source="block" result="text"
import math
import gometry as gm

radian_crs = (
    'GEOGCS["WGS 84 radians",DATUM["WGS_1984",'
    'SPHEROID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0],UNIT["radian",1],'
    'AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
)
for name, crs, period in (("degree", 4326, 360.0), ("grad", 4807, 400.0), ("radian", radian_crs, math.tau)):
    origin = gm.Point(0.0, 0.0, space=gm.Space(crs=crs, model="chart"))
    alias = gm.Point(period, 0.0, space=gm.Space(crs=crs, model="chart"))
    print(f"{name}: one-turn distance = {gm.distance(origin, alias)} m")
```

Always supply coordinates in the CRS's native angular units; gometry handles
unit and prime-meridian conversion automatically.

## Polar rings and full-turn edges

Geographic topology distinguishes a full-period edge between ordinary longitudes
(`0 → 360` degrees is a full circle) from the two spellings of the seam
(`-180 → 180` is the same seam point).

An unmarked ring whose signed longitude turn winds once around a pole is
admissible only when its latitude span stays in one closed hemisphere and
extends beyond the equator (touching the equator is allowed). A once-winding
ring that crosses the equator or lies entirely on it does not identify a unique
pole and fails admission with `ambiguous_full_turn_ring`. Close the boundary
explicitly through a pole or split it into unambiguous rings:

```python exec="on" source="block" result="text"
import gometry as gm

chart = gm.Space(crs=4326, model="chart")
ambiguous = gm.Polygon([(0, -10), (120, -10), (240, -10), (360, -10), (300, 10), (0, -10)], space=chart)
explicit = gm.Polygon([(0, 60), (120, 60), (240, 60), (360, 60), (360, 90), (0, 90), (0, 60)], space=chart)

print("ambiguous ring:", ambiguous.validate().code)
print("explicit pole closure:", explicit.validate().is_valid)
```

A closing full-period edge can cancel an earlier traversal, so a full-period
edge alone does not declare pole enclosure.

## Crossing the antimeridian

Topology, indexing, validation, and overlays handle antimeridian crossings
directly. A crossing geometry's [`bounds`][gometry.Geometry.bounds] reports
`west > east` (`minx > maxx`). Passing `west > east` back to
[`gm.box`][gometry.box] or [`gm.boxes`][gometry.boxes] in the same geographic
CRS automatically splits the rectangle into valid seam pieces along parallels
and meridians (keeping each longitude step below half a period).

Stay-planar constructive operations — [`buffer`][gometry.Geometry.buffer],
[`offset_curve`][gometry.Geometry.offset_curve],
[`convex_hull`][gometry.Geometry.convex_hull],
[`concave_hull`][gometry.Geometry.concave_hull],
[`simplify`][gometry.Geometry.simplify], and `triangulate(method='earcut')` — do
**not** auto-split crossing input. Convert crossing geometries into a planar
cut first with [`to_space(gm.Space(crs=4326, model="planar"))`][gometry.Geometry.to_space]:

```python exec="on" html="true"
from _figures import antimeridian_before_after
import gometry as gm

line = gm.LineString([(170, -10), (-170, 10)], space=gm.Space(crs=4326, model="chart"))
print(antimeridian_before_after(line, line.to_space(gm.Space(crs=4326, model="planar"))))
```

```python exec="on" source="block" result="text"
import gometry as gm

chart = gm.Space(crs=4326, model="chart")
planar = gm.Space(crs=4326, model="planar")
region = gm.box(170, -10, -170, 10, space=chart)
track = gm.LineString([(179, 10), (-179, 10)], space=chart)
probes = gm.points([179.5, -179.5, 0.0], [0.0, 0.0, 0.0], space=chart)

matches = gm.SpatialIndex(gm.GeometryArray([region])).query(probes, predicate="within")
print("region:", region.geometry_type, region.bounds)
print("track crosses:", track.crosses_antimeridian, "→", track.to_space(planar).geometry_type)
print("point matches:", matches.values.tolist())
```

[`SpatialIndex`][gometry.SpatialIndex] widens periodic crossing envelopes during
candidate search and removes middle-of-map false positives during exact
predicate refinement. Geographic `simplify` rejects any vertex removal that
would turn a non-crossing edge into a seam-crossing edge. Geographic
[`triangulate`][gometry.Geometry.triangulate] (`delaunay`, `constrained`) and
[`voronoi`][gometry.Geometry.voronoi] handle seam crossings directly; see
[Tessellation](constructive.md#tessellation-triangulate-voronoi-polygonize).

## Seam cuts, overlays, and polygon boundaries

At the seam meridian, shared spans with polygon interiors on opposite sides are
treated as chart cuts regardless of whether rings spell them on the east or west
side — they do not count as self-intersections or boundary edges, and they
cancel out of geographic polygon perimeter. Same-side overlaps remain invalid.

[`Polygon.boundary`][gometry.Geometry.boundary] and
[`MultiPolygon.boundary`][gometry.Geometry.boundary] return the topological
boundary of the occupied region: internal shared edges, antimeridian chart cuts,
and polar-cap closure edges are omitted, while genuine one-sided edges on the
seam remain:

```python exec="on" source="block" result="text"
import gometry as gm

crossing = gm.Polygon([(170, 40), (190, 40), (190, 50), (170, 50)], space=gm.Space(crs=4326, model="chart"))
print(crossing.boundary().to_wkt())
```

Geographic overlays insert seam splits along straight edges in the unwrapped
chart (interpolating eligible Z/M by ellipsoidal arclength along the original
source edge), preserve polar closures only over the pole selected by the region,
and verify binary64 coordinate rounding for constructed nodes without moving
stored input vertices or placing nodes onto a seam or pole. If no
topology-preserving binary64 assignment fits (or the bounded work budget is
exhausted), the overlay raises
[`RepresentabilityError`][gometry.RepresentabilityError] or
[`ResourceLimitError`][gometry.ResourceLimitError] rather than returning altered
topology.

## Numerical domain summary

Geographic geodesic and linework-search metrics validate the ellipsoid domain
(flattening `|f| <= 0.02`) and use bounded convergence targets in binary64.
Operations raise [`CRSError`][gometry.CRSError] if an ellipsoid is unsupported
or if a threshold test (`dwithin`, geographic `hausdorff_distance`) cannot
certify its answer within precision limits. For exact tolerances and evaluation
caps, see
[Engine and concurrency](../about/internals.md#ellipsoidal-geodesic-domain-and-search-tolerances).

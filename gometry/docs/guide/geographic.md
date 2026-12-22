---
description: Geographic topology in gometry — native angular units, periodic longitude aliases, polar rings, antimeridian splitting, geographic boxes, and polygon boundaries.
---

# Geographic topology & antimeridian

Choose Chart [`Space`][gometry.Space] for straight longitude/latitude edges that
cross the antimeridian on a continuous longitude branch. A geographic CRS
alone does not select Chart: `gm.Space(crs=4326)` is Planar and keeps the
literal X/Y path. Spherical edges follow minor great-circle arcs and do not
have a longitude seam.
The examples below use Chart unless stated otherwise.

## Native angular units and periodic aliases

Geographic frames are read from the CRS rather than assuming WGS 84 degrees:
`EPSG:4326` uses degrees (seam at ±180°, poles at ±90°), `EPSG:4807` uses grads
(seam at ±200, poles at ±100, Paris prime meridian), and radian CRSs use ±π /
±π/2. In Chart Space, adding a period to a longitude gives the same location.
At a given pole, all longitudes name the same point:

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

Supply coordinates in the CRS's native angular units. Physical measurement and
Chart or Spherical topology account for longitude periods and the prime meridian;
Planar topology uses literal coordinates. This rule does not change the explicit
angle-unit switch on raw-coordinate [`CRS.factors`][gometry.CRS.factors].

For example, `to_space` draws a Chart or Spherical point at 181° on the
same side of a Web Mercator map as −179°, even with `force_over=True`.
That flag controls the coordinate operation, not the source geometry.
At the seam, an isolated point keeps its signed bank (+180° or −180°),
while a path approaching the seam uses the bank it approaches. To project
the number 181° literally, use `crs_transform` or `to_space_vertices` with
`force_over=True`. A Planar source already treats 181° as distinct from −179°.

The map edge depends on the projection. On a Mercator map centered at 180°,
the short route from 179° to −179° crosses the middle of the map. A route
from −1° to 1° crosses the map edge at Greenwich instead. `to_space` draws
two pieces there unless `force_over=True` disables that projection wrap.
In a collection, an explicit point on the edge keeps the same position it
would have on its own, even if a line approaches it from the other side.

## Polar rings and full-turn edges

In Chart Space, `(0, 20)` and `(360, 20)` in EPSG:4326 denote the same
point, just as `(-180, 20)` and `(180, 20)` do. An edge between either
pair has zero length. To draw a full parallel, supply intermediate vertices
that trace the intended route.

A Chart ring can cross the equator and still enclose a pole. Its traversal
selects the interior; neither the latitude range nor a closing longitude
spelling selects it. Reversing the input coordinates when constructing a
polygon selects the other side. Calling `polygon.reverse()` instead retains
the represented region.

```python exec="on" source="block" result="text"
import gometry as gm

chart = gm.Space(crs=4326, model="chart")
ring = [(0, -10), (120, 0), (240, 10)]
north = gm.Point(0, 89, space=chart)
south = gm.Point(0, -89, space=chart)
for boundary in (ring, ring[::-1]):
    region = gm.Polygon(boundary, space=chart)
    print("north, south:", gm.contains(region, north), gm.contains(region, south))
```

### Unoriented polygon input

If the producer guarantees a **smaller-than-hemisphere** footprint but not a
ring direction, use `interior="smaller"` when assigning geographic meaning to
Planar coordinates. This works on both geometries and arrays. It selects the
smaller shell and excludes the smaller side of each hole. No WKT round trip or
manual winding test is needed.

```python exec="on" source="block" result="text"
import gometry as gm

raw = gm.Polygon([(179, 30), (179, 50), (-179, 50), (-179, 30)])
strip = raw.with_space(gm.Space(crs=4326, model="chart"), interior="smaller")
print(strip.to_space(gm.Space(crs=4326)).geometry_type)
```

Use this choice only on **uncut** coordinates. A literal world extent, an
already cut polar footprint, or a polygon covering most of Earth can have a
perfectly intentional larger interior. Keep the Planar drawing for literal
segments. A geographic value already has selected sides: later `with_space`
calls preserve them and reject another `interior` choice. The default on
first interpretation is `"left"`, not `"smaller"`.

## Crossing the antimeridian

When a Chart geometry's longitude interval crosses the seam, its
[`bounds`][gometry.Geometry.bounds] report `west > east`. Pass those bounds
and the same Space to [`gm.box`][gometry.box] or [`gm.boxes`][gometry.boxes] to
build a seam-crossing Chart rectangle. A Planar box with that ordering is
invalid even in EPSG:4326.

Chart bounds enclose the selected region, not just its vertices. For example,
an eastward parallel at 9° south with the interior on its left extends to the
North Pole. If a hole removes the cap north of 9° north, the remaining band
has bounds `(-180, -9, 180, 9)` in EPSG:4326.

For an operation that needs coordinate-plane input, convert the represented
line to Planar Space with [`to_space`][gometry.Geometry.to_space]. Declaring
a new Space with `with_space` would keep the raw coordinates and change the
path instead. [Geographic buffers and offsets](constructive.md#geographic-buffers-and-offsets)
can operate directly in the source Space.

For Chart paths, a seam cut inserts a crossing on the straight edge in the unwrapped chart.
See [Z/M under operations](geometry.md#zm-under-operations) for how the crossing
inherits ordinates from its source edge.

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
predicate refinement. Chart `simplify` rejects any vertex removal that
would turn a non-crossing edge into a seam-crossing edge. Geographic
[`triangulate`][gometry.Geometry.triangulate] (`delaunay`, `constrained`) and
[`voronoi`][gometry.Geometry.voronoi] handle seam crossings directly; see
[Tessellation](constructive.md#tessellation-triangulate-voronoi-polygonize).

When converting a geographic model to a Planar drawing in the same CRS,
`to_space` puts isolated points on the same map as the region. For example,
a longitude of 535° lands at 175°, inside the eastern half of the box above.
`to_space_vertices` keeps 535°: it transforms the stored coordinates, not
the represented point set.

### Cutting projected edges at the date line

For a projected source, convert **directly** to the Space you need. A straight
UTM edge can cross the date line twice even when both endpoints are on the
same side. `to_space` locates those crossings on the original edge before
approximating the curves. The two copies of a crossing have the same latitude,
Z and M. Converting to Chart first and then cutting that drawing would instead
interpolate along the intermediate drawing.

```python exec="on" source="block" result="text"
import gometry as gm

diagonal = gm.LineString(
    [(699960, 5690200, 0, 0), (809760, 5800000, 20, 100)],
    space=gm.Space(crs=32760),
)
drawing = diagonal.to_space(gm.Space(crs=4326), tolerance=100)
east, west = drawing.parts
for point in (east.coords[-1], west.coords[0]):
    print(tuple(round(value, 6) for value in point))
```

`force_over=True` can keep UTM or Mercator output longitudes beyond ±180°
in a Planar target. It does not remove a polar projection's own cut: for
example, EPSG:3413 opens around −45°, so the two map edges in WGS 84 are
−225° and 135° instead of −180° and 180°.

### Standard spherical chart cuts

To draw a Spherical polygon on a longitude–latitude map, use `to_space`
with the same CRS and the Planar model. Gometry cuts the great-circle arcs
at the antimeridian and closes the selected area on each side. In EPSG:4326,
the two sides are at −180° and +180°. A hole crossing the cut leaves a notch
on each side. A region containing a pole extends to the corresponding edge
of the map.

```python exec="on" source="block" result="text"
import gometry as gm

region = gm.Polygon(
    [(170, 10), (-170, 10), (-170, 20), (170, 20)],
    space=gm.Space(crs=4326, model="spherical"),
)
drawing = region.to_space(gm.Space(crs=4326), tolerance=1000)
print(drawing.geometry_type)
```

The result is a `MultiPolygon`. Its straight segments approximate the arcs;
`tolerance=1000` requests a 1 km error target, not a guaranteed maximum.
Measure the original polygon if you need its perimeter: the planar drawing
includes the extra edges that close the cut.

In a radian CRS, `math.pi` is slightly less than a physical half turn.
Spherical input at `math.pi` and `-math.pi` therefore names two distinct
longitudes. A polygon ending just inside the cut keeps its own side of
the map. A crossing generates both planar edges at the representable limits.

## Seam cuts, overlays, and polygon boundaries

At the seam meridian, shared spans with polygon interiors on opposite sides are
treated as chart cuts regardless of whether rings spell them on the east or west
side — they do not count as self-intersections or boundary edges, and they
cancel out of geographic polygon perimeter. Same-side overlaps remain invalid.

[`Polygon.boundary`][gometry.Geometry.boundary] and
[`MultiPolygon.boundary`][gometry.Geometry.boundary] return the topological
boundary of the occupied region: internal shared edges, antimeridian chart cuts,
and polar-cap closure edges are omitted, while genuine one-sided edges on the
seam remain. The output retains CRS and coordinate epoch; it can include a
seam vertex without adding an edge along the seam:

```python exec="on" source="block" result="text"
import gometry as gm

crossing = gm.Polygon([(170, 40), (190, 40), (190, 50), (170, 50)], space=gm.Space(crs=4326, model="chart"))
print(crossing.boundary().to_wkt())
```

Chart overlays insert seam splits along straight edges in the unwrapped
chart (interpolating eligible Z/M by ellipsoidal arclength along the original
source edge), preserve polar closures only over the pole selected by the region,
and verify binary64 coordinate rounding for constructed nodes without moving
stored input vertices or placing nodes onto a seam or pole. If no
topology-preserving binary64 assignment fits (or the bounded work budget is
exhausted), the overlay raises
[`RepresentabilityError`][gometry.RepresentabilityError] or
[`ResourceLimitError`][gometry.ResourceLimitError] rather than returning altered
topology.

A constructed run along a meridian keeps the longitude spelling of any stored
vertex on that run. If stored vertices on the run disagree on that spelling,
the operation raises [`GeometryError`][gometry.GeometryError].

## Numerical domain summary

Geodesic measurements require a supported ellipsoid (`|f| <= 0.02`).
Geographic `dwithin` raises [`CRSError`][gometry.CRSError] if its search cannot
resolve the requested radius; it does not widen the radius to break a tie.
See [geographic numerical accuracy](crs.md#geographic-numerical-accuracy) for
the ellipsoid limits, point-to-edge search budget, and Hausdorff error target.

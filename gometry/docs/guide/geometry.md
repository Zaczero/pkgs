---
description: Constructing, inspecting, and comparing gometry's seven geometry types, linear referencing, coordinate transforms, and XY/XYZ/XYM/XYZM layouts.
---

# Geometry & dimensions

Every geometry is an immutable, hashable instance of one of seven concrete
[`Geometry`][gometry.Geometry] subclasses, optionally carrying a CRS, a
coordinate epoch, and per-vertex Z (elevation) and M (measure) ordinates.

## Constructing geometries

All constructors accept coordinates in **(x, y)** order: `(longitude, latitude)`
in native angular units under a geographic CRS, linear axes under a projected
CRS, and raw coordinates when CRS-free. Unclosed polygon rings close
automatically, and NumPy `(N, 2)` arrays copy once into native storage.

| Type | Constructor | Key behavior |
| --- | --- | --- |
| [`Point`][gometry.Point] | `gm.Point(x, y, z=..., m=..., crs=...)` | Exposes scalar `.x`, `.y`, `.z`, `.m`. |
| [`LineString`][gometry.LineString] | `gm.LineString(coords, z=..., m=..., crs=...)` | Sequence of coordinates or `(N, 2)` NumPy array. |
| [`Polygon`][gometry.Polygon] | `gm.Polygon(shell, holes=..., crs=...)` / [`gm.box`][gometry.box] | Unclosed rings auto-close; `box(minx, miny, maxx, maxy)` builds rectangles (and splits geographic `west > east` boxes at the seam). |
| [`MultiPoint`][gometry.MultiPoint] | `gm.MultiPoint(points, crs=...)` | Homogeneous point sequence; retains explicit empty members in order. |
| [`MultiLineString`][gometry.MultiLineString] | `gm.MultiLineString(lines, crs=...)` | Homogeneous line sequence; all members share one axis layout. |
| [`MultiPolygon`][gometry.MultiPolygon] | `gm.MultiPolygon(polygons, crs=...)` | Homogeneous polygon sequence; all members share one axis layout. |
| [`GeometryCollection`][gometry.GeometryCollection] | `gm.GeometryCollection(geoms, crs=...)` | Mixed types and mixed axis layouts. `.area` counts overlapping areal members once (their union); `.length` sums every member. |

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm

paris = gm.Point(2.3522, 48.8566, crs=4326)
line = gm.LineString(np.array([(0.0, 0.0), (1.0, 2.0), (3.0, 1.0)]))
poly = gm.Polygon([(0, 0), (4, 0), (4, 4), (0, 4)], holes=[[(1, 1), (2, 1), (2, 2), (1, 2)]])
multi = gm.MultiPolygon([gm.box(0, 0, 1, 1), gm.box(2, 2, 3, 3)])
mixed = gm.GeometryCollection([gm.Point(0, 0), line, poly])

print("point:", paris.to_wkt(), "| crs:", paris.crs)
print("line length:", round(line.length, 3), "| poly area:", poly.area, "| holes:", len(poly.interiors))
print("multi parts:", len(multi), "| collection:", mixed.geometry_type)
```

Constructors enforce **structure**, not OGC topology: non-finite coordinates or
rings with fewer than three distinct corners raise
[`InvalidGeometryError`][gometry.InvalidGeometryError], while a self-crossing
polygon builds as an invalid geometry for [`validate()`][gometry.Geometry.validate]
/ [`make_valid()`][gometry.Geometry.make_valid] (see [Validation & repair](validation.md)).

## Inspecting geometries and coordinates

Every `Geometry` exposes [`geometry_type`][gometry.Geometry.geometry_type],
[`coordinate_axes`][gometry.Geometry.coordinate_axes],
[`is_empty`][gometry.Geometry.is_empty], [`bounds`][gometry.Geometry.bounds],
[`coords`][gometry.Geometry.coords], and [`parts`][gometry.Geometry.parts].
`Polygon` adds [`exterior`][gometry.Polygon.exterior] and
[`interiors`][gometry.Polygon.interiors]. Scalar `.x`/`.y` live only on `Point`;
accessing them on other types raises `AttributeError` — use `.coords.x` instead.

[`geom.coords`][gometry.Geometry.coords] returns an indexable
[`Coordinates`][gometry.Coordinates] view flattened depth-first across all rings
and parts. Per-axis columns (`.x`, `.y`, `.z`, `.m`) are read-only `float64`
NumPy arrays; [`to_dict()`][gometry.Coordinates.to_dict] returns column dicts
for pandas/Polars; `np.asarray(coords)` builds an `(N, D)` matrix; and
[`row_index`][gometry.Coordinates.row_index] maps vertices back to source rows
on a [`GeometryArray`](arrays.md). Use
[`coords.select('XY'|'XYZ'|'XYM'|'XYZM')`][gometry.Coordinates.select] to fix
the view layout without modifying the geometry.

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm

coords = gm.LineString([(0, 0), (1, 2), (3, 1)], z=[10.0, 20.0, 30.0]).coords
print("len:", len(coords), "| first:", coords[0], "| axes:", coords.coordinate_axes)
print("x column:", repr(np.asarray(coords.x)), "| keys:", list(coords.to_dict()))
```

Multipart classes (`MultiPoint`, `MultiLineString`, `MultiPolygon`,
`GeometryCollection`) register as `collections.abc.Sequence` for indexing,
iteration, and `isinstance`, while NumPy treats each multipart geometry as a
single 0-D object. Match them with class patterns (`case gm.MultiPoint(parts):`),
not anonymous sequence patterns.

### Equality and hashing

Geometries are value objects: `==` and `hash()` compare CRS, epoch, geometry
type, exact coordinates (including Z/M), and vertex order. For topological
point-set equality ignoring vertex order and Z/M, use [`gm.equals`][gometry.equals];
for tolerance-based sequence comparison, use
[`gm.equals_exact`][gometry.equals_exact] (optionally after
[`normalize()`][gometry.Geometry.normalize]).

```python exec="on" source="block" result="text"
import gometry as gm

a = gm.LineString([(0, 0), (1, 1)])
rev = gm.LineString([(1, 1), (0, 0)])
print("==:", a == rev, "| equals:", gm.equals(a, rev), "| set size:", len({a, rev}))
```

## Dimensions: XY, XYZ, XYM, XYZM

gometry separates the three meanings of "dimension":

| Concept | Property | Values |
| --- | --- | --- |
| **Topological dimension** | [`topological_dimension`][gometry.Geometry.topological_dimension] | `0` (Point), `1` (LineString), `2` (Polygon) |
| **Coordinate axes** | [`coordinate_axes`][gometry.Geometry.coordinate_axes] | `"XY"`, `"XYZ"`, `"XYM"`, `"XYZM"` |
| **Ordinate presence** | [`has_z`][gometry.Geometry.has_z], [`has_m`][gometry.Geometry.has_m] | `True` / `False` |

- **Z** is a spatial ordinate (elevation/height); gometry does not assume Z is
  meters unless a vertical CRS declares it.
- **M** is a non-spatial per-vertex measure (timestamps, route stations). It is
  never treated as Z and is distinct from [`geom.epoch`](crs.md#z-m-and-coordinate-epochs).

Because a bare 3-tuple `(x, y, v)` is ambiguous between XYZ and XYM, pass `z=`
and `m=` explicitly to constructors and bulk builders (`gm.points`,
`gm.LineString`). Every vertex within a non-collection geometry shares one axis
layout; WKT tags (`Z`, `M`, `ZM`) round-trip directly:

```python exec="on" source="block" result="text"
import gometry as gm

p_xyzm = gm.Point(21.0, 52.0, z=105.0, m=1_700_000_000.0, crs=4326)
pts_zm = gm.points([21.0, 21.1], [52.2, 52.3], z=[110.0, 115.0], m=[0.0, 60.0], crs=4326)
print(p_xyzm.to_wkt(), "| array:", pts_zm.coordinate_axes)
print("WKT parse:", gm.from_wkt("POINT M (1 2 7.5)").coordinate_axes)
```

## 3D measurement

[`length_3d`][gometry.Geometry.length_3d],
[`gm.distance_3d`][gometry.distance_3d], and [`min_z`][gometry.Geometry.min_z] /
[`max_z`][gometry.Geometry.max_z] operate on Z. Because 3D Euclidean length
requires one linear unit across X, Y, and Z, `length_3d` and `distance_3d`
require a projected CRS or CRS-free coordinates and reject geographic CRSs under
every `unit=`. Free functions [`gm.length_3d`][gometry.length_3d] and
`gm.distance_3d` accept `unit=`.

When Z is absent, `min_z`/`max_z` return `None` (scalar) or `nan` (array),
whereas `length_3d`/`distance_3d` raise on scalars and yield `nan` per row on
arrays:

```python exec="on" source="block" result="text"
import gometry as gm

climb = gm.LineString([(0.0, 0.0), (3.0, 4.0), (3.0, 4.0)], z=[0.0, 0.0, 10.0], crs=32634)
a = gm.Point(0.0, 0.0, z=0.0, crs=32634)
b = gm.Point(3.0, 4.0, z=12.0, crs=32634)
print("length_3d:", climb.length_3d, "| z:", (climb.min_z, climb.max_z), "| dist_3d:", gm.distance_3d(a, b))
```

## Linear referencing

Linear referencing measures along linework in CRS-natural units by default
(ellipsoidal arclength along straight chart edges on geographic CRSs; planar
units otherwise), or by monotonic non-decreasing M ordinates when `basis='m'`.

| Task | Distance basis (default) | M basis |
| --- | --- | --- |
| Point at a station | [`line_interpolate(at)`][gometry.Geometry.line_interpolate] | `line_interpolate(at, basis='m')` |
| Nearest station to a point | [`line_locate(point)`][gometry.Geometry.line_locate] | `line_locate(point, basis='m')` |
| Substring between stations | [`line_substring(start, end)`][gometry.Geometry.line_substring] | `line_substring(start, end, basis='m')` |
| Assign cumulative M along line | [`interpolate_m(start_m, end_m)`][gometry.Geometry.interpolate_m] | — |

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm

route = gm.LineString([(0.0, 0.0), (10.0, 0.0)], m=[0.0, 100.0], crs=32634)
print("distance mid:", route.line_interpolate(0.5, normalized=True).to_wkt())
print("3 samples:", [p.to_wkt() for p in route.line_interpolate(count=3)])
print("m=50:", route.line_interpolate(50.0, basis="m").to_wkt())
print("locate m:", route.line_locate(gm.Point(5.0, 0.0, crs=32634), basis="m"))
print("m 20..80:", route.line_substring(20.0, 80.0, basis="m").to_wkt())

routes = gm.GeometryArray([route, route])
stations = gm.ListArray(np.array([0.0, 1.0, 0.25, 0.75]), [0, 2, 4])
print("grouped sample counts:", routes.line_interpolate(stations, normalized=True).counts.tolist())
```

Key linear-referencing rules:

- `normalized=True` and `unit=` apply only to `basis='distance'`; `count=`
  selects evenly spaced fractional samples (rejecting `normalized=True`).
- On an array receiver, scalar/row-aligned stations return a
  `GeometryArray[Point]`; `count=` or a numeric [`ListArray`][gometry.ListArray]
  of per-row stations returns a `ListArray[GeometryArray[Point]]`.
- Within each edge, M and Z interpolate linearly by arclength fraction
  (ellipsoidal chart-edge arclength on geographic CRSs). [`min_m`][gometry.Geometry.min_m]
  / [`max_m`][gometry.Geometry.max_m] report measure bounds.
- Empty linework returns `nan` (`line_locate`), `POINT EMPTY` (`line_interpolate`),
  or `LINESTRING EMPTY` (`line_substring`). Missing or non-monotonic M under
  `basis='m'` raises [`InvalidGeometryError`][gometry.InvalidGeometryError] on
  both scalars and arrays (identifying the failing row).
- Zero-length X/Y segments add no distance, while stored vertices that differ in
  Z/M remain in `line_substring` output. On repeated or self-crossing routes,
  `line_locate` chooses interior projections over endpoints, then earliest route
  order.

## Working with coordinate sequences

- [`segments()`][gometry.Geometry.segments] yields each consecutive vertex pair
  as a `LineString` (visiting lines and rings independently without bridging
  parts or holes).
- [`line_merge(directed=True)`][gometry.Geometry.line_merge] joins connected
  lines without reversing direction, stopping at branching junctions (and
  joining geographic endpoints across seam/pole aliases).
- [`map_coordinates(fn)`][gometry.Geometry.map_coordinates] transforms one
  flattened `(N, D)` coordinate array with unchanged vertex count;
  [`map_coordinate_sequences(fn)`][gometry.Geometry.map_coordinate_sequences]
  visits each line/ring independently and allows changing vertex counts
  (enforcing constructor admission and ring closure without running topology
  repair).

```python exec="on" source="block" result="text"
import gometry as gm

line = gm.LineString([(0, 0), (2, 1), (4, 0)])
print("segments:", line.segments().to_wkt())
print("endpoints only:", line.map_coordinate_sequences(lambda c: c[[0, -1]]).to_wkt())
```

## Z/M under operations

Spatial predicates evaluate **XY topology** only; Z and M do not affect truth
values. Constructive and transform operations resolve Z and M independently and
drop only an axis that cannot be sourced:

| Rule | Operations | Behavior |
| --- | --- | --- |
| **Copied** | [`simplify`][gometry.Geometry.simplify], [`concave_hull`][gometry.Geometry.concave_hull], [`reverse`][gometry.Geometry.reverse], [`triangulate`][gometry.Geometry.triangulate], retained vertices of [`convex_hull`][gometry.Geometry.convex_hull] | Original vertices keep their exact Z/M bits (at duplicate XY positions, `convex_hull` copies the first vertex in storage order). |
| **Interpolated** | overlays, [`split`][gometry.split], [`snap`][gometry.snap], [`segmentize`][gometry.Geometry.segmentize], [`subdivide`][gometry.Geometry.subdivide], [`boundary`][gometry.Geometry.boundary], [`line_merge`][gometry.Geometry.line_merge], [`nearest_points`][gometry.nearest_points], [`shortest_line`][gometry.shortest_line], [`minimum_clearance_line`][gometry.Geometry.minimum_clearance_line], `coverage_union_all`/`coverage_simplify`, LRS | Inserted vertices on traceable source edges interpolate Z/M by edge arclength (ellipsoidal arclength along the original chart-straight source edge on geographic CRSs, including antimeridian cuts and recursive subdivisions). Unsourceable or conflicting axes are dropped independently; empty overlays keep operand-declared axes. |
| **Dropped (2D XY)** | [`buffer`][gometry.Geometry.buffer], [`offset_curve`][gometry.Geometry.offset_curve], [`centroid`][gometry.Geometry.centroid], [`point_on_surface`][gometry.Geometry.point_on_surface], [`envelope`][gometry.Geometry.envelope], [`voronoi`][gometry.Geometry.voronoi], [`polylabel`][gometry.Geometry.polylabel], non-degenerate [`minimum_rotated_rectangle`][gometry.Geometry.minimum_rotated_rectangle], computed [`Circle`][gometry.Circle] centers & polygons | Newly synthesized geometry returns XY without fabricating Z/M (a zero-radius `minimum_bounding_circle` at a single input site retains that source point's Z/M). |
| **Transformed / preserved** | [`to_crs`][gometry.Geometry.to_crs] | Transforms Z when the PROJ pipeline consumes it and carries Z unchanged through horizontal projections; M always passes through unchanged. |

Modify or drop axes explicitly with [`force_2d()`][gometry.Geometry.force_2d],
[`force_3d(z)`][gometry.Geometry.force_3d] (fills only vertices lacking Z), or
[`with_coordinates(x=..., y=..., z=..., m=...)`][gometry.Geometry.with_coordinates]
(`z=None` / `m=None` strips an axis):

```python exec="on" source="block" result="text"
import gometry as gm

track = gm.LineString([(0, 0), (1, 1), (2, 0)], z=[10, 20, 30], crs=4326)
flat = track.force_2d()
print("centroid:", track.centroid().coordinate_axes, "| force_2d:", flat.coordinate_axes)
print("force_3d:", flat.force_3d().coordinate_axes, "| with_coordinates:", flat.with_coordinates(z=10.0, m=0.0).coordinate_axes)
```

For format support (WKT/WKB/GeoArrow preserve Z and M; GeoJSON rejects M and
epochs) see [Text & binary formats](../ecosystem/text-formats.md). Enforce CRS
and axis contracts at ingest with [`gm.require(obj, crs=..., axes='XY')`][gometry.require]
(see [Validation & repair](validation.md#enforcing-contracts-at-the-boundary)).

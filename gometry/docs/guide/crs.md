---
description: CRS declaration and transformation in gometry — units for area, length, distance, and buffers, projected CRS choice, epochs, and antimeridian behavior.
---

# CRS, units & measurement

A coordinate reference system (CRS) says what your numbers
*mean*: whether `(21.0, 52.0)` is "21 degrees east, 52 degrees north on the
[WGS 84](https://epsg.org/crs_4326/WGS-84.html) ellipsoid" or "21 meters east of
some local origin."

The CRS describes coordinate axes and their reference frame. [`Space`][gometry.Space]
also records the curve model: Planar edges are straight in stored X/Y, Chart
edges follow continuous longitude branches, and Spherical edges follow minor
great-circle arcs. A geographic CRS alone does not choose the curve model.

Measurement is a separate choice. By default, geographic values use their
ellipsoid and ordinary projected or unreferenced Planar values use Cartesian
coordinates. `metric="cartesian"` explicitly selects coordinate-plane
measurement for Planar values; `metric=gm.Sphere()` with
[`Sphere`][gometry.Sphere] selects a spherical
measurement for geographic values. `gm.Sphere()` uses the CRS ellipsoid's
authalic radius; an explicit positive finite `radius` is in meters.
`unit="meters"` converts compatible linear units without changing the metric.
Geographic coordinates remain in the
CRS-native angular units, which may be degrees, radians, grads, or another
admitted angular unit.

Space reinterpretation and coordinate transformation have different effects:

- **[`with_space`][gometry.Geometry.with_space] reinterprets** existing
  coordinates under one complete CRS, model and epoch. It never moves a
  coordinate.
- **[`to_space`][gometry.Geometry.to_space] transforms** the represented shape
  into a complete target Space, including its CRS, curve model and epoch. Use
  [`to_space_vertices`][gometry.Geometry.to_space_vertices] only when converting
  stored vertices and reconnecting them under the target model is intended. See
  [Z and M](#z-and-m-under-transformation) for extra-ordinate behavior.

<a id="set-space-vs-to-space"></a><a id="set-crs-vs-to-crs"></a>

## `with_space` vs `to_space`

For a point supplied as longitude and latitude without metadata,
`with_space(gm.Space(crs=4326, model="planar"))` assigns its complete
interpretation without changing the numbers. `to_space(...)` then transforms
the represented shape into Web Mercator:

```python exec="on" source="block" result="text" session="declare-transform"
from math import isclose

import gometry as gm

raw = gm.Point(21.0, 52.0)
print('crs before:', raw.crs)

declared = raw.with_space(gm.Space(crs=4326, model="planar"))
print('crs after with_space:', declared.crs)
print('coords after with_space:', list(declared.coords))
assert declared.coords.to_nested() == raw.coords.to_nested() == [21.0, 52.0]

projected = declared.to_space(gm.Space(crs=3857, model="planar"))
print('space after to_space:', projected.space)
print('coords after to_space:', list(projected.coords))
assert isclose(projected.x, 2_337_709.307, rel_tol=0.0, abs_tol=0.001)
assert isclose(projected.y, 6_800_125.454, rel_tol=0.0, abs_tol=0.001)

```

Both geometries describe the same location. The first stores degrees; the
second stores meters. Assign a CRS only when it describes the coordinates
already present.

## Operation families

A geometry's *frame* is its CRS plus an optional coordinate epoch. Geographic
values default to their CRS ellipsoid, measured along the paths retained by
their Space: Planar coordinate segments, Chart longitude/latitude edges, or
Spherical great-circle arcs. Point-to-point distance uses the shortest geodesic
under that default metric.

Topology follows the Space's curve model. Planar topology uses literal stored
X/Y coordinates. Chart topology resolves longitude aliases, seam spellings, and
pole identity in the CRS-native frame, and seam splits use straight edges in an
unwrapped longitude/latitude chart. Spherical topology follows great-circle
edges and has no longitude seam.

Metric constructive operations measure with the selected surface and retain the
input Space in their result. Coordinate edits operate on stored coordinates;
coordinate-plane constructions require Planar Space unless their own operation
contract states otherwise.

| Family | Examples | Frame / unit / seam behavior |
|---|---|---|
| **Measurements** | [`area`][gometry.area], [`length`][gometry.length], [`distance`][gometry.distance], [`dwithin`][gometry.dwithin], [`centroid`][gometry.Geometry.centroid], [`hausdorff_distance`][gometry.hausdorff_distance], LRS | The default metric follows the CRS frame: ellipsoidal for geographic values and Cartesian for ordinary projected or unreferenced Planar values. `metric="cartesian"` selects coordinate-plane measurement for Planar values; `metric=gm.Sphere()` with [`Sphere`][gometry.Sphere] selects a sphere for geographic values. Metric selection does not change the represented curve. |
| **Metric constructive** | [`buffer`][gometry.Geometry.buffer], [`offset_curve`][gometry.Geometry.offset_curve] | Distance uses the selected metric; the result retains the input Space and constructs its boundary in that model. Geographic planar values retain their source longitude branch; Chart and Spherical values retain their respective curves. |
| **Topology** | predicates, overlay, [`relate`][gometry.relate] | Operations require a compatible complete Space. Planar values use literal X/Y; Chart values resolve periodic longitude and pole identity; Spherical values use great-circle arcs without a longitude seam. |
| **Coordinate refinement** | [`segmentize(max_length)`][gometry.Geometry.segmentize], [`line_interpolate`][gometry.Geometry.line_interpolate] | `segmentize` follows the stored curve model by default; `path=` can select geodesic or rhumb routing. Geographic linear referencing uses the selected curve model and the CRS ellipsoid. |
| **Coordinate edit** | [`quantize`][gometry.Geometry.quantize], [`snap_to_grid`][gometry.Geometry.snap_to_grid], affine | raw coordinate space; no metric conversion |
| **Simplification** | [`simplify`][gometry.Geometry.simplify] | `metric=` selects the distance measure and `unit=` converts compatible distances. Simplification retains original vertices and respects the stored curve model; geographic planar, Chart, and Spherical inputs do not share an ellipsoid-to-chart conversion. |
| **Sampling** | [`sample_points`][gometry.Geometry.sample_points] | Geographic defaults use ellipsoid area for regions and arclength along the retained paths: Planar coordinates, Chart edges, or Spherical arcs. `metric=gm.Sphere()` selects a sphere; `metric='cartesian'` requires Planar Space. Planar geographic values retain their selected source domain for physical sampling. Sampling has no `unit=` option because constant unit scaling cancels from weights. |
| **Convex hull** | [`convex_hull`][gometry.Geometry.convex_hull] | Planar and Spherical models use their model-defined support; Chart inputs require explicit conversion. |
| **Concave hull** | [`concave_hull`][gometry.Geometry.concave_hull] | Planar or Spherical Space; `metric=` selects the score measure without changing the retained or constructed edge model. Chart inputs require explicit conversion. |
| **Point-site tessellation** | [`triangulate`][gometry.Geometry.triangulate] with `method='delaunay'`, [`voronoi`][gometry.Geometry.voronoi] | Planar Space uses Cartesian distance; Spherical Space uses great-circle distance. Chart Space is unsupported for site diagrams. |

`buffer` and `offset_curve` use the selected measurement metric while retaining
the input Space's curve model. Their geographic construction is not an
ellipsoidal-geodesic edge model; see [Across the antimeridian](#across-the-antimeridian)
for Chart behavior.

## Space rules

- **Relationships require compatible frames and curve interpretations.**
  Incompatible CRSs or epochs raise
  [`CRSMismatchError`][gometry.CRSMismatchError]. Planar and geographic models
  remain separate domains, including for points. Chart and Spherical curves
  require matching models, but geographic point-only operands are neutral
  beside either curve model. Comparing them does not change their stored Space.

- **Geometry outputs need an unambiguous Space.** Containers infer it from
  their members or validate an explicit `space=`. Mixed Chart/Spherical
  point-only contexts need an explicit common Space; a later curve-bearing
  member can also determine the container's model. An explicit Space validates
  native values rather than assigning them a different CRS or epoch. Use
  [`with_space`][gometry.Geometry.with_space] for reinterpretation and
  [`to_space`][gometry.Geometry.to_space] for shape-preserving conversion.

- **Operational compatibility differs from stored identity.** Supported
  axis-order aliases such as `EPSG:4326` and `OGC:CRS84` can be compatible in
  operations and ordinary containers without being equal Space values. A
  [`SpatialIndex`][gometry.SpatialIndex] instead requires identical retained
  CRS labels, models and epochs when storing values, so retrieval preserves
  their context. Its queries follow ordinary operation compatibility.
  A genuinely different coordinate frame is incompatible even when it shares
  a datum, ellipsoid or unit.

- **Model-preserving constructions inherit the complete input Space.**
  Coordinate conversions use the explicit target Space.
- **`metric=None` selects the CRS-natural measuring surface.** Geographic
  values use the ellipsoid; projected or unreferenced Planar values use
  Cartesian coordinates. `metric="cartesian"` explicitly selects the
  coordinate plane for Planar values; `metric=gm.Sphere()` with
  [`Sphere`][gometry.Sphere] selects spherical
  measurement for geographic values. `unit=None` keeps the metric's natural
  output units, while `unit="meters"` converts compatible linear units.
- **`to_space` transforms the represented shape; Z and M follow the [ordinate rules](#z-and-m-under-transformation)** — Z follows the coordinate operation's computed output and remains an ordinate even when the target CRS is 2D; M is carried unchanged. Serialization
  constraints are separate: [`to_geojson`][gometry.Geometry.to_geojson] always raises on M because GeoJSON
  has no M slot.
- **Epoch requires a CRS** (`epoch ⟹ crs`): CRS-free constructors reject
  `epoch=`, and clearing the CRS clears the epoch. See
  [Coordinate epochs](#coordinate-epochs).

### CRS inputs

[`Space`][gometry.Space], [`CRS`][gometry.CRS], raw coordinate transforms, and
CRS exporters accept authority, WKT, or PROJ strings; non-boolean integer-like
EPSG codes; two-item authority/code pairs; PROJJSON or CF mappings; and objects
that provide CRS conversion methods such as `to_authority()`, `to_epsg()`,
`to_wkt()`, or `to_json()`. Objects may also expose a nested `.crs` or `.srs`
value in one of those forms. Geometry conversion methods take a complete
target `Space`. Invalid codes and definitions raise `CRSError`.

### Reinterpreting a complete Space

!!! danger "A wrong CRS label changes the data's meaning"
    Calling `with_space(gm.Space(crs=3857, model="planar"))` on lon/lat data would *claim* `(21, 52)` is "21 meters
    east, 52 meters north" — a point in the Atlantic off the coast of Africa
    instead of Poland. Replacing one declared CRS with a *different* one raises
    unless you pass `overwrite=True` (reinterpreting a different CRS is almost
    always a `to_space` mistake). Use `with_space` only when the complete target
    Space describes the stored coordinates.

You can pass any CRS spelling PROJ can resolve to a `Space` — an EPSG integer,
an `"EPSG:4326"` string, a CRS name, WKT, or PROJJSON. CRS metadata supplied at a
constructor or via `Space(...)` is validated through PROJ *before* it is stored, so a
typo fails fast at the boundary rather than deep inside a later transform. WKT,
PROJJSON, and PROJ definitions retain their normalized input text and numeric
meaning; use `crs.definition` when the stored label matters:

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(21.0, 52.0)
for crs in (4326, "EPSG:4326", "WGS 84"):
    print(repr(crs), "→", p.with_space(gm.Space(crs=crs)).crs)

try:
    p.with_space(gm.Space(crs=999999))
except Exception as e:
    print("rejected:", type(e).__name__)

```

A constructor's `space=` describes the coordinates you supplied; it does not
transform them. The bounds stay in the native coordinate units:

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model="chart"))
print(area.crs, area.bounds)

```

!!! tip "Troubleshooting a `CRSMismatchError`"
    Binary operations require compatible complete Spaces; gometry does not
    coerce a mismatch. Correct the metadata (`with_space`, when the coordinates
    already match) or transform the represented shape (`to_space`, when the
    numbers must move), then retry. The structured
    [`CRSMismatchError`][gometry.CRSMismatchError] carries `.left` / `.right`
    so a handler can branch without parsing the message.

    ```python exec="on" source="block" result="text"
    import gometry as gm

    wgs84 = gm.Point(2.35, 48.86, space=gm.Space(crs=4326, model="chart"))
    web_mercator = gm.Point(261600, 6249447, space=gm.Space(crs=3857))

    try:
        gm.distance(wgs84, web_mercator)
    except gm.CRSMismatchError as err:
        print("mismatch:", err.left, "vs", err.right)

    fixed = web_mercator.to_space(wgs84.space)
    print("distance after to_space:", round(gm.distance(wgs84, fixed)), "m")
    ```

    For ingestion pipelines, repair once at the boundary and keep arrays in one
    frame before indexing, joining, or measuring.

### Native geographic units and periodic aliases

The geographic frame is read from the CRS, not assumed to be WGS 84 degrees. It
owns the longitude and latitude angular units, the longitude period and pole,
and the prime meridian. For example, EPSG:4326 uses degrees, EPSG:4807 uses
grads, and a CRS expressed with radian axes uses radians. A full native
longitude turn therefore has a different numeric spelling in each frame.
Physical measurement recognizes period aliases; Chart and Spherical topology
apply their model-specific longitude and pole identities, while Planar topology
keeps literal coordinates.

```python exec="on" source="block" result="text"
import math

import gometry as gm

radian_crs = (
    'GEOGCS["WGS 84 radians",DATUM["WGS_1984",'
    'SPHEROID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0],UNIT["radian",1],'
    'AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
)
cases = (
    ("degree", 4326, 360.0),
    ("grad", 4807, 400.0),
    ("radian", radian_crs, math.tau),
)

for name, crs, period in cases:
    origin = gm.Point(0.0, 0.0, space=gm.Space(crs=crs))
    alias = gm.Point(period, 0.0, space=gm.Space(crs=crs))
    units = [axis["unit_name"] for axis in gm.CRS(crs).axes[:2]]
    print(f"{name}: {units}, one turn distance: {gm.distance(origin, alias)} m")
    assert gm.distance(origin, alias) == 0.0
    assert gm.distance(origin, gm.GeometryArray([alias])).tolist() == [0.0]

```

Use coordinates in their CRS's native units; gometry handles angular-unit and
prime-meridian conversion for physical measurements and Chart/Spherical
topology. A CRS object keeps
the normalized input text as [`CRS.definition`][gometry.CRS.definition]; an
authority ID discovered inside WKT or PROJJSON is metadata, not a replacement
for the authored definition.

The prime meridian is part of the same frame. EPSG:4807's 400-grad alias reaches
the same physical location as its zero-grad spelling when transformed to WGS 84:

```python exec="on" source="block" result="text"
import math

import gometry as gm

origin = gm.Point(0.0, 0.0, space=gm.Space(crs=4807)).to_space(
    gm.Space(crs=4326, model="chart")
)
alias = gm.Point(400.0, 0.0, space=gm.Space(crs=4807)).to_space(
    gm.Space(crs=4326, model="chart")
)
same_location = math.isclose(origin.x, alias.x, abs_tol=1e-12) and math.isclose(
    origin.y, alias.y, abs_tol=1e-12
)
print("same WGS 84 location:", same_location)
assert same_location

```

The raw-coordinate [`CRS.factors`][gometry.CRS.factors] retains its documented
degree/radian argument switch; the native-frame rule above describes geometry
metrics and topology.

### Polar rings and longitude aliases

In Chart Space, longitudes that differ by one period identify the same
coordinate. A stored edge from `0` to `360` degrees therefore has zero extent;
it is not a full-circle edge. Seam spellings such as `-180` and `180` likewise
identify the same point. Directed edges such as `170 → -170` still follow the
admitted continuous longitude branch across the seam, including when their
latitudes cross the equator.

A Chart polygon's selected interior side determines its region, including
pole-enclosing caps and rings that cross the equator. Reversing its raw input
coordinates can select the other side. Use `reverse()` to reverse traversal
while preserving the represented region.

```python exec="on" source="block" result="text"
import gometry as gm

chart = gm.Space(crs=4326, model='chart')
crossing = gm.LineString([(170, -10), (-170, 10)], space=chart)
cap = gm.Polygon([(-45, 40), (45, 40), (135, 40), (-135, 40)], space=chart)

print("equator-crossing seam edge:", crossing.is_valid)
print("north-pole cap:", gm.contains(cap, gm.Point(0, 89, space=chart)))

```

## Measurement metrics and units

The curve model in [`Space`][gometry.Space] defines the represented path.
Measurement chooses a surface independently: the default metric follows the CRS
frame, `metric="cartesian"` measures Planar values in their coordinate plane,
and `metric=gm.Sphere()` with [`Sphere`][gometry.Sphere] measures geographic
values on a sphere. A metric choice
does not change stored coordinates or edge interpretation.

`unit=` expresses the result; it does not choose the measuring surface:

| Option | Effect |
|---------|--------|
| `metric=None` | CRS-natural metric: ellipsoid for geographic values, Cartesian for ordinary projected or unreferenced Planar values |
| `metric="cartesian"` | Coordinate-plane measurement for Planar values |
| `metric=gm.Sphere()` with [`Sphere`][gometry.Sphere] | Spherical measurement for values with a geographic CRS |
| `unit=None` | Keep the metric's natural output units |
| `unit="meters"` | Convert compatible linear units; a raw angular coordinate distance has no constant conversion to meters |

Read area and length as properties on a geometry or array. To specify `metric=`
or `unit=`,
use the free functions [`area`][gometry.area] and [`length`][gometry.length].
[`centroid`][gometry.Geometry.centroid] accepts the same `metric=` selection.
For geographic input it computes the 3D center of mass on the selected surface
and projects that center radially back onto the surface. Regions contribute area,
curves contribute length, and points contribute equal mass; Z and M are ignored.
The result is an XY point in the source Space, and may lie outside the geometry.
[`cross_track_distance`][gometry.cross_track_distance] uses the great circle on
the selected surface's normal sphere and measures signed off-path distance on
the selected ellipsoid or sphere. It defaults to the CRS ellipsoid; `Sphere()`
or `Sphere(radius)` selects spherical measurement, and Cartesian measurement is
not supported.
Distance-based spatial-index queries accept the same metric selection.

### Ellipsoidal measurements for geographic values

Geographic values use their CRS ellipsoid by default. The complete Space's
curve model still defines each path; selecting an ellipsoidal metric does not
turn Planar or Spherical edges into Chart edges. Point-to-point
[`distance()`][gometry.distance] follows the shortest ellipsoidal geodesic. For
shape pairs, distance minimizes geodesic separation over the closed supports.
The same metric applies to `dwithin`, `nearest_points`, and `shortest_line`.
Angular coordinates retain their CRS-native units; geodesic calculations use
[Karney's algorithm](https://geographiclib.sourceforge.io/).

```python exec="on" source="block" result="text"
import gometry as gm

geographic = gm.Space(crs=4326, model='chart')
paris  = gm.Point(2.3522, 48.8566, space=geographic)
london = gm.Point(-0.1276, 51.5072, space=geographic)

d = gm.distance(paris, london)
print(f"distance: {d/1000:.1f} km")
print(f"bearing: {gm.bearing(paris, london):.1f}°")

```

For Chart values, `length` measures the chart-edge path in meters and `area`
measures the ellipsoidal area bounded by those edges in square meters:

```python exec="on" source="block" result="text"
import gometry as gm

geographic = gm.Space(crs=4326, model='chart')
route = gm.LineString([(2.3522, 48.8566), (-0.1276, 51.5072)], space=geographic)
print(f"route length: {route.length/1000:.1f} km")

city = gm.box(2, 48, 3, 49, space=geographic)
print(f"city area: {city.area/1e6:.0f} km²")

```

For Chart shape area and length, each stored edge is straight in the
longitude/latitude chart. A constant-latitude edge therefore follows its
parallel, rather than the shortest geodesic between its endpoints.

WKT records
vertices without specifying an edge interpolation rule. GeoJSON follows RFC
7946's straight Cartesian interpolation in its WGS 84 longitude/latitude
coordinate system; it has no geodesic or rhumb-line edge option. RFC 7946
[§3.1.1](https://www.rfc-editor.org/rfc/rfc7946.html#section-3.1.1) defines
linearly interpolated positions and applies the same rule to the optional third
ordinate (height).

For Chart source edges, Gometry carries Z/M at an inserted seam vertex by
ellipsoidal arclength along the retained chart-straight edge. Planar source
edges use their coordinate fraction instead. A Chart ordinate inserted before
GeoJSON export can therefore differ from one inserted later by a consumer
interpolating the exported segment, even when both insertions use the same
longitude/latitude position.

To represent a geodesic, rhumb line, or path
defined in another projected frame, **sample that path into intermediate
vertices before writing GeoJSON**. The serialized segments remain straight
between those samples. Ordinary densify interpolates the stored chart edge and
does not synthesize a rhumb route. Split or otherwise disambiguate half-period
edges that have no unique chart direction.

For Chart shape pairs, [`distance`][gometry.distance],
[`dwithin`][gometry.dwithin],
[`nearest_points`][gometry.nearest_points], and
[`shortest_line`][gometry.shortest_line] measure support along straight paths in
the longitude/latitude chart. `Polygon` and `MultiPolygon` operands use their
filled interiors: an interior point or overlapping pair has zero distance,
while disjoint shapes are measured boundary-to-boundary.

`shortest_line` connects the same nearest witnesses as `nearest_points` and
represents the selected metric connector in the result Space. Chart and
Spherical outputs can contain intermediate vertices when their stored curves
differ from the physical shortest route; the straight affine endpoint chord is
not necessarily that route. Compare its length with `distance` using the same
`metric=` and `unit=`.

`hausdorff_distance` measures continuous distance between the complete
represented supports. Point, curve, filled-area, collection and Full operands
participate; a filled polygon is not reduced to its boundary. The stored Space
selects the curve, while `metric=` selects the measuring surface. For
coordinate-plane distance, use Planar Space and `metric="cartesian"`.

For a physical metric, `max_error` is a nonnegative finite absolute accuracy
target in the result's distance units. Omission selects an automatic target;
zero requests the highest useful accuracy at the supported numerical and work
limits. This is a practical accuracy control, not a per-call proof of the
exact-real error. Unit conversion applies to the target as well as the result.
The Cartesian path retains its relative default and accepts a finite absolute
`max_error`.

Empty operands return infinity. Full is a complete region rather than an
empty-coordinate sentinel: Full-to-Full distance is zero, and on a sphere
Full-to-point distance is the antipodal distance. On an ellipsoid the
corresponding Full-to-point result is the pole-to-pole meridian length; the
spherical identity does not apply to the ellipsoid.

#### Geographic box boundary fidelity

For a Chart Space, `box` constructs edges along parallels and meridians and
splits a `west > east` interval at the longitude seam. The returned bounds
retain that west/east ordering. A Spherical Space uses great-circle rectangle
edges; Planar Space uses straight coordinate-plane edges. Select the model in
the supplied Space to choose the represented boundary. Spherical rectangles
approximate their parallels under the `tolerance` control: omission chooses a
scale-aware default, and `tolerance=0` requests the highest practical fidelity
within the construction budget. `unit=` controls tolerance units; spherical
construction defaults to meters. The `ccw=` winding option applies only to
Planar boxes.

Planar boxes retain literal coordinate bounds, including values outside any
geographic range. Chart and Spherical boxes use the geographic frame's native
longitude and latitude domain; out-of-pole latitude is rejected rather than
interpreted as a corner-only fallback. Valid degenerate bounds remain
inspectable, but degeneracy does not guarantee a valid polygonal region. A
Chart seam-crossing box uses endpoints in the frame's native periodic longitude
range.

!!! note "Why geodesic and projected answers differ"
    [Web Mercator](https://epsg.org/crs_3857/WGS-84-Pseudo-Mercator.html) is a
    display and tile CRS whose scale varies with latitude. A geographic CRS
    measures on its ellipsoid without first projecting; a projected CRS measures
    the coordinates in that chosen frame.

#### Bearing and destination — point navigation

gometry exposes binary point navigation as free functions under `gm.`. Unary
destination is a receiver method on [`Point`][gometry.Point] and [`GeometryArray[Point]`][gometry.GeometryArray]. On a
geographic CRS these operations are
geodesic; on a projected or CRS-free point they are planar.

- [`gm.bearing(pt, other)`][gometry.bearing] — initial heading (degrees) from one point to another.
- [`gm.distance(a, b, path='rhumb')`][gometry.distance] — constant-bearing distance
  in meters between points on a geographic CRS. This route option applies only
  to point operands and does not accept a `unit` override.
- [`pt.destination(bearing, distance)`][gometry.Point.destination] — walk `distance` in CRS-natural units
  (meters on a geographic CRS; native linear units when projected; coordinate
  units when CRS-free; override with `unit=`) along `bearing` degrees and return
  the arrival point.
- [`gm.point_between(a, b, distance, *, normalized=False)`][gometry.point_between] — a point partway
  between two points.

```python exec="on" source="block" result="text"
import gometry as gm

start = gm.Point(2.3522, 48.8566, space=gm.Space(crs=4326, model="chart"))
arrival = start.destination(45.0, 100_000.0)
print(arrival.to_wkt())
print(round(gm.distance(
    gm.Point(-73.8, 40.6, space=gm.Space(crs=4326, model="chart")),
    gm.Point(-0.5, 51.6, space=gm.Space(crs=4326, model="chart")),
    path='rhumb',
) / 1000))

```

!!! warning "Argument order: bearing first, then distance"
    `pt.destination(bearing, distance)` takes the **bearing in degrees first**
    and the **distance second**, in CRS-natural units (meters for a geographic
    CRS). Swapping them produces a
    plausible-but-wrong point with no error.

### Projected CRS → native linear units

The same operations on a *projected* geometry are planar arithmetic in the CRS's
**native linear units** — feet stay feet, meters stay meters. Reproject to an
**appropriate projected CRS first**, then measure. Pass `unit='meters'` when you
need SI meters or square meters from a non-meter projected CRS.

#### Projection comparison

The same Earth coordinates can produce different planar maps because each
projection chooses a different distortion trade-off. Use this comparison to
understand the chosen CRS, not as a measurement recommendation: a projection's
units and distortion determine what a planar result means.

This graticule is a visual comparison based on samples every 2°. Use
`to_space_vertices` to project those samples and connect them in each map.

```python exec="on" html="true"
import gometry as gm
from _figures import panels

sample_space = gm.Space(crs=4326, model='planar')
meridians = [
    gm.LineString([(lon, lat) for lat in range(0, 91, 2)], space=sample_space)
    for lon in range(-180, 181, 30)
]
parallels = [
    gm.LineString([(lon, lat) for lon in range(-180, 181, 2)], space=sample_space)
    for lat in range(0, 90, 15)
]
graticule = gm.GeometryArray([*meridians, *parallels])

print(panels(
    [
        ('North-polar orthographic', graticule.to_space_vertices(gm.Space(crs='ESRI:102035', model='planar'))),
        ('Mollweide equal-area', graticule.to_space_vertices(gm.Space(crs='ESRI:54009', model='planar'))),
    ],
    caption='The same northern-hemisphere coordinates take different planar shapes in each projection.',
    alt='In the orthographic projection, meridians converge at the centered north pole and the equator forms an outer circle. In the Mollweide projection, the same graticule spans a half-ellipse above the straight equator.',
    share_frame=False,
))
```

This is a comparison of 2D coordinate frames, not a 3D globe or spherical
topology. The orthographic frame places the north pole near `(0, 0)` and its
equator near radius `6,378,137`; Mollweide keeps local area scale near `1` at
both 0° and 60° latitude while changing shape. Choose a CRS for the operation:
use a local projected CRS for local planar work, and use geographic CRS metrics
when the ellipsoidal result is intended.

```python exec="on" source="block" result="text"
import gometry as gm

city = gm.box(2, 48, 3, 49, space=gm.Space(crs=4326, model="chart"))
projected = city.to_space(gm.Space(crs=32631, model='planar'))

print("crs:", projected.crs)
print(f"area: {projected.area/1e6:.0f} km²")

```

!!! warning "Why the projection choice matters"
    The same 1° tile over Paris, measured under three CRSs:

    ```python exec="on" source="block" result="text"
    import gometry as gm

    city = gm.box(2, 48, 3, 49, space=gm.Space(crs=4326, model="chart"))

    geo = city.area / 1e6
    web = city.to_space(gm.Space(crs=3857, model='planar')).area / 1e6
    utm = city.to_space(gm.Space(crs=32631, model='planar')).area / 1e6

    print(f"ellipsoidal chart-edge area: {geo:.0f} km²")
    print(f"Web Mercator: {web:.0f} km²")
    print(f"UTM 31N: {utm:.0f} km²")
    ```

    [Web Mercator](https://epsg.org/crs_3857/WGS-84-Pseudo-Mercator.html) has
    latitude-dependent scale. Reprojecting selects the coordinate frame used for
    the result.

Web Mercator stretches the box away from the equator, more than doubling its
area at this latitude, while the UTM zone stays within a tenth of a percent of
the geographic ellipsoidal chart-edge area.

!!! tip "Choose the projection for the job"
    Local area/length operations use a UTM zone or national grid covering the
    region. Web Mercator (`EPSG:3857`) is intended for tiles rather than area
    measurement. Global or trans-continental measurement can remain in a
    geographic CRS, where `geom.area` / `geom.length` use the ellipsoid along
    each geometry's represented curves.

### CRS-free measurement

With no CRS attached, a geometry is a set of numbers on a flat plane, and measurement
is in whatever unit those coordinates are in.

```python exec="on" source="block" result="text"
import gometry as gm

plot = gm.box(0, 0, 30, 20)
print("area:", plot.area)
print("length:", plot.length)
print("distance:", gm.distance(gm.Point(0, 0), gm.Point(3, 4)))

```

`metric="cartesian"` explicitly requests coordinate-plane measurement for a
Planar geometry, including one with a geographic CRS:

```python exec="on" source="block" result="text"
import gometry as gm

city = gm.box(2.3, 48.8, 2.4, 48.9, space=gm.Space(crs=4326, model='planar'))
print("ellipsoidal m²:", round(city.area))
print("planar deg²:", gm.area(city, metric='cartesian'))

```

### Comparing geometry distances

[`nearest_points`][gometry.nearest_points] returns
the closest points and [`shortest_line`][gometry.shortest_line] connects
them. Compare a line's length with the reported separation using the same
`metric=` and `unit=` choices. These operations accept filled polygon supports and can place a
witness on an edge interior, not only at a vertex.

Hausdorff distance compares complete selected supports, including filled
polygon interiors and Full regions. Use `metric="cartesian"` with Planar Space
for coordinate-plane measurements; geographic CRS values use the selected
physical metric while retaining their represented curves.

```python exec="on" html="true"
from _figures import figure
import gometry as gm

a = gm.from_wkt("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))")
b = gm.from_wkt("POLYGON ((4 1, 5 0, 6 1, 5 2, 4 1))")
pa, pb = gm.nearest_points(a, b)
bridge = gm.shortest_line(a, b)
print(figure(
    {'source': [a, b], 'result': bridge, 'anchor': [pa, pb]},
    f"shortest_line(a, b) = {bridge.to_wkt()}",
    alt="The shortest line runs between the two nearest boundary points, one on each polygon.",
    labels={'source': 'a and b', 'result': 'shortest_line', 'anchor': 'nearest_points'},
))

```

For an empty operand, `distance`, `hausdorff_distance` and
`frechet_distance` return `inf`, while `nearest_points` and `shortest_line`
return the output-type empty (`(POINT EMPTY, POINT EMPTY)` and
`LINESTRING EMPTY`), so a single empty row never aborts a vectorized call.

With `metric="cartesian"` in Planar Space, Hausdorff polygon operands are filled
closed regions: interiors belong to the set and holes do not. A
mixed-dimensional collection uses the union of its members; a zero-area polygon
contributes only its closed ring boundary.
When operands differ in dimensionality (an `XYZM` line
and an `XY` point) the witnesses drop to the ordinates both carry.

### Coordinate refinement and tolerances

[`snap`][gometry.snap], [`split`][gometry.split],
[`remove_repeated_points`][gometry.Geometry.remove_repeated_points] and
[`simplify`][gometry.Geometry.simplify] use the selected metric for proximity.
Geographic CRSs use physical meters even for Planar values. Select
`metric='cartesian'` on Planar values for coordinate-plane distances; the metric
never changes the edge model. Zero snap and split tolerances use exact model
identity and incidence, so physically coincident Planar longitude aliases remain
distinct positions. See [Snap and segmentize](constructive.md#snap-and-segmentize)
and [Cleaning](validation.md#cleaning-quantize-and-remove_repeated_points).

[`snap_to_grid`][gometry.Geometry.snap_to_grid] instead declares a coordinate
lattice, and [`quantize`][gometry.Geometry.quantize] rounds decimal places in
stored ordinates. These coordinate edits have no physical-distance conversion.

!!! note "`segmentize` inserts vertices without moving originals"
    [`segmentize`][gometry.Geometry.segmentize] only *inserts* vertices along
    existing curves, so every original survives untouched. By default, it
    follows the geometry's curve model, and `max_length` measures distance
    along that path using the selected metric, measured like
    [`length`][gometry.length] — meters along the ellipsoid on a geographic CRS,
    native linear units on a projected one, raw coordinate units when CRS-free — with the
    `unit=` still controls the segmentize length units; see its reference entry.

    Use `path='geodesic'` to space vertices along the shortest ellipsoidal route;
    on projected or CRS-free input it is planar. `path='rhumb'` follows a
    constant-bearing route and requires a geographic CRS. Both still return
    vertices in the source Space, so a routed result's `length` approaches the
    route length as `max_length` shrinks. `fraction=` spaces vertices by
    equal fractions of the selected path's arclength. A non-`None` `path` cannot
    be combined with `unit=`.

    ```python exec="on" source="block" result="text"
    import gometry as gm

    line = gm.LineString([(0, 60), (90, 60)], space=gm.Space(crs=4326, model="chart"))
    print(f"length: {gm.length(line):,.0f} m")
    print(f"stored edge: {len(list(line.segmentize(500_000).coords))} vertices")
    print(
        "geodesic route:",
        len(list(line.segmentize(500_000, path='geodesic').coords)),
        "vertices",
    )
    ```

## Picking a projected CRS automatically

When you want *planar* measurement — because a downstream tool wants
projected coordinates — reproject to a CRS whose units are meters. Call
[`geom.estimate_local_crs()`][gometry.Geometry.estimate_local_crs] on the geometry
or array whose full extent must fit. It prefers a datum-aware
[UTM](https://en.wikipedia.org/wiki/Universal_Transverse_Mercator_coordinate_system)
or UPS authority CRS, then a local conformal CRS, and accepts a candidate only
when estimated linear scale error stays within 0.1% over the extent.

Physical constructive operations retain the input Space and selected metric.
Use a projected CRS explicitly when a downstream operation requires projected
coordinates or coordinate-plane geometry.

```python exec="on" source="block" result="text"
import gometry as gm

warsaw = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model="chart"))
local = warsaw.estimate_local_crs()
print("local:", local)
print("ellipsoidal chart-edge area m²:", round(warsaw.area))
print("projected area m²:", round(warsaw.to_space(gm.Space(crs=local, model='planar')).area))

```

The projected planar area is an answer in the selected local frame. The estimator
normalizes projected inputs to lon/lat for extent planning while preserving
datum-specific authority choices where available.

### Reproject to a local UTM zone

A local projected metric workflow uses `estimate_local_crs()` followed by
`to_space` with a Planar target Space; metrics then use the projected frame's
linear units.

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.box(2.3, 48.84, 2.39, 48.89, space=gm.Space(crs=4326, model="chart"))

local = area.estimate_local_crs()
projected = area.to_space(gm.Space(crs=local, model='planar'))

print('local CRS:', local.to_authority())
print('planar area m²:', round(projected.area))

```

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

area = gm.box(2.3, 48.84, 2.39, 48.89, space=gm.Space(crs=4326, model="chart"))
projected = area.to_space(gm.Space(crs=area.estimate_local_crs(), model='planar'))

ring = projected.buffer(500)
print('500 m buffer area m²:', round(ring.area))

```

```python exec="on" html="true"
from _figures import before_after
import gometry as gm

area = gm.box(2.3, 48.84, 2.39, 48.89, space=gm.Space(crs=4326, model="chart"))
projected = area.to_space(gm.Space(crs=area.estimate_local_crs(), model='planar'))
print(before_after(
    projected, projected.buffer(500),
    before_caption="projected input", after_caption="buffer(500 m)",
    before_alt="The area is a rectangle in the estimated local metric frame.",
    after_alt="The 500 meter buffer stands off the rectangle by the same distance on every side.",
))

```

The *same* metric distance draws differently depending on **where** it is measured.
A 250 km buffer at the equator and at 55°N — both `250_000` meters through the local
projection — become ellipses of different shapes once drawn back in lon/lat, because
a degree of longitude shortens toward the poles:

```python exec="on" html="true"
from _figures import panels
import gometry as gm
print(panels(
    [
        (
            f'250 km buffer at {lat}°N (drawn in lon/lat)',
            {'anchor': gm.Point(3, lat, space=gm.Space(crs=4326, model="chart")), 'result': gm.Point(3, lat, space=gm.Space(crs=4326, model="chart")).buffer(250000)},
            f'At {lat} degrees north the same 250 kilometer buffer spans '
            f'{"as many degrees of longitude as of latitude" if lat == 0 else "far more degrees of longitude than of latitude"}.',
        )
        for lat in (0, 55)
    ],
    caption='The same metric radius covers more longitude the further it sits from the equator.',
    alt='Drawn in degrees, the equatorial buffer is round while the buffer at 55 degrees north is a wide ellipse.',
    # Degrees as numbers: correcting the aspect here would redraw both as
    # circles and erase the distortion this figure is about.
    aspect='raw',
    share_frame=False,
))

```

## Across the antimeridian

This section describes Chart Space. The physical seam is represented by the
geographic CRS's native periodic longitude axis: ±180° for EPSG:4326, ±200
grads for EPSG:4807, and ±π for a radian frame with Greenwich as its prime
meridian. Planar Space keeps literal coordinates; Spherical Space has no
longitude seam.

gometry's Chart **topology** ops —
predicates, relate, overlay,
centroid, [`point_on_surface`][gometry.Geometry.point_on_surface], bounds,
distance/[`dwithin`][gometry.dwithin], the
spatial index, and validation/repair ([`is_valid`][gometry.Geometry.is_valid],
[`validate`][gometry.Geometry.validate], [`require`][gometry.require], [`self_intersections`][gometry.Geometry.self_intersections], [`repair`][gometry.Geometry.make_valid], and
[`snap_to_grid(..., repair=True)`][gometry.Geometry.snap_to_grid]) — interpret
coordinates using the CRS's periodic longitude and pole identities.

Operations that
construct split output insert affine X/Y crossings into straight edges in the
unwrapped longitude/latitude chart; see
[Z/M under operations](geometry.md#zm-under-operations) for how inserted
ordinates follow their source edges. A full-longitude traversal remains a path
only when the source authors its intermediate waypoints; one edge whose
endpoints differ by a full longitude period still has zero extent.

Chart shape measures
([`length`][gometry.length] and [`area`][gometry.area]) integrate those chart
edges, so splitting preserves ellipsoidal length and area to rounding.
Point-to-point [`distance`][gometry.distance] continues to use the shortest
geodesic across the seam; shape distance measures chart-edge supports.
Chart area measures the polygon's selected lon/lat chart interior, including
regions larger than half the ellipsoid. Ring direction selects the represented
side; use `reverse()` to reverse traversal while preserving the selected region.

At the seam, a collinear shared span with polygon interiors on opposite sides
is a chart cut regardless of whether members use east/east, west/west, or
east/west seam spellings; it does not count for validity or simplicity, while
same-side overlaps remain invalid. A full-longitude band may also use zigzag
sides when the two boundary copies are antiparallel and exactly one period
apart.

Geographic overlay rounds constructed intersection nodes to nearest binary64
coordinates when that assignment preserves the exact quotient chart. If nearest
rounding would change that chart, the overlay searches adjacent representable
coordinates for constructed nodes only; stored input vertices and graph
segmentation remain fixed. This is a topology-preserving repair, not a
user-selected snap grid.
On computed geographic edge chains, vertices in a zero-longitude-change
meridian run use the stored longitude spelling when the run touches a preserved
input vertex.
If preserved vertices on one such run use conflicting spellings, the operation
raises [`GeometryError`][gometry.GeometryError] rather than choosing one.

Geographic tessellations have method-specific model and pole rules; see
[constructive operations](constructive.md#tessellation-triangulate-voronoi-polygonize).

Planar geometry keeps its literal longitude path, even when its CRS is
geographic. Chart topology resolves seam aliases; Chart simplification rejects a
vertex removal that would create an edge interpreted across the seam, while
preserving the stored crossing input. Neither operation normalizes or splits
that input. Use [`to_space`][gometry.Geometry.to_space] with an explicit Planar
target when a downstream coordinate-plane algorithm needs cut linework.
A Chart or Spherical geometry's
[`bounds`][gometry.Geometry.bounds] reports
`west > east` (minx > maxx) for a longitude interval crossing the CRS seam;
Planar bounds remain literal coordinate extrema.

For a WGS 84 box in Chart Space that crosses longitude 180/−180, pass
`west > east`; `box` splits the interval into valid Chart pieces. A Chart geometry's
bounds can be passed back to `box` or `boxes` with the same complete Space. For
arbitrary crossing linework, convert to a Planar Space before planar algorithms:

```python exec="on" html="true"
from _figures import antimeridian_before_after
import gometry as gm
line = gm.LineString([(170, -10), (-170, 10)], space=gm.Space(crs=4326, model="chart"))
print(antimeridian_before_after(line, line.to_space(gm.Space(crs=4326, model="planar"))))

```

```python exec="on" source="block" result="text"
import gometry as gm

region = gm.box(170, -10, -170, 10, space=gm.Space(crs=4326, model='chart'))
track = gm.LineString([(179, 10), (-179, 10)], space=gm.Space(crs=4326, model="chart"))
split_track = track.to_space(gm.Space(crs=4326, model='planar'))

probes = gm.points([179.5, -179.5, 0.0], [0.0, 0.0, 0.0], space=gm.Space(crs=4326, model="chart"))
matches = gm.SpatialIndex(gm.GeometryArray([region])).query(
    probes,
    predicate="within",
)

print("region:", region.geometry_type, region.bounds)
print("track crosses:", track.crosses_antimeridian)
print("split track:", split_track.geometry_type)
print("point matches:", matches.values.tolist())

```

Spatial indexes widen periodic Chart envelopes before candidate search and
still run exact refinement, so the middle-of-map false positives are removed by
the predicate step. Topology and indexing follow the stored Space. Geographic
point-to-point distance uses the selected physical metric; shape distance and
Hausdorff operations compare the complete represented supports, including
filled polygon interiors.

### Geographic polygon boundary

[`Polygon.boundary`][gometry.Geometry.boundary] and
[`MultiPolygon.boundary`][gometry.Geometry.boundary] return the
boundary of the occupied region. A MultiPolygon's members form one
areal union, so shared or overlapping internal edges are not part of its
boundary; a GeometryCollection is handled member by member without dissolving
between members. Invalid polygonal input follows its occupied support rather
than returning every stored ring, and collapsed support can produce a
`MultiPoint` or an empty `GeometryCollection`.

Geographic boundary uses the CRS's longitude period and pole identity. Edges
that exist only because a ring was cut at the antimeridian, or because a chart
closes a polar ring, are not boundaries. A genuine one-sided edge on the seam
remains. The output can include a seam vertex where it splits a
line run; that vertex does not add a seam edge. CRS and epoch are preserved,
and no coordinate transformation is performed.

```python exec="on" source="block" result="text"
import gometry as gm

crossing = gm.Polygon([(170, 40), (190, 40), (190, 50), (170, 50)], space=gm.Space(crs=4326, model="chart"))
print(crossing.boundary().to_wkt())
```

```text
LINESTRING (170 50, 170 40, -180 40, -170 40, -170 50, -180 50, 170 50)
```

## Z and M under transformation

[`to_space`][gometry.Geometry.to_space] transforms the represented shape and
uses the coordinate operation's computed Z output. A physical 3D source CRS
with present Z can transform to a 2D target while retaining the computed output
as Z, not a copy of the source ordinate; for a geocentric source, input Z also
contributes to output X/Y. A geocentric source without Z cannot transform to a
2D target because its physical Z is required to compute geographic coordinates.
Both
[`to_space`][gometry.Geometry.to_space] and
[`to_space_vertices`][gometry.Geometry.to_space_vertices] reject a 2D source CRS
transformed to a geocentric target, even if the geometry carries Z. Declare a
physical 3D source CRS and provide Z; neither method assumes zero height or
drops Z implicitly.
Whole conversion of curves or areas requires the operation's horizontal output
to be independent of height. A height-dependent operation rejects those inputs;
use `to_space_vertices` to transform their stored records and reconnect them in
the target Space. Transformed endpoints alone do not establish the image of the
complete source curve.

**M** (the measure ordinate — timestamps, route distances) is not a spatial
axis, so the coordinate operation does not transform it and `to_space` carries
it through unchanged. The full Z/M behavior is explained in the
[geometry guide](geometry.md).

```python exec="on" source="block" result="text"
import gometry as gm

flat = gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model="chart")).to_space(
    gm.Space(crs=3857, model='planar')
)
print("XY →", flat.coordinate_axes, "| has_z:", flat.has_z)

elev = gm.Point(
    21.0, 52.0, z=100.0, space=gm.Space(crs=4979, model='chart')
).to_space(
    gm.Space(crs=3857, model='planar')
)
print("XYZ →", elev.coordinate_axes, "| has_z:", elev.has_z)

trace = gm.Point(
    21.0, 52.0, m=1700000000.0, space=gm.Space(crs=4326, model="chart")
).to_space(gm.Space(crs=3857, model='planar'))
print(trace.coordinate_axes, "| m unchanged:", trace.m)

```

!!! note "M is application data, not a coordinate"
    A timestamp or route measure has no datum, so no pipeline reprojects it;
    `to_space` carries it through unchanged. Drop measures explicitly with
    [`with_coordinates(m=None)`][gometry.Geometry.with_coordinates] (or [`force_2d()`][gometry.Geometry.force_2d] to drop both Z and M) before or after the
    transform.

## Coordinate epochs

Dynamic reference frames (ITRF, the WGS 84 realizations, current national datums)
keep moving with the tectonic plates, so a coordinate is only fully defined
together with the **decimal year** it was observed — its *coordinate epoch*.
gometry carries that as first-class metadata, [`geom.epoch`][gometry.Geometry.epoch], distinct from Z and M.

A coordinate epoch dates a CRS realization, so it is **only meaningful with a CRS**:
gometry enforces `epoch ⟹ crs` when constructing or replacing a complete Space.
Geometry frames admit epochs for CRSs based on a dynamic datum or the WGS 84
ensemble (EPSG:6326), including derived CRSs such as EPSG:3857. Dynamic members
of another ensemble do not by themselves make that ensemble epoch-capable.

Epoch inputs accept finite values Python can convert with `float()`, including
`Decimal`, `Fraction`, objects implementing `SupportsFloat` or `SupportsIndex`,
NumPy numeric scalars, and zero-dimensional numeric arrays. Gometry converts
them to binary64; the stored and returned epoch is a `float`. Dates and
datetimes are rejected because this numeric interface does not define calendar
or time-zone conversion.

```python exec="on" source="block" result="text"
import gometry as gm

station = gm.Point(21.0, 52.0, z=100.0, space=gm.Space(crs=4979))
observed = station.with_space(station.space.__replace__(epoch=2020.0))
print("epoch:", observed.epoch, "| coords unchanged:", list(observed.coords) == list(station.coords))

try:
    gm.Point(21.0, 52.0).with_space(
        gm.Space(epoch=2020.0)
    )
except ValueError as error:
    print("rejected:", error)

print(
    "after clearing CRS:",
    observed.with_space(
        observed.space.__replace__(crs=None, epoch=None)
    ).epoch,
)

```

Change or clear an epoch by replacing it in the complete Space
(`space.__replace__(epoch=...)`). Clearing the CRS also requires clearing its
epoch in that same replacement. Both conversion methods return exactly the
supplied target Space: `epoch=None` means the output has no epoch, not that the
source epoch is copied. The source epoch still participates in coordinate
operation selection and execution when required. To retain it on the output,
copy it explicitly into the target Space. Raw
[`gm.crs_transform(...)`][gometry.crs_transform] and
[`CRS.operation(...)`][gometry.CRS.operation] have separate source/target epoch
arguments because those coordinate APIs have no geometry metadata to read.
A conversion to a different epoch requires an operation that can move the
coordinate between the requested epochs. Changing coordinate systems alone
does not perform point motion.

```python exec="on" source="block" result="text"
import gometry as gm

observed = gm.Point(21.0, 52.0, z=100.0, space=gm.Space(crs=4979, epoch=2010.0))
geocentric = observed.to_space(gm.Space(crs=4978, epoch=observed.epoch))
print("output epoch:", geocentric.epoch)
cleared = observed.to_space(observed.space.__replace__(epoch=None))
print("cleared target epoch:", cleared.epoch)

```

## The `CRS` object and standards export

[`geom.crs`][gometry.Geometry.crs] returns a [`gm.CRS`][gometry.CRS] object rather than a string. Its
`definition` property is the exact stored CRS text; authority strings and EPSG
codes are equal only when that is the stored spelling. It exposes PROJ's
introspection surface as properties and methods.

```python exec="on" source="block" result="text"
import gometry as gm

c = gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model="chart")).crs
print(repr(c))
print(c == "EPSG:4326", c == 4326)
print("name:", c.name, "| kind:", c.kind)
print("geographic?", c.is_geographic, "| projected?", gm.CRS(3857).is_projected)
print("normalize 'epsg:4326':", gm.CRS("epsg:4326").definition)
print("local EPSG:", gm.box(20, 51, 22, 53, space=gm.Space(crs=4326, model="chart")).estimate_local_crs().to_epsg())

```

`CRS.__eq__` is structural and compares the exact stored definition. Use
[`same_as(..., mode="ignore_axis_order")`][gometry.CRS.same_as] when asking whether two labels are
operationally interchangeable; authority and code are metadata queries, not
replacement definitions. `EPSG:4326` and `OGC:CRS84` remain unequal as stored
CRS values even though geometry operations accept their shared X/Y frame.

Per-CRS introspection lives on the object as properties — [`definition`][gometry.CRS.definition],
[`is_geographic`][gometry.CRS.is_geographic],
[`is_projected`][gometry.CRS.is_projected], [`kind`][gometry.CRS.kind], [`name`][gometry.CRS.name], [`authority`][gometry.CRS.authority], [`code`][gometry.CRS.code], [`axis_order`][gometry.CRS.axis_order], [`axes`][gometry.CRS.axes],
[`area_of_use`][gometry.CRS.area_of_use], [`ellipsoid`][gometry.CRS.ellipsoid], [`datum`][gometry.CRS.datum], and more — plus methods like
[`to_wkt`][gometry.CRS.to_wkt], [`to_proj`][gometry.CRS.to_proj],
[`identify`][gometry.CRS.identify], and [`same_as`][gometry.CRS.same_as]. EPSG:4326's
*native* axis order is latitude-first, but **gometry's geometry and transform APIs
are always X/Y (lon, lat)**.

```python exec="on" source="block" result="text"
import gometry as gm

c = gm.CRS(4326)
print("EPSG:4326 native axes:", [ax["abbreviation"] for ax in c.axes])
print("axis_order:", c.axis_order)

p = gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model="chart"))
print("gometry reads as (lon, lat):", list(p.coords))

```

!!! warning "Axis order is always X/Y in gometry"
    gometry is always X/Y: [`Point(x, y)`][gometry.Point] is `(lon, lat)` for geographic CRSs and
    `(easting, northing)` for projected ones — there is no axis-order mode switch.
    If you are porting pyproj code, drop the lat/lon swaps.
    [`gm.CRS(x).info`][gometry.CRS.info] returns a plain dictionary of PROJ
    metadata for iterating or serializing raw fields; the typed
    [`CRS`][gometry.CRS] properties expose the same metadata.

Round-trip a CRS to the standard text formats with
[`CRS.to_wkt`][gometry.CRS.to_wkt] ([ISO 19162](https://www.iso.org/standard/76496.html)
/ OGC WKT for CRS — not geometry WKT), [`CRS.to_proj`][gometry.CRS.to_proj], and
[`CRS.to_projjson`][gometry.CRS.to_projjson]. The PROJJSON exporter returns text
by default; use `as_dict=True` for a fresh Python mapping.

```python exec="on" source="block" result="text"
import gometry as gm

print(gm.CRS(4326).to_proj())
print(gm.CRS(4326).to_wkt()[:60], "...")
print(gm.CRS(4326).to_projjson(as_dict=True)['type'])

```

Use [`gm.crs_catalog`][gometry.crs_catalog] to inspect the PROJ CRS database.
Its optional `name` filter composes with authority, CRS kind, area, deprecation,
and celestial-body filters. Results are complete `CrsCatalogInfo` records;
without `limit`, the catalogue returns every matching record.

## Raw coordinate transforms

When you have loose coordinate arrays rather than geometries, transform them
directly with [`gm.crs_transform`][gometry.crs_transform]. Like the geometry API it
is always X/Y. Scalar inputs return an `(x, y)` or `(x, y, z)` tuple; bulk inputs
return one frozen interleaved `float64` NumPy matrix with shape `(N, 2)` or
`(N, 3)`:

```python exec="on" source="block" result="text"
import gometry as gm

x, y = gm.crs_transform(4326, 3857, 21.0, 52.0)
print("3857:", round(x), round(y))

xy = gm.crs_transform(4326, 3857, [21.0, 22.0], [52.0, 53.0])
print("bulk x:", [round(v) for v in xy[:, 0]])

print(gm.crs_transform_bounds(4326, 3857, (20.0, 51.0, 22.0, 53.0)))

```

[`gm.crs_transform`][gometry.crs_transform] accepts optional `z=` and `t=` (time)
ordinates for 3D/4D pipelines; `t` selects the time-dependent operation but is not
returned. [`gm.crs_apply`][gometry.crs_apply] runs an explicit PROJ
operation/pipeline string. [`geom.to_space`][gometry.Geometry.to_space] transforms
geometry values; the raw functions transform bare coordinate numbers.

For this CRS-coordinate transformation helper, bounds use periodic longitude by
default in geographic CRSs, so west greater than east describes an
antimeridian-crossing interval. This operation has no geometry Space model.
With `force_over=True`, bounds instead use literal longitude numbers: geographic
source bounds sample the closed segment from `min(west, east)` to
`max(west, east)`, and geographic target bounds return numeric extrema rather
than a periodic cover. Identity bounds retain out-of-period longitudes in
literal mode.

## Transformation resources

Wheels include the PROJ database, datum pipelines, and bundled grid files.
gometry does not download grids at runtime. Add local grid directories with
[`gm.crs_configure(search_paths=...)`][gometry.crs_configure].
These are search locations, not an exclusive whitelist: if a named grid is
absent there, PROJ may also try its bare filename in the current working
directory. A matching file there can change transformation availability,
operation selection, and whether a missing-grid warning is emitted.

Transforms sometimes need regional grid files. If the highest-ranked operation's grid is
unavailable, every Python-visible transform surface — `geom.to_space(...)`,
[`GeometryArray.to_space(...)`][gometry.GeometryArray.to_space], `gm.crs_transform(...)`, and
[`gm.crs_transform_bounds(...)`][gometry.crs_transform_bounds] — uses PROJ's valid lower-accuracy fallback and emits
[`AccuracyWarning`][gometry.AccuracyWarning] once for that call. The warning names
the missing grid and links to PROJ's resource-file guidance. Pass
`only_best=True` when fallback is unacceptable: the same condition then raises
[`TransformError`][gometry.TransformError].

[`CRS.operations`][gometry.CRS.operations] enumerates PROJ's
ranked candidates even when their grids are not installed. This keeps the
operation list complete; each grid's `available` field states whether that
candidate can run in the current configuration. [`gm.crs_grid`][gometry.crs_grid]
adds the database `url` and `direct_download` flag so callers can locate an
unavailable resource. Configure local grid directories with
[`gm.crs_configure`][gometry.crs_configure]; `gm.crs_engine()['paths']` reports
those effective per-context search paths.

For performance diagnostics, [`gm.crs_cache_info`][gometry.crs_cache_info]
reports the most recent transform engine and invocation count on the current
thread.

[`gm.crs_configure`][gometry.crs_configure] applies only the options supplied
and returns the effective configuration, so calling it without arguments reads
the configuration. Omit a keyword to preserve that setting, or pass ``None`` to
restore just that setting to its default. Save and restore the returned mapping
when temporarily changing configuration. Changes invalidate cached operations
for subsequent calls; transforms already in progress can finish.

[PROJ](https://proj.org/) is the bundled authority backend. [EPSG](https://epsg.org/)
codes, datum pipelines, grid-aware transforms, [WKT](https://www.ogc.org/standard/sfa/),
and PROJJSON are available without requiring a system PROJ shared library in the
wheel.

Coming from pyproj? See [Migrating](../migrating/index.md#coming-from-pyproj).

## Geographic numerical accuracy

### Geographic geodesic numerical domain

Geographic geodesic calculations use a binary64 series backend. The ellipsoid's
semi-major axis `a` and semi-minor axis `b = a (1 - f)` must be positive and
finite, with flattening `|f| <= 0.02`. Squared axes, half the squared semi-major
axis, authalic radius squared, and full ellipsoid area must fit normal binary64
values. Unsupported ellipsoids raise `CRSError`.

The [GeographicLib geodesic documentation](https://geographiclib.sourceforge.io/html/python/interface.html)
identifies `f ∈ [-1/50, 1/50]` as the full-accuracy series range and reports an
approximate maximum distance error of `30 nm` at `|f| = 0.02`. gometry's
domain check does not certify the accuracy of composite operations such as
point-to-edge distance or Hausdorff distance.

### Geographic point-to-segment accuracy

Geographic linework distance, nearest-point results, and `line_locate` search
the represented edges selected by each geometry's curve model. For Chart values,
those are straight longitude/latitude edges; Spherical values retain their
great-circle arcs. Returned points lie on the represented edge, and linear
referencing carries Z/M at the selected source parameter.

On the Chart path, the attained binary64 minimum uses a radius-scaled gap
`4e-11 × a` and at most 128 evaluations per point-edge query. Reaching that
budget returns the best attained sample; these are numerical quality budgets,
not real-arithmetic error certificates. Search results are attained witnesses,
not topological contacts. Exact topology establishes contact; a small positive
distance does not. `line_locate` measures the attained parameter along its
represented edge and adds the preceding path length.

`dwithin` includes a pair only when a sampled distance is at or below the
requested radius, and excludes it only when the search resolves that threshold.
It does not widen the radius or treat a small positive distance as contact.
If the bounded search cannot resolve the result, it raises `CRSError`.
A positive-infinite radius matches non-empty operands. Array results preserve
row positions, with `False` for missing or empty inputs; an unresolved present
pair raises.

Hausdorff distance compares point, curve, filled-area, collection and Full
support under the selected metric. Its physical `max_error` is a nonnegative
finite absolute accuracy target in output distance units; omission selects an
automatic target. The target is not a per-call exact-real certificate.

## See also

- [The mental model](../mental-model.md) — the three operation models.
- [Geometry](geometry.md) — construction, dimensions, and the full Z/M rules.
- [Arrays](arrays.md) — columnar [`.area`][gometry.GeometryArray.area] / [`.length`][gometry.GeometryArray.length] and packed batch results.
- [Constructive operations](constructive.md) — [`buffer`][gometry.Geometry.buffer], [`offset_curve`][gometry.Geometry.offset_curve] (same
  metric rule).
- [Validation & repair](validation.md) — seam detection and geometry validation.
- [Spatial indexing](indexing.md) — envelope widening for crossing rows.
- [API: CRS][gometry.CRS] · [Geometry.to_space][gometry.Geometry.to_space] ·
  [crs_transform][gometry.crs_transform] · [distance][gometry.distance] ·
  [area (unit=)][gometry.area] · [length (unit=)][gometry.length]

---
description: CRS declaration and transformation in gometry — frame matching, measurement units, local projections, coordinate epochs, CRS introspection, and PROJ grids.
---

# CRS, units & measurement

A geometry's **frame** is its CRS plus an optional coordinate epoch. The CRS
drives default measurement units across the API: geographic shape area, length,
and linear referencing integrate along straight longitude/latitude edges on the
CRS ellipsoid, while point-to-point distances follow ellipsoidal geodesics.
Projected CRSs use native linear units (and squared units for area); CRS-free
geometries use raw coordinate units.

## `with_crs` vs `to_crs`

- **[`with_crs`][gometry.Geometry.with_crs]** declares or relabels CRS metadata
  without changing numeric coordinates. Replacing an existing CRS with a
  different one raises [`CRSError`][gometry.CRSError] unless `overwrite=True`.
- **[`to_crs`][gometry.Geometry.to_crs]** reprojects coordinates into another
  CRS through PROJ.

```python exec="on" source="block" result="text"
import gometry as gm

raw = gm.Point(21.0, 52.0)
declared = raw.with_crs(4326)
projected = declared.to_crs(3857)

print("with_crs:", declared.crs, list(declared.coords))
print("to_crs:", projected.crs, [round(v) for v in projected.coords[0]])
```

Constructors, `with_crs`, `to_crs`, and `CRS` accept EPSG integers, authority
strings (`"EPSG:4326"`, `"OGC:CRS84"`), CRS names, WKT, PROJ strings, PROJJSON/CF
mappings, and objects exposing `.crs`/`.srs` or standard CRS export methods.
Metadata is validated through PROJ on construction; invalid definitions raise
`CRSError` immediately.

## Frame matching and operation families

Binary operations, array construction, concatenation, and
[`SpatialIndex`][gometry.SpatialIndex] require matching CRS and epoch metadata
and raise [`CRSMismatchError`][gometry.CRSMismatchError] otherwise (exposing
`.left`, `.right`, and `.field`). Labels that identify the same frame and differ
only in axis order (such as `EPSG:4326` and `OGC:CRS84`) are accepted and retain
the left/receiver label; genuinely distinct frames raise. Derived geometries
always inherit the input CRS and epoch.

```python exec="on" source="block" result="text"
import gometry as gm

wgs84 = gm.Point(2.35, 48.86, crs=4326)
web_mercator = gm.Point(261600, 6249447, crs=3857)

try:
    gm.distance(wgs84, web_mercator)
except gm.CRSMismatchError as err:
    print("mismatch:", err.left, "vs", err.right)

print("after to_crs:", round(gm.distance(wgs84, web_mercator.to_crs(wgs84.crs))), "m")
```

| Family | Examples | Units & frame behavior |
| --- | --- | --- |
| **CRS-aware measures** | [`area`][gometry.area], [`length`][gometry.length], [`distance`][gometry.distance], [`dwithin`][gometry.dwithin], [`hausdorff_distance`][gometry.hausdorff_distance], LRS | Geographic: ellipsoidal chart-edge area/length/LRS; geodesic point distance; closed chart-edge support (including filled polygon interiors) for shape distance/`dwithin`/`nearest_points`/`shortest_line`. Projected: native linear units. CRS-free: raw coordinates. `unit=` overrides. |
| **Metric constructive** | [`buffer`][gometry.Geometry.buffer], [`offset_curve`][gometry.Geometry.offset_curve] | CRS-natural distance inputs; geographic inputs use a bounded local projection approximation (not exact ellipsoidal offsets) and do not auto-split antimeridian crossings. |
| **Topology** | predicates, overlays, [`relate`][gometry.relate] | Strict frame match; coordinate-plane X/Y topology with geographic period/seam/pole resolution (see [Geographic topology & antimeridian](geographic.md)). |
| **Refinement & sampling** | [`segmentize`][gometry.Geometry.segmentize], [`sample_points`][gometry.Geometry.sample_points] | Geographic defaults follow stored chart edges (ellipsoidal length/area); `segmentize(..., path='geodesic'|'rhumb')` samples routed paths. |
| **Simplification** | [`simplify`][gometry.Geometry.simplify] | CRS-natural tolerance (`unit=` overrides). Geographic input uses a conservative global ellipsoid-to-chart scale with no local-frame extent cap. |
| **Coordinate edits** | [`quantize`][gometry.Geometry.quantize], [`snap_to_grid`][gometry.Geometry.snap_to_grid], [`snap`][gometry.snap], [`remove_repeated_points`][gometry.Geometry.remove_repeated_points], affine | Raw coordinate space (native angular units on geographic data); reproject first if you need metric tolerances. |

## Measurement and `unit=`

Read CRS-natural area and length as properties (`geom.area`, `geom.length`); use
the free functions [`gm.area`][gometry.area] and [`gm.length`][gometry.length]
when passing `unit=`.

| `unit=` | Effect |
| --- | --- |
| `None` (default) | CRS-natural metric (ellipsoidal meters/m² for geographic, native linear units for projected, raw units when CRS-free) |
| `'meters'` | Force SI meters / m² (raises [`GeometryError`][gometry.GeometryError] without a CRS) |
| `'planar'` | Force Cartesian math in stored coordinates (native angular units on geographic data) |

### Geographic measures and point navigation

On a geographic CRS, calculations respect the CRS ellipsoid and native angular
units (degrees, grads, radians) using
[Karney's algorithm](https://geographiclib.sourceforge.io/):

```python exec="on" source="block" result="text"
import gometry as gm

paris = gm.Point(2.3522, 48.8566, crs=4326)
london = gm.Point(-0.1276, 51.5072, crs=4326)
route = gm.LineString([(2.3522, 48.8566), (-0.1276, 51.5072)], crs=4326)
city = gm.box(2, 48, 3, 49, crs=4326)

print(f"geodesic distance: {gm.distance(paris, london) / 1000:.1f} km | bearing: {gm.bearing(paris, london):.1f}°")
print(f"chart-edge length: {route.length / 1000:.1f} km | area: {city.area / 1e6:.0f} km²")
print("planar deg²:", gm.area(city, unit="planar"))
```

Because geographic shape edges are straight in longitude/latitude, a
constant-latitude edge follows its parallel rather than the shortest geodesic
between its endpoints. To serialize a geodesic or rhumb curve in GeoJSON or WKT,
densify it first with `segmentize(..., path='geodesic')` or `path='rhumb'`.

Point navigation uses free functions for binary ops and a receiver method for
destination (geodesic on geographic CRSs, planar otherwise):

- [`gm.bearing(a, b)`][gometry.bearing] — initial azimuth in degrees.
- [`gm.distance(a, b, path='rhumb')`][gometry.distance] — constant-bearing
  distance in meters between geographic points (no `unit=` override).
- [`pt.destination(bearing, distance)`][gometry.Point.destination] — arrival
  point along `bearing` degrees (supports `path='rhumb'` or `unit=`).
- [`gm.point_between(a, b, distance, *, normalized=False)`][gometry.point_between]
  — point partway along the route.

```python exec="on" source="block" result="text"
import gometry as gm

start = gm.Point(2.3522, 48.8566, crs=4326)
print("arrival:", start.destination(45.0, 100_000.0).to_wkt(precision=4))
print(
    "rhumb km:",
    round(gm.distance(gm.Point(-73.8, 40.6, crs=4326), gm.Point(-0.5, 51.6, crs=4326), path="rhumb") / 1000),
)
```

### Shape distances, nearest witnesses, and Hausdorff

[`nearest_points`][gometry.nearest_points] and
[`shortest_line`][gometry.shortest_line] find the closest witnesses on closed
supports (including filled polygon interiors; witnesses may lie on edge
interiors). On geographic CRSs, `shortest_line` connects witnesses with a
chart-edge line whose chart-edge length can exceed their geodesic separation;
compare using the same `unit=`. Empty operands return `inf` for
`distance`/`hausdorff_distance`/`frechet_distance` and typed empty geometries
for `nearest_points`/`shortest_line`.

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

Planar [`hausdorff_distance`][gometry.hausdorff_distance] handles filled polygon
interiors and certifies a default `1e-9` relative bound (or an explicit absolute
`max_error` in output units). Continuous geographic Hausdorff supports points
and linework only and rejects `max_error`; filled polygons raise `CRSError` (use
`.boundary()`, `unit='planar'`, or a projected CRS). For exact geodesic and
search tolerances, see
[Engine and concurrency](../about/internals.md#ellipsoidal-geodesic-domain-and-search-tolerances).

### Projected CRS and `estimate_local_crs()`

Projected CRSs use planar math in their **native linear units** (feet stay feet,
meters stay meters; pass `unit='meters'` for SI). Projection distortion directly
affects planar measures — Web Mercator (`EPSG:3857`) more than doubles area at
48°N, whereas a local UTM zone stays within 0.1% of the ellipsoidal value:

```python exec="on" source="block" result="text"
import gometry as gm

city = gm.box(2, 48, 3, 49, crs=4326)
print(f"ellipsoidal:  {city.area / 1e6:.0f} km²")
print(f"Web Mercator: {city.to_crs(3857).area / 1e6:.0f} km²")
print(f"UTM 31N:      {city.to_crs(32631).area / 1e6:.0f} km²")
```

Call [`estimate_local_crs()`][gometry.Geometry.estimate_local_crs] on a geometry
or array to select a datum-aware UTM/UPS or local conformal CRS whose estimated
linear scale error stays within **0.1%** over the full extent:

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.box(2.30, 48.84, 2.39, 48.89, crs=4326)
local = area.estimate_local_crs()
projected = area.to_crs(local)
print("local CRS:", local.to_authority(), "| 500 m buffer m²:", round(projected.buffer(500).area))
```

```python exec="on" html="true"
from _figures import panels
import gometry as gm

print(panels(
    [
        (
            f'250 km buffer at {lat}°N (drawn in lon/lat)',
            {'anchor': gm.Point(3, lat, crs=4326), 'result': gm.Point(3, lat, crs=4326).buffer(250000)},
            f'At {lat} degrees north the same 250 kilometre buffer spans '
            f'{"as many degrees of longitude as of latitude" if lat == 0 else "far more degrees of longitude than of latitude"}.',
        )
        for lat in (0, 55)
    ],
    caption='The same metric radius covers more longitude further from the equator.',
    alt='Drawn in degrees, the equatorial buffer is round while the buffer at 55 degrees north is a wide ellipse.',
    aspect='raw',
    share_frame=False,
))
```

## Z, M, and coordinate epochs

[`to_crs`][gometry.Geometry.to_crs] transforms X/Y, transforms **Z** when the
selected PROJ pipeline consumes it (geocentric, vertical, or compound CRSs) and
carries Z unchanged through purely horizontal projections, and always carries
**M** unchanged. It never invents or silently drops Z or M.

Dynamic reference frames (ITRF, WGS 84 realizations) carry a decimal-year
**coordinate epoch** on [`geom.epoch`][gometry.Geometry.epoch], separate from Z
and M. An epoch requires a CRS (`epoch ⟹ crs`) and is admitted for CRSs based on
a dynamic datum or the WGS 84 ensemble (including derived CRSs such as
`EPSG:3857`). Clearing the CRS clears the epoch.

- [`with_epoch`][gometry.Geometry.with_epoch] assigns or clears (`None`) the
  epoch; overwriting a present epoch requires `overwrite=True`.
- [`to_crs(..., epoch=...)`][gometry.Geometry.to_crs] reads the source epoch
  from the geometry and sets the output epoch. When omitted, the source epoch is
  kept if the target CRS admits epochs and cleared on static CRSs.

```python exec="on" source="block" result="text"
import gometry as gm

observed = gm.Point(21.0, 52.0, z=100.0, crs=4979, epoch=2010.0)
print("to geocentric (explicit epoch):", observed.to_crs(4978, epoch=2020.0).epoch)
print("to ITRF2014 (dynamic):", observed.to_crs(9000).epoch)
print("to Poland CS92 (static):", observed.to_crs(2180).epoch)
```

## `CRS` introspection and standards export

[`geom.crs`][gometry.Geometry.crs] returns a [`CRS`][gometry.CRS] object whose
[`definition`][gometry.CRS.definition] retains the normalized input text.
`CRS == CRS` compares stored definitions structurally; use
[`CRS.same_as(..., mode="ignore_axis_order")`][gometry.CRS.same_as] for
operational equivalence. Even when a CRS's native `axis_order` is latitude-first
(such as `EPSG:4326`), gometry's geometry and transform APIs are always `(x, y)`
(longitude, latitude).

```python exec="on" source="block" result="text"
import gometry as gm

c = gm.CRS(4326)
print(c.name, "| kind:", c.kind, "| native axis_order:", c.axis_order)
print("WKT:", c.to_wkt()[:55], "...")
print("PROJJSON type:", c.to_projjson(as_dict=True)["type"])
```

Export definitions with [`to_wkt`][gometry.CRS.to_wkt],
[`to_proj`][gometry.CRS.to_proj], and [`to_projjson`][gometry.CRS.to_projjson]
(`as_dict=True` for a mapping). Inspect raw PROJ metadata with
[`CRS.info`][gometry.CRS.info] and query the bundled PROJ registry with
[`gm.crs_catalog`][gometry.crs_catalog].

## Raw coordinate transforms

Transform bare coordinate sequences without constructing geometries using
[`gm.crs_transform`][gometry.crs_transform],
[`gm.crs_transform_bounds`][gometry.crs_transform_bounds], and
[`gm.crs_apply`][gometry.crs_apply]. Inputs are always X/Y; scalars return
tuples and sequences return read-only `float64` NumPy columns. Optional `z=` and
`t=` support 3D/4D pipelines (`t` selects time-dependent operations without
being returned).

```python exec="on" source="block" result="text"
import gometry as gm

x, y = gm.crs_transform(4326, 3857, 21.0, 52.0)
xs, ys = gm.crs_transform(4326, 3857, [21.0, 22.0], [52.0, 53.0])
print("scalar:", round(x), round(y), "| bulk x:", [round(v) for v in xs])
print("bounds:", [round(v) for v in gm.crs_transform_bounds(4326, 3857, (20.0, 51.0, 22.0, 53.0))])
```

By default, `crs_transform_bounds` treats geographic longitudes periodically
(`west > east` crosses the antimeridian); pass `force_over=True` for literal
numeric bounds.

## Transformation resources

Wheels bundle [PROJ](https://proj.org/), its CRS database, and default grids;
gometry never downloads grids at runtime. Add local grid directories with
[`gm.crs_configure(search_paths=...)`][gometry.crs_configure] (calling it with
no arguments reads the current configuration; passing `None` resets a setting).
Search paths are advisory: if a named grid is absent there, PROJ may also check
its bare filename in the current working directory.

When the highest-ranked operation's grid is unavailable, `to_crs`,
`crs_transform`, and `crs_transform_bounds` fall back to PROJ's best available
pipeline and emit [`AccuracyWarning`][gometry.AccuracyWarning] naming the
missing grid. Pass `only_best=True` to raise
[`TransformError`][gometry.TransformError] instead. Inspect candidate pipelines
and grid availability with [`CRS.operations`][gometry.CRS.operations],
[`gm.crs_grid`][gometry.crs_grid], [`gm.crs_engine`][gometry.crs_engine], and
[`gm.crs_cache_info`][gometry.crs_cache_info].

---
description: Validate and repair geometries in gometry, enforce CRS and axis contracts, and clean repeated vertices or coordinate precision.
---

# Validation & repair

## Structural vs. topological validity

Constructors and parsers ([`from_wkt`][gometry.from_wkt],
[`from_wkb`][gometry.from_wkb], [`from_geojson`][gometry.from_geojson]) reject
**structurally** malformed input eagerly (non-finite coordinates, rings with
fewer than three distinct corners) with
[`InvalidGeometryError`][gometry.InvalidGeometryError], but do **not** run full
OGC topological validity. A self-crossing "bowtie" polygon therefore constructs
as an invalid geometry that you inspect with [`validate()`][gometry.Geometry.validate]
and repair with [`make_valid()`][gometry.Geometry.make_valid].

Redundant consecutive vertices (when a line still has ≥2 distinct XY positions
or a ring ≥3) and clockwise shells remain valid. A nonempty line whose vertices
all share one XY position is invalid (`line_collapsed`); `make_valid()` converts
it to a `Point`.

## Validating geometries

[`geom.is_valid`][gometry.Geometry.is_valid] returns a `bool` (or `bool_` array
on [`GeometryArray`][gometry.GeometryArray]).
[`geom.validate()`][gometry.Geometry.validate] returns a truthy/falsy
[`ValidationReport`][gometry.ValidationReport] without raising, exposing
`.is_valid`, `.code`, `.reason`, `.detail`, `.location` (`(x, y)` witness), and
`.path` (e.g. `'$.shell'`), all `None` when valid.

Geographic validity uses the CRS-native periodic longitude and pole frame:
antimeridian chart cuts with interiors on opposite sides are valid, same-side
overlaps are invalid, out-of-range latitudes report `latitude_out_of_range`, and
equator-straddling full-turn rings report `ambiguous_full_turn_ring`. For
geographic topology issues, `.location` selects a canonical coordinate of the
contact point or overlap deterministically by minimum latitude then longitude.
[`is_simple`][gometry.Geometry.is_simple], [`is_ring`][gometry.Geometry.is_ring],
[`self_intersections`][gometry.Geometry.self_intersections], and
[`require`][gometry.require] share the same frame.

```python exec="on" source="block" result="text"
import gometry as gm

bowtie = gm.Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])
report = bowtie.validate()
print("bowtie:", report.is_valid, report.code, report.location, report.path)

bad_lat = gm.Polygon([(0, 0), (10, 0), (10, 100), (0, 0)], crs=4326)
lat_report = bad_lat.validate()
print("bad lat:", lat_report.code, lat_report.location)
```

## Repairing with `make_valid`

[`make_valid(method=...)`][gometry.Geometry.make_valid] returns a valid geometry
(reusing already-valid input as-is, preserving Z/M, and raising
`InvalidGeometryError` if out-of-domain coordinates cannot be reconstructed):

| `method` | Strategy |
| --- | --- |
| `'linework'` (default) | Re-nodes boundary linework and rebuilds with even-odd parity (doubly-covered overlaps cancel) |
| `'structure'` | Rebuilds valid polygonal areas by unioning enclosed regions |

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

overlap = gm.from_wkt(
    "MULTIPOLYGON (((0 0, 4 0, 4 4, 0 4, 0 0)), ((2 2, 6 2, 6 6, 2 6, 2 2)))"
)
print("linework area:", overlap.make_valid().area)
print("structure area:", overlap.make_valid(method="structure").area)

collapsed = gm.from_wkt("LINESTRING (2 3, 2 3)")
print("collapsed line →", collapsed.make_valid().to_wkt())
```

```python exec="on" html="true"
from _figures import before_after, with_vertices
import gometry as gm

bowtie = gm.Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])
print(before_after(
    with_vertices(bowtie), with_vertices(bowtie.make_valid()),
    before_caption="invalid bowtie", after_caption="repaired pieces",
    before_alt="The bowtie polygon self-intersects at the center.",
    after_alt="make_valid splits the self-crossing bowtie into valid polygonal pieces.",
))
```

On valid geographic seam crossings, `make_valid` checks validity first and keeps
original coordinates intact; invalid crossings are repaired from the seam-split
topology.

## Enforcing contracts at the boundary

[`gm.require(obj, *, crs=None, axes=None)`][gometry.require] validates OGC
topology plus optional frame and dimension contracts in one call without moving
coordinates. When `crs=` is supplied, it stamps CRS-free input, relabels
operationally equivalent spellings (such as `OGC:CRS84` → `EPSG:4326`), and
raises [`CRSMismatchError`][gometry.CRSMismatchError] on genuine frame conflicts
(or [`ParseError`][gometry.ParseError] for conflicting legacy GeoJSON CRS).
Invalid geometry or mismatched `axes=` raises `InvalidGeometryError`.

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.require("POLYGON ((2 48, 3 48, 3 49, 2 49, 2 48))", crs=4326, axes="XY")
print("validated:", area.crs, area.coordinate_axes, "area km²:", round(area.area / 1e6, 1))
```

## Coordinate cleanup

Choose the cleaner that matches what you need to change:

| Goal | Operation | Validity guarantee |
| --- | --- | --- |
| Round coordinates to `precision` decimal places (ties-to-even; negative rounds to tens/hundreds) | [`quantize(precision)`][gometry.Geometry.quantize] | Does **not** repair; can introduce invalidity on tight shapes |
| Snap coordinates to a fixed lattice (`grid_size`, `origin`) | [`snap_to_grid(grid_size)`][gometry.Geometry.snap_to_grid] | Collapsed parts become empty; output may be non-simple |
| Snap to a fixed lattice and guarantee validity | `snap_to_grid(grid_size, repair=True)` | Valid fixpoint (snap → repair → re-snap); geometry kind may change |
| Drop consecutive duplicate (or within-`tolerance`) vertices | [`remove_repeated_points(tolerance=0.0)`][gometry.Geometry.remove_repeated_points] | Preserves kind |
| Reduce vertex count while preserving shape | [`simplify(tolerance)`][gometry.Geometry.simplify] | `preserve_topology=True` default (see [Constructive](constructive.md#simplify-and-offset)) |
| Extract distinct vertices | [`unique_points()`][gometry.Geometry.unique_points] | Returns `MultiPoint` (or `GeometryCollection` when axes differ) |
| Canonicalize vertex order and RFC 7946 ring winding | [`normalize()`][gometry.Geometry.normalize] / [`orient_polygons()`][gometry.Geometry.orient_polygons] | Preserves validity |

```python exec="on" source="block" result="text"
import gometry as gm

noisy = gm.LineString([(0, 0), (0, 0), (1.11119, 2.22229), (3.33339, 4.44449)])
print("cleaned:", noisy.remove_repeated_points().quantize(2).to_wkt())
```

### Ingest pipeline pattern

```python exec="on" source="block" result="text"
import gometry as gm

def ingest(payload: str) -> gm.Geometry:
    geom = gm.from_wkt(payload, crs=4326).remove_repeated_points()
    if not geom.is_valid:
        geom = geom.make_valid()
    return gm.require(geom, crs=4326, axes="XY")

out = ingest("POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))")
print(out.geometry_type, "| valid:", out.is_valid)
```

For untrusted payloads and resource limits, see
[Security & untrusted input](../about/security.md). For antimeridian crossing
rules, see [Geographic topology & antimeridian](geographic.md#crossing-the-antimeridian).

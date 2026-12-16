---
description: Validate and repair gometry geometries, enforce CRS and axes contracts, and remove repeated points or excess coordinate precision.
---

# Validation & repair

Diagnose invalid shapes with [`validate()`][gometry.Geometry.validate], repair
them with [`make_valid()`][gometry.Geometry.make_valid], and enforce CRS and
coordinate dimension requirements with [`require()`][gometry.require]. Use
[`quantize()`][gometry.Geometry.quantize] to reduce precision or
[`remove_repeated_points()`][gometry.Geometry.remove_repeated_points] to clean
consecutive duplicate coordinates.

## Construction validates structure, not topology

Constructors reject *structurally* malformed input immediately. Non-finite
coordinates and rings with too few vertices have no valid interpretation and
raise [`InvalidGeometryError`][gometry.InvalidGeometryError]:

```python exec="on" source="block" result="text"
import gometry as gm

for ring in ([(0, 0), (1, 0)], [(0, 0), (1, 0), (float("nan"), 1)]):
    try:
        gm.Polygon(ring)
    except gm.InvalidGeometryError as e:
        print("rejected:", e)

```

What constructors do **not** do is enforce [OGC](https://www.ogc.org/standard/sfa/) *topological* validity. A ring
that closes cleanly but self-intersects — a "bowtie" — is a well-formed
*structure* with an ill-formed *shape*, so it is accepted as an **invalid
geometry** rather than rejected:

```python exec="on" source="block" result="text"
import gometry as gm

bowtie = gm.Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])
print("built:", bowtie.geometry_type, "| valid:", bowtie.validate().is_valid)

```

Constructors and parsers can admit structurally valid but topologically invalid
geometry. Foreign data can arrive through [`gm.from_wkt`][gometry.from_wkt],
[`gm.from_wkb`][gometry.from_wkb], or [`gm.from_geojson`][gometry.from_geojson].
Either way, you **detect** invalidity with
[`validate()`][gometry.Geometry.validate] and **fix** it with [`make_valid()`][gometry.Geometry.make_valid].

Cosmetic noise that does *not* change the shape is, by contrast, **valid**: a
repeated consecutive vertex does not itself invalidate a line with at least two
distinct XY positions or a ring with at least three; a clockwise shell is also
valid because ring orientation does not affect validity. A nonempty line whose
coordinates all share one XY position is invalid;
[`make_valid()`][gometry.Geometry.make_valid] converts it to a Point.
[`remove_repeated_points`][gometry.Geometry.remove_repeated_points] and
[`orient_polygons`][gometry.Geometry.orient_polygons] can canonicalize valid
redundancy when required.

## Diagnosing: `is_valid` and `validate`

The [`Geometry.is_valid`][gometry.Geometry.is_valid] property returns a plain
`bool`; vectorized code uses the [`GeometryArray.is_valid`][gometry.GeometryArray.is_valid] mask.
`validate` returns a
[`ValidationReport`][gometry.ValidationReport] without raising. The report
supports branching on validity, logging diagnostics, and repairing only bad records
([`GeometryArray.validate()`][gometry.GeometryArray.validate] yields one report per element).

```python exec="on" source="block" result="text"
import gometry as gm

bowtie = gm.Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])

try:
    gm.require(bowtie)
except gm.InvalidGeometryError as e:
    print("invalid:", e)

report = (gm.box(0, 0, 1, 1)).validate()
print("valid box →", report.is_valid)

```

The returned `ValidationReport` exposes [`.is_valid`][gometry.ValidationReport.is_valid],
[`.reason`][gometry.ValidationReport.reason] (a human-readable message that names the actual fault — e.g. a
self-intersection in the exterior ring), [`.location`][gometry.ValidationReport.location] (the `(x, y)` coordinate of
the first problem), [`.path`][gometry.ValidationReport.path] (a structural path to it, e.g. `'$.shell'`),
and the stable [`.code`][gometry.ValidationReport.code] and human-readable
[`.detail`][gometry.ValidationReport.detail] fields. For
an OGC-valid geometry `.reason`, `.location`, `.path`, `.code`, and `.detail`
are all `None`; they carry detail when topology validation finds a problem.

Chart validity recognizes longitude aliases, the antimeridian, and poles,
including pole-enclosing shells and holes. Shared seam edges with polygon
interiors on opposite sides are chart cuts; overlapping interiors on the same
side remain invalid. Spherical validity follows great-circle support and has no
longitude seam. Planar validity uses literal coordinates, even with a geographic
CRS.

Chart and Spherical validity also check the geographic coordinate domain:
an out-of-range latitude reports `latitude_out_of_range`. `is_valid` returns
`False` without raising, and `GeometryArray.is_valid` writes `False` for the
affected row. `validate` reports the issue without raising. Selected polygon
interiors do not depend on choosing a pole from the latitude range. Planar
validity treats the same coordinates literally.

Physical operations on geographic coordinates still raise
`InvalidGeometryError` for unsupported coordinates. `make_valid` raises the same
exception when it cannot reconstruct an out-of-domain coordinate.

For quotient-topology issues, the witness is a canonical coordinate of the
issue's contact set, chosen deterministically by minimum latitude then longitude.

The same coordinates in Planar Space, without a CRS or with a geographic CRS,
remain literal planar coordinates. A Chart Space supplies the CRS-native
periodic longitude seam and pole identity; Spherical Space identifies physical
poles without a longitude seam.

`is_valid`, [`is_simple`][gometry.Geometry.is_simple], [`is_ring`][gometry.Geometry.is_ring], `validate`, [`require`][gometry.require], and
[`self_intersections`][gometry.Geometry.self_intersections] all use the same
geographic frame. `make_valid` validates the quotient result before returning it,
and [`snap_to_grid(..., repair=True)`][gometry.Geometry.snap_to_grid] checks
each snapped result in that same frame.

In Chart Space, the report identifies both the ring and the vertex whose
latitude is outside the CRS domain:

```python exec="on" source="block" result="text"
import gometry as gm

chart = gm.Space(crs=4326, model="chart")
polygon = gm.Polygon([(0, 0), (10, 0), (10, 100), (0, 0)], space=chart)
report = polygon.validate()
assert report.code == "latitude_out_of_range"
print(report.code, report.path, report.location)
print("valid:", polygon.is_valid)

```

!!! note "Validation reports and boundary errors"
    `validate()` returns a report without raising. `require()` raises the
    matching domain exception when its validity, CRS, or axes contract fails.
    `is_simple` and `is_ring` answer narrower topological questions; neither is
    a general structural check or a replacement for polygon validity.

## Repair with `make_valid` { #fixing-repair }

When repair succeeds, it returns a valid geometry; it can refuse input it
cannot reconstruct. For polygons, `method` determines how to fill **each
ring separately**:

| `method` | Strategy |
|----------|----------|
| `'linework'` (default) | Fill regions where the ring winds an odd number of times. |
| `'structure'` | Fill regions where the ring's net winding is nonzero. |

Both methods subtract the holes from each polygon's shell, then take the
union of the repaired `MultiPolygon` members. A hole inside another hole
doesn't restore an island. A shell inside another member's filled area
doesn't cut a hole.

The bowtie repairs into a valid geometry:

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

bowtie = gm.Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])

fixed = bowtie.make_valid()
print(fixed.geometry_type, "valid:", fixed.validate().is_valid)

fixed_struct = bowtie.make_valid(method="structure")
print(fixed_struct.geometry_type, "valid:", fixed_struct.validate().is_valid)

```

```python exec="on" html="true"
from _figures import before_after, with_vertices
import gometry as gm

bowtie = gm.Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])
print(before_after(with_vertices(bowtie), with_vertices(bowtie.make_valid()),
                   before_caption="invalid parcel", after_caption="repaired parcel pieces",
                   before_alt="The parcel boundary crosses itself at the center, making the bowtie polygon invalid.",
                   after_alt="Repair splits the self-crossing bowtie into valid polygonal pieces."))

```

Consider a square traced twice in the same direction. As a **single ring**,
it has winding number two inside: `linework` returns an empty polygon and
`structure` keeps the square. As **two polygon members**, each ring winds
once and both methods keep the square:

```python exec="on" source="block" result="text"
import gometry as gm

twice = gm.from_wkt("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0, 4 0, 4 4, 0 4, 0 0))")
square = "((0 0, 4 0, 4 4, 0 4, 0 0))"
members = gm.from_wkt(f"MULTIPOLYGON ({square}, {square})")
for shape in (twice, members):
    print(shape.geometry_type, shape.make_valid().area,
          shape.make_valid(method="structure").area)

```

A collapsed line repairs to its first coordinate as a Point. Collapsed
MultiLineString members become Point or MultiPoint values; surviving linework
is retained alongside them in a GeometryCollection:

```python exec="on" source="block" result="text"
import gometry as gm

collapsed = gm.from_wkt("LINESTRING (2 3, 2 3)")
print(collapsed.is_valid, collapsed.validate().code, collapsed.make_valid().to_wkt())

mixed = gm.from_wkt("MULTILINESTRING ((0 0, 0 0), (1 1, 2 2))")
print(mixed.make_valid().to_wkt())

```

Already-valid input is returned as-is after the validation check on every surface:
`geom.make_valid()` and `array.make_valid()` reuse valid rows. Z/M ordinates are carried
through the rebuild.

For a Chart periodic-seam crossing, the validity check runs before any
rebuild. A valid input therefore keeps its original coordinates exactly; an
invalid crossing is repaired from the seam-split topology. The same
rule powers `snap_to_grid(..., repair=True)`.

`make_valid` can split, merge, or drop parts to reach validity. Choose the method
whose fill rule matches your data. If you need to reproduce a repair from
another library, repair there before converting: the same method name need
not imply the same treatment of nested shells.

## Enforcing contracts at the boundary

Beyond OGC validity, a boundary can require a CRS, valid topology, or a
particular dimensionality.
`gm.require` is the single boundary API: it accepts an
existing geometry or an external geometry-like object, returns the geometry
with its coordinate values unchanged on success, and raises the matching
specific exception otherwise.

For native geometries and features, `crs=` **checks** the existing label.
Equivalent spellings are accepted without changing the source. A missing or
conflicting CRS raises [`CRSMismatchError`][gometry.CRSMismatchError]. To
assign a frame you know is correct, use `with_space` explicitly.

For raw input, `crs=` can supply a missing label. A Python mapping or
`__geo_interface__` provider supplies [literal coordinates](../ecosystem/text-formats.md#__geo_interface__);
serialized GeoJSON supplies WGS 84 longitude and latitude and defaults to
CRS84. That affects units: a line along the equator from 0° to 1° has
`.length` about 111,319 meters when read with `gm.require(geojson_text)`.
Use `gm.require(geojson_text, space=gm.Space())` for an explicitly
unreferenced result (length 1 in coordinate units).

In a nullable iterable a Feature with `geometry=None` retains its
position and any declared frame. A feature mapping without a `geometry` key
is malformed.

Pass `space=` to check the **whole** interpretation. For example,
`crs=4326` accepts a point with a coordinate epoch, but `space=gm.Space(crs=4326)`
requires a Planar point with no epoch. When a CRS or epoch check fails,
`CRSMismatchError.left` is the required value and `.right` is what the input
carried. For a conflict in an iterable, `.row` counts from zero, including
missing rows.

The `crs=` parameter uses the `CrsInput` contract documented by
[`CRS`][gometry.CRS]. Accepted forms include an EPSG integer, an authority,
WKT, or PROJ string, an `(authority, code)` pair, a PROJJSON or CF mapping,
and an object exposing `to_wkt()`, such as `gometry.CRS` or `pyproj.CRS`.
Conflicting legacy CRS metadata in GeoJSON raises [`ParseError`][gometry.ParseError];
native geometries and EWKT/EWKB embedded SRIDs raise
[`CRSMismatchError`][gometry.CRSMismatchError].

`InvalidGeometryError` remains the exception for invalid geometry or mismatched
axes.

```python exec="on" source="block" result="text"
import gometry as gm

def ellipsoidal_area_km2(poly):
    poly = gm.require(poly, crs=4326)
    return poly.area / 1e6

ok = gm.box(2, 48, 3, 49, space=gm.Space(crs=4326, model='chart'))
print(f"{ellipsoidal_area_km2(ok):.1f} km²")

try:
    ellipsoidal_area_km2(gm.box(2, 48, 3, 49))
except gm.CRSMismatchError as e:
    print("rejected:", e)

```

The optional `crs=` and `axes=` keywords add frame and storage contracts to
that same validation call:

```python exec="on" source="block" result="text"
import gometry as gm

raw = "POLYGON ((2 48, 3 48, 3 49, 2 49, 2 48))"
area = gm.require(raw, crs=4326, axes="XY")
print("meets contract:", area.crs == gm.CRS(4326), area.coordinate_axes)

```

Use `axes='XY'` when your storage accepts only 2D geometry.

## Cleaning: `quantize` and `remove_repeated_points`

Floating-point coordinates can carry more digits than the data requires, affecting
snapping and overlay results. Two targeted cleaners handle common coordinate noise
without a full repair.

[`geom.quantize(precision)`][gometry.Geometry.quantize] rounds every coordinate to `precision` decimal
places. It gives coordinates from different sources a common precision for
overlay, equality, deduplication, and interchange.
Negative precision rounds to tens (`-1`), hundreds (`-2`), and larger decimal
steps. All present X/Y/Z/M ordinates use ties-to-even rounding, as with Python's
`round`; tiny coordinates can use more than 15 decimal places. WKT and WKB
Use `geom.quantize(precision)` before serialization when rounded coordinates are
required, for example `geom.quantize(3).to_wkb()`. WKB and WKT writers preserve
the coordinates they receive.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm
noisy = gm.LineString([(1.11119, 2.22229), (3.33339, 4.44449)])
print((noisy.quantize(2)).to_wkt())

```

```python exec="on" html="true"
from _figures import before_after, with_vertices
import gometry as gm
noisy = gm.LineString([(0, 0), (1.111, 2.222), (3.333, 4.444)])
cleaned = (noisy.remove_repeated_points()).quantize(2)
print(before_after(
    with_vertices(noisy), with_vertices(cleaned),
    before_caption="survey track coordinates", after_caption="coordinates rounded to 2 decimals",
    before_alt="The CRS-free survey track contains vertices with three decimal places.",
    after_alt="Quantization moves each track vertex to two-decimal coordinates without removing vertices.",
))

```

[`remove_repeated_points`][gometry.Geometry.remove_repeated_points] compares each
candidate with the last retained vertex, then checks the complete original span
against the proposed shortcut. A positive tolerance can thin oversampled tracks
while retaining spans that fail the shortcut check. Geographic CRSs use physical
meters, including Planar values; `metric='cartesian'` selects coordinate-plane proximity on Planar
values. Zero uses model-position identity. Longitude laps, half-turn provenance
and necessary pole-departure records survive, and retained vertices keep their
source Z/M.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm
dup = gm.LineString([(0, 0), (0, 0), (1, 1), (1, 1), (2, 2)])
print(dup.remove_repeated_points().to_wkt())

```

```python exec="on" html="true"
from _figures import before_after, with_vertices
import gometry as gm

dup = gm.LineString([(0, 0), (0, 0), (1, 1), (1, 1), (2, 2)])
cleaned = dup.remove_repeated_points()
print(before_after(with_vertices(dup), with_vertices(cleaned),
                   before_caption="track with repeated vertices", after_caption="consecutive repeats removed",
                   before_alt="The five-coordinate track repeats its first and middle positions consecutively.",
                   after_alt="Removing consecutive repeats leaves the same line path represented by three distinct vertices."))

```

The related tools [`snap`][gometry.snap] and [`normalize`][gometry.Geometry.normalize] handle the other common sources of
geometric noise (near-misses that should coincide, and non-canonical vertex
order / ring orientation).

### Removing empty parts

If a coordinate edit collapses a multipart member to `EMPTY`, the empty slot
remains in the result. Call [`remove_empty_parts()`][gometry.Geometry.remove_empty_parts]
explicitly when those slots are not needed, for example before writing strict
GeoJSON. It prunes empty members from multi-geometries and geometry collections
recursively. Retained members keep their order and coordinates, with no
tolerance or validity repair; a small but nonempty polygon is not removed.

```python exec="on" source="block" result="text"
import gometry as gm

geometry = gm.from_wkt("MULTIPOLYGON (EMPTY, ((0 0, 1 0, 0 1, 0 0)))")
print(geometry.remove_empty_parts().to_wkt())
```

The result keeps its Space and container type, even if only one member remains.
If all members are removed, the result is a typed empty in the original axes.
For a nonempty mixed-axis collection, aggregate axes may change if only removed
members declared them; retained coordinates never lose Z or M. On a
[`GeometryArray`][gometry.GeometryArray.remove_empty_parts], cleanup is per row
and leaves missing rows in place. Nonempty SQL/MM curves and surfaces are not
supported by this operation. Use WKT or WKB if the empty members must round-trip.

!!! tip "Precision workflow before overlay"
    Overlay operations are sensitive to near-coincident vertices. An explicit
    `quantize` / `snap_to_grid` pass can help sources align — but it can also
    *create* invalidity on tight geometries (see [choosing](index.md)). Prefer
    a precision workflow followed by `validate` / `make_valid` rather than
    treating quantize as a universal sliver cure — see
    [constructive operations](constructive.md#dissolving-many-geometries-union_all).

## A typical ingest pipeline

An ingest pipeline can combine a dimension contract, validity checking, and
repair:

```python exec="on" source="block" result="text"
import gometry as gm

def ingest(payload):
    try:
        geom = gm.from_wkt(payload, crs=4326)
    except gm.ParseError:
        raise
    geom = geom.remove_repeated_points()
    if not geom.is_valid:
        geom = geom.make_valid()
    return gm.require(geom, crs=4326, axes="XY")

result = ingest("POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))")
print(result.geometry_type, "valid:", result.validate().is_valid)

```

Parse failures ([`ParseError`][gometry.ParseError]) stay separate from geometric invalidity
(`InvalidGeometryError` / repair). The detect → repair → assert flow keeps invalid
geometry from ever reaching your [predicates](predicates.md),
[overlays](constructive.md), or [measurements](crs.md), where it would otherwise
produce unexpected answers. See [Security](../about/security.md) for parsing
and resource limits.

Crossing a Chart longitude seam (±180° for EPSG:4326) does not itself make
geometry invalid. gometry's Chart topology operations handle the crossing;
see [Crossing the antimeridian](geographic.md#crossing-the-antimeridian) for when
to convert to a Planar Space when a coordinate-plane representation is needed.

## See also

- [Predicates](predicates.md) — robust boundary semantics on validated input.
- [Geometry](geometry.md) — the Z/M ordinate model and storage contracts.
- [CRS, units & measurement](crs.md) — coordinate transforms and measurement metrics.
- [Security](../about/security.md) — untrusted formats and resource limits.
- [API: Geometry.validate][gometry.Geometry.validate] ·
  [Geometry.make_valid][gometry.Geometry.make_valid] · [require][gometry.require]

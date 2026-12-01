---
description: Constructive geometry in gometry — buffers, overlays, polygonal coverages, simplify, offset curves, snap, segmentize, hulls, circles, and tessellations.
---

# Constructive operations

Constructive operations derive new geometries while preserving the input CRS and
coordinate epoch. Overlays require matching frames and run coordinate-plane X/Y
topology (with geographic period/seam/pole resolution; see
[Geographic topology & antimeridian](geographic.md)). Metric operations such as
[`buffer`][gometry.Geometry.buffer] and
[`offset_curve`][gometry.Geometry.offset_curve] accept CRS-natural distances and
use a bounded local projection on geographic inputs.

## Buffer

[`buffer`][gometry.Geometry.buffer] expands (positive distance) or erodes
(negative distance) a geometry into a [`Polygon`][gometry.Polygon] or
[`MultiPolygon`][gometry.MultiPolygon]. Negative buffers on multipart areal
input first normalize the full areal union so touching or overlapping parts
erode as one region. Buffer output is always 2D XY.

| Parameter | Effect (see [`buffer` reference][gometry.Geometry.buffer] for defaults) |
| --- | --- |
| `quadrant_segments` | Straight segments per quarter-circle on round joins and caps. |
| `cap_style` | Open-line endpoint shape (`'round'`, `'flat'`, `'square'`); ignored for points, closed lines, and sided buffers (always flat). |
| `join_style` | Exterior corner style (`'round'`, `'miter'`, `'bevel'`), including 180° reversals. |
| `miter_limit` | Maximum miter reach in multiples of `distance` when `join_style='miter'`. |
| `side` | Lineal buffer side: `'both'`, `'left'`, or `'right'` (requires `distance >= 0`). |

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

line = gm.LineString([(0, 0), (5, 0)])
print("round cap:", round(line.buffer(1.0, cap_style="round").area, 3))
print("flat cap:", round(line.buffer(1.0, cap_style="flat", join_style="miter").area, 3))
```

```python exec="on" html="true"
from _figures import panels
import gometry as gm

line = gm.LineString([(0, 0), (5, 0)])
print(panels([
    (caption, {'source': line, 'result': line.buffer(1.0, **kwargs)}, alt)
    for caption, kwargs, alt in [
        ('cap_style="round"', {"cap_style": "round"}, "The buffer extends past each endpoint with a semicircular cap."),
        ('cap_style="flat"', {"cap_style": "flat", "join_style": "miter"}, "The buffer stops perpendicular to the line at each endpoint."),
    ]
]))
```

### Geographic local-frame approximation

On a geographic CRS, `buffer` and `offset_curve` are **local-projection
approximations**, not exact ellipsoidal offsets. gometry selects one bounded
local projection (matching [`estimate_local_crs()`][gometry.Geometry.estimate_local_crs]'s
0.1% linear-scale-error limit over both input and output), refines stored
source-chart edges whose projected curves deviate beyond `1e-4 × min(extent, abs(distance))`
(or `1e-4 × extent` for distance-free local-frame ops), runs the planar kernel
in meters, and projects back. This input-refinement check is separate from
`quadrant_segments` arc resolution and does not certify end-to-end ellipsoidal
offset error (or endpoint displacement on sided buffers/open offsets). For
continent-scale extents or strict accuracy budgets, reproject to a chosen CRS
first; call [`split_antimeridian()`][gometry.Geometry.split_antimeridian] first
on seam-crossing inputs.

## Overlay (set operations)

| Operation | Operator | Meaning |
| --- | --- | --- |
| [`intersection`][gometry.intersection] | `a & b` | Shared region (`left ∩ right`) |
| [`union`][gometry.union] | <code>a \| b</code> | Combined region (`left ∪ right`) |
| [`difference`][gometry.difference] | `a - b` | `left` minus `right` |
| [`symmetric_difference`][gometry.symmetric_difference] | `a ^ b` | Present in exactly one operand |

Operators and free functions have identical broadcasting, CRS-matching, and Z/M
rules. `intersection` preserves lower-dimensional contact (shared borders return
`LineString`; corner touches return `Point`), so `intersects(a, b)` is true if
and only if `intersection(a, b)` is non-empty. Clipping to a rectangle uses
`gm.intersection(geom, gm.box(..., crs=geom.crs, epoch=geom.epoch))`.

```python exec="on" source="block" result="text"
import gometry as gm

a, b = gm.box(0, 0, 2, 2), gm.box(1, 1, 3, 3)
print("a & b:", (a & b).to_wkt(), "| a - b area:", (a - b).area)

cap = gm.Polygon([(-180, 5), (-90, 5), (0, 5), (90, 5), (180, 5), (-180, 5)], crs=4326)
merged = gm.union(cap, gm.box(-10, -20, 10, 10, crs=4326))
print("north pole:", gm.contains(merged, gm.Point(0, 85, crs=4326)),
      "| south pole:", gm.contains(merged, gm.Point(0, -85, crs=4326)))
```

When one operand is a point set and the other has higher dimension, `intersection`
returns covered points, `difference(points, other)` returns uncovered points,
and `union`/`symmetric_difference`/`difference(higher, points)` preserve the
higher-dimensional operand's stored coordinates, ring orientation, and Z/M
verbatim (call [`normalize()`][gometry.Geometry.normalize] if you want canonical
ordering).

### Overlay coordinates and failure modes

Overlay structure is decided in exact arithmetic. Stored input vertices never
move; constructed intersection nodes round to nearest binary64 (or adjacent
binary64 values within 1.5 ULPs when nearest rounding would alter incidence or
faces, never landing on a geographic seam or pole) and are verified before
publication. If no topology-preserving binary64 assignment fits, the call raises
[`RepresentabilityError`][gometry.RepresentabilityError] (`code == 'output_unrepresentable'`);
if a geographic overlay hits its work cap before certifying an assignment, it
raises [`ResourceLimitError`][gometry.ResourceLimitError] (`code == 'work_limit'`).
Re-overlaying rounded output is a fresh operation on those rounded coordinates.

### Dissolving many geometries: `union_all` and `dissolve`

[`gm.union_all`][gometry.union_all] (and `arr.union_all()`) dissolves a whole
collection in one construction without pairwise intermediate rounding. For
grouped aggregation, use [`arr.dissolve(by=groups)`][gometry.GeometryArray.dissolve].
`union_all([])` raises [`InvalidGeometryError`][gometry.InvalidGeometryError]
because an empty sequence carries no frame metadata.

```python exec="on" source="block" result="text"
import gometry as gm

tiles = [gm.box(i, 0, i + 1, 1) for i in range(5)]
print(gm.union_all(tiles).to_wkt())
```

## Polygonal coverages (`coverage_*`)

A **polygonal coverage** is a [`GeometryArray`][gometry.GeometryArray] of
polygons tiling a region without gaps or overlaps (parcels, administrative
boundaries) — distinct from DGGS cell covers (`h3_cover`, `s2_cover`, etc.),
which return [`CellArray`][gometry.CellArray] grid keys.

- [`gm.coverage_is_valid(values)`][gometry.coverage_is_valid] — verify that rows
  form a valid non-overlapping polygonal coverage.
- [`gm.coverage_invalid_edges(values)`][gometry.coverage_invalid_edges] — return
  the mismatched boundaries causing invalidity.
- [`gm.coverage_clean(values, overlap_rule=..., gap_width=..., grid_size=0.0)`][gometry.coverage_clean]
  — repair overlaps and gaps in a near-coverage (`grid_size=0.0` disables
  snapping by default).
- [`gm.coverage_simplify(values, tolerance)`][gometry.coverage_simplify] —
  simplify a valid coverage while keeping shared boundaries aligned.
- [`gm.coverage_union_all(values)`][gometry.coverage_union_all] — dissolve a
  valid coverage into one polygon/multipolygon.

All five work as both free functions (accepting any iterable) and
`GeometryArray` methods. On geographic inputs, `overlap_rule` rankings use
ellipsoidal area (`'max_area'`, `'min_area'`) or chart-edge length
(`'longest_border'`) in SI units, while `gap_width` stays in native angular
units.

```python exec="on" html="true"
from _figures import panels, with_vertices
import gometry as gm

input_rows = gm.GeometryArray([
    gm.box(0, 0, 2.1, 2),
    gm.box(2, 0, 4, 2),
])
invalid_edges = gm.coverage_invalid_edges(input_rows)
cleaned = gm.coverage_clean(input_rows, overlap_rule="longest_border")

print(panels(
    [
        ("two parcel rows", {'source': input_rows}, "The two input parcels overlap along a narrow strip instead of forming a valid coverage."),
        ("invalid shared edges", {'source': input_rows, 'result': invalid_edges}, "Diagnostic edges mark the mismatched parcel border around the overlap."),
        ("cleaned parcel coverage", {'source': input_rows, 'result': [item for row in cleaned for item in with_vertices(row)]}, "Coverage cleaning aligns the shared border and leaves two non-overlapping parcel rows."),
        ("coverage union", {'result': gm.coverage_union_all(cleaned)}, "The cleaned parcels dissolve into one continuous polygon with no overlap or gap."),
    ],
    labels={'source': 'input parcels', 'result': 'what the call returns'},
))
```

## Simplify and offset

[`simplify`][gometry.Geometry.simplify] supports `method='vw'` (default,
Visvalingam–Whyatt effective-area threshold `tolerance**2 / 2`) and
`method='dp'` (Douglas–Peucker perpendicular distance band), with
`preserve_topology=True` keeping valid polygonal components valid and simple
lineal components simple (checked per child in a `GeometryCollection`).
Tolerance uses CRS-natural units (`unit=` overrides). Geographic inputs convert
meter tolerances conservatively via the ellipsoid's maximum principal radius
with no local-frame extent limit, retaining original vertex X/Y/Z/M.

```python exec="on" html="true"
from _figures import panels, with_vertices
import gometry as gm
import numpy as np

xs = np.linspace(0, 10, 41)
ys = 0.8 * np.sin(xs * 1.2) + 0.18 * np.sin(xs * 7)
noisy = gm.LineString(list(zip(xs.tolist(), ys.tolist())))
panes = []
for tolerance in (0.0, 0.2, 0.6):
    simple = noisy.simplify(tolerance)
    panes.append((
        f"tolerance={tolerance} ({len(simple.coords)} vertices)",
        {'source': noisy, 'result': with_vertices(simple)},
        f"At tolerance {tolerance}, simplification retains {len(simple.coords)} vertices.",
    ))
print(panels(panes, labels={'source': 'original track', 'result': 'retained vertices'}))
```

[`offset_curve(distance)`][gometry.Geometry.offset_curve] computes a raw
parallel curve to a `LineString` (positive = left, negative = right) using the
same corner parameters and geographic local-frame rules as `buffer`.

```python exec="on" html="true"
from _figures import panels
import gometry as gm

line = gm.LineString([(0, 0), (3, 0), (3, 3)])
print(panels([
    ("offset_curve(0.5) (left)", {'source': line, 'result': line.offset_curve(0.5)}, "The positive offset follows the left side of the directed L-shaped line."),
    ("offset_curve(-0.5) (right)", {'source': line, 'result': line.offset_curve(-0.5)}, "The negative offset follows the right side of the directed L-shaped line."),
]))
```

## Snap, segmentize, subdivide, and sampling

Aligning or densifying vertices across geometries:

| Goal | Operation |
| --- | --- |
| Move vertices onto a reference within `tolerance` (planar units) | [`gm.snap(geom, reference, tolerance)`][gometry.snap] |
| Shortest connecting segment / closest witness pair | [`gm.shortest_line`][gometry.shortest_line] / [`gm.nearest_points`][gometry.nearest_points] |
| Shared linework between two lines | [`gm.shared_paths`][gometry.shared_paths] |
| Densify edges to `max_length` or `fraction` (optional geographic <code>path='geodesic' \| 'rhumb'</code>) | [`geom.segmentize`][gometry.Geometry.segmentize] |
| Recursively clip into bounded-vertex pieces (retaining original edge Z/M traces) | [`geom.subdivide(max_vertices=...)`][gometry.Geometry.subdivide] |
| Sample points uniformly over highest-dimensional support (ellipsoidal on geographic CRS) | [`geom.sample_points(count, seed=...)`][gometry.Geometry.sample_points] |

```python exec="on" html="true"
from _figures import panels, with_vertices
import gometry as gm

line = gm.LineString([(0, 0), (10, 0), (10, 6)])
print(panels(
    [
        (f"original ({len(line.coords)} vertices)", {'source': with_vertices(line)}, "The original L-shaped line has three vertices and two long segments."),
        ("segmentize(3.0)", {'result': with_vertices(line.segmentize(3.0))}, "Segmentizing to a maximum length of 3 units adds vertices without changing the L shape."),
        ("segmentize(fraction=0.25)", {'result': with_vertices(line.segmentize(fraction=0.25))}, "Segmentizing by one-quarter splits each original segment into four equal pieces."),
    ],
    caption="Both constraints raise vertex density without moving the line.",
    alt="All three panels draw the same L-shaped path with increasing vertex density.",
))
```

`segmentize` guarantees no output segment exceeds `max_length` (inserting extra
vertices if binary64 rounding would otherwise break the bound) and preserves all
original Z/M vertices. Requests generating more than **16,000,000** items per
geometry raise [`ResourceLimitError`][gometry.ResourceLimitError].

## Hulls, bounding shapes, and circles

| Call | Result |
| --- | --- |
| [`convex_hull`][gometry.Geometry.convex_hull] / [`concave_hull`][gometry.Geometry.concave_hull] | Convex or concave enclosing hull (`concavity` edge-length guard + monotonic `length_threshold`). |
| [`minimum_rotated_rectangle`][gometry.Geometry.minimum_rotated_rectangle] / [`envelope`][gometry.Geometry.envelope] | Minimum-area rotated rectangle or axis-aligned bounding box. |
| [`minimum_width`][gometry.Geometry.minimum_width] | Narrowest parallel strip enclosing the convex hull (`0` for points/collinear, `NaN` for empty). |
| [`centroid`][gometry.Geometry.centroid] / [`point_on_surface`][gometry.Geometry.point_on_surface] / [`polylabel`][gometry.Geometry.polylabel] | Center of mass, guaranteed-interior point, or pole of inaccessibility. |
| [`maximum_inscribed_circle`][gometry.Geometry.maximum_inscribed_circle] / [`minimum_bounding_circle`][gometry.Geometry.minimum_bounding_circle] | Retained [`Circle`][gometry.Circle] (or [`CircleArray`][gometry.CircleArray]) solution. |

```python exec="on" html="true"
from _figures import panels
import gometry as gm

cloud = gm.MultiPoint([(0, 0), (4, 0), (4, 4), (0, 4), (2, 1.2), (2, 0.8)])
print(panels([
    ("convex hull", {'source': cloud, 'result': cloud.convex_hull()}, "The convex hull spans the outer points and bridges across the inward pair."),
    ("concave hull (concavity=0.5)", {'source': cloud, 'result': cloud.concave_hull(concavity=0.5)}, "The concave hull bends inward to follow the interior pair while still enclosing every point."),
]))
```

[`Circle`][gometry.Circle] (scalar) and [`CircleArray`][gometry.CircleArray]
(array) expose `.center`, `.radius`, `.unit`, and `.working_crs` without
building a polygon; call [`.to_polygon(quadrant_segments=16)`][gometry.Circle.to_polygon]
to realize the certified inscribed or circumscribed polygon from the retained
disk. Two-point geographic bounding circles solve directly on the ellipsoid
across global extents (`.working_crs is None`); other geographic circles use a
local projection. See [`Circle`][gometry.Circle] and
[`CircleArray`][gometry.CircleArray] for full semantics.

```python exec="on" source="block" result="text"
import gometry as gm

circle = gm.box(0, 0, 8, 4).maximum_inscribed_circle(tolerance=0.01)
print("center:", circle.center.to_wkt(), "| radius:", round(circle.radius, 3), "| poly:", circle.to_polygon().geometry_type)
```

## Tessellation: triangulate, Voronoi, polygonize

- [`triangulate(method=...)`][gometry.Geometry.triangulate] — `'delaunay'`
  (vertex triangulation), `'earcut'` (direct polygon-interior triangulation), or
  `'constrained'` (preserving input edges, with optional `min_angle`/`max_area`
  refinement capped at 16,000,000 vertices).
- [`voronoi(output='polygons'|'edges', clip=...)`][gometry.Geometry.voronoi] —
  Voronoi cells or internal edges (excluding clip exterior).
- [`Geometry.polygonize()`][gometry.Geometry.polygonize] /
  [`gm.polygonize_all(values, diagnostics=...)`][gometry.polygonize_all] —
  polygonize one geometry's linework or pool an entire sequence into one graph
  (`GeometryArray.polygonize()` runs row-wise returning a `ListArray`).
- [`build_area()`][gometry.Geometry.build_area] — single even-odd areal fill
  per geometry (wrap multiple lines in a `GeometryCollection` to pool them).

Geographic `triangulate` (`delaunay`, `constrained`) and `voronoi` chart sites
and seam/polar constraints in the CRS-native longitude frame directly;
`method='earcut'` follows the stored XY ring, so call `split_antimeridian()`
first on crossing or polar polygons. All three remain planar lon/lat
constructions rather than spherical meshes.

```python exec="on" source="block" result="text"
import gometry as gm

corners = gm.MultiPoint([(0, 0), (1, 0), (1, 1), (0, 1)])
print("delaunay:", len(corners.triangulate(method="delaunay")),
      "| voronoi cells:", len(corners.voronoi()),
      "| edges:", len(corners.voronoi(output="edges")))

edges = [
    gm.LineString([(0, 0), (1, 0)]),
    gm.LineString([(1, 0), (1, 1)]),
    gm.LineString([(1, 1), (0, 0)]),
    gm.LineString([(1, 1), (2, 2)]),  # dangle
]
res = gm.polygonize_all(edges, diagnostics=True)
print("polygons:", len(res.polygons), "| dangles:", [len(r) for r in res.dangles])
```

### Polygonize diagnostics

`gm.polygonize_all(values, diagnostics=True)` returns a
[`PolygonizeResult`][gometry.PolygonizeResult] with `.polygons` plus per-row
`ListArray` diagnostics for `.cut_edges`, `.dangles`, and `.invalid_rings`.
Geographic faces and diagnostics share one topology classification, so an edge
of a returned face is never simultaneously reported as an invalid ring.

---
description: Constructive geometry in gometry — buffers, overlays, simplify, offset curves, snap, segmentize, hulls, centroids, triangulation, and Voronoi.
---

# Constructive operations

Constructive operations take geometries and produce **new** geometries:
buffers, set-theoretic overlays, simplifications, hulls, and tessellations.
All inputs are immutable, so every operation returns a fresh value.

Overlays require compatible complete Spaces and preserve the resolved Space.
Their topology follows the stored curve model: Planar coordinates are literal,
Chart coordinates use periodic longitude, and Spherical edges follow
great-circle arcs. Reprojecting can change vertices, paths and topology.
[`buffer`][gometry.Geometry.buffer] and
[`offset_curve`][gometry.Geometry.offset_curve] use the selected metric while
retaining the input Space. On geographic values the default metric is the CRS
ellipsoid; Chart, Spherical and Planar source curves remain distinct.

## Buffer

[`buffer`][gometry.Geometry.buffer] grows (positive distance) or shrinks (negative
distance) a geometry by a fixed amount, producing an areal
[`Polygon`][gometry.Polygon] or [`MultiPolygon`][gometry.MultiPolygon] result.
For a negative distance on multipart areal input, gometry first normalizes the
complete areal support and then erodes that union. Touching or overlapping
members therefore share one erosion boundary rather than being eroded as
independent polygons.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

line = gm.LineString([(0, 0), (5, 0), (5, 5)])
corridor = line.buffer(1.0)
print(corridor.geometry_type, "area:", round(corridor.area, 3))

```

```python exec="on" html="true"
from _figures import before_after
import gometry as gm
line = gm.LineString([(0, 0), (5, 0), (5, 5)])
print(before_after(
    line, line.buffer(1.0),
    before_caption="route centerline", after_caption="1-unit corridor",
    before_alt="The route is an L-shaped centerline in a CRS-free unit plane.",
    after_alt="A one-unit buffer surrounds both sides and both ends of the route.",
))

```

### Controlling the shape of the buffer

Use these options to control the shape; see the
[`buffer` reference][gometry.Geometry.buffer] for defaults:

| Parameter | Effect |
|-----------|---------|
| `tolerance` | positional approximation target; smaller positive values request finer boundaries |
| `cap_style` | end-cap at the original first and last vertices of open lines: `'round'`, `'flat'`, `'square'`; sided buffers always use flat ends |
| `join_style` | interior corner style for both two-sided and sided buffers, including 180° reversals: `'round'`, `'miter'`, `'bevel'` |
| `miter_limit` | with `join_style='miter'` in either buffer mode, clip spikes when the miter would exceed `limit × distance` |
| `side` | stroke side for linework: `'both'`, `'left'`, or `'right'`; sided distances must be non-negative |

Point inputs always buffer to round discs, and MultiPoint buffers are unions
of round discs; `cap_style` does not affect either. Buffers synthesize XY
coordinates and preserve the complete input Space, including CRS and epoch.

The scalar `tolerance` uses meters for physical geographic construction and
coordinate units for Cartesian construction, with explicit meter conversion
where supported. It must be finite and nonnegative. Zero requests the highest
practical fidelity; the target controls approximation, not the buffer distance
or whether nearby source sites merge. See the
[`buffer` reference][gometry.Geometry.buffer] for automatic accuracy and resource
limits. Arrays broadcast distances while sharing one scalar tolerance; missing
rows remain missing.

Only an open line's original first and last vertices receive end caps. An
interior reversal is a join, so `join_style` controls its shape regardless of
`cap_style`; closed lines have no end caps. A round cap adds a half-disc at
each open-line endpoint, while a flat cap stops at the endpoint. For
`side='left'` or `'right'`, the ends are always flat and the join parameters
still control the offset edge.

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

<a id="geographic-local-frame-input-refinement"></a>

### Geographic buffers and offsets

Geographic buffers and offsets measure distance on the selected physical
surface and publish results in the input Space. Planar values retain their
source longitude branch; a result that would enclose a pole or wrap a full
longitude period has no faithful Planar representation and raises with the
geographic-Space conversion path. Chart and Spherical inputs retain their
respective curve models. Use `metric='cartesian'` for coordinate-plane
construction on Planar values; it uses coordinate units rather than meters.
Use `tolerance` to control the positional approximation in the selected model.
Caps and joins carry their local tangent-plane styles by direct travel on the
selected measuring surface. Geographic raw offsets require the supported local
construction domain; global focal continuation and repeated wraps are rejected.

## Overlay (set operations)

The four boolean overlays combine two geometries. Each function also has a
Python operator:

| Operation | Operator | Result |
|-----------|----------|--------|
| [`intersection`][gometry.intersection] | `a & b` | the shared region (`left ∩ right`) |
| [`union`][gometry.union] | <code>a \| b</code> | everything in either (`left ∪ right`) |
| [`difference`][gometry.difference] | `a - b` | `left` with `right` cut out (`left − right`) |
| [`symmetric_difference`][gometry.symmetric_difference] | `a ^ b` | in exactly one of the two |

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

a = gm.box(0, 0, 2, 2)
b = gm.box(1, 1, 3, 3)

print("intersection:", a & b)
print("union:", a | b)
print("difference:", a - b)

```

With the default precision, operators and named **free functions** have the same behavior: scalars
and arrays broadcast identically, CRS conflicts raise the same error, and Z/M
is restored wherever the result vertex can be sourced from an input segment.

`intersection` keeps every dimension of contact: two polygons that merely
share a border intersect in that border (a [`LineString`][gometry.LineString]), and a corner-only
touch yields the corner [`Point`][gometry.Point] — so a non-empty [`intersects(a, b)`][gometry.intersects] always has
a non-empty `intersection(a, b)`.

### Overlay on a grid

Use `grid_size` on a named overlay when the **intersection itself** must lie on the grid. Snapping vertices independently need not give the same result. These two lines miss one another, even after a separate vertex snap. Reconstructing them together on the unit grid makes them meet at `(2, 1)`:

```python exec="on" source="block" result="text"
import gometry as gm

road = gm.LineString([(0, 0), (5, 2)])
track = gm.LineString([(2, 1.1), (2, 3)])
print((road.snap_to_grid(1) & track.snap_to_grid(1)).is_empty)
print(gm.intersection(road, track, grid_size=1))
```

**A containing clip box does not guarantee an unchanged polygon.** Even on
integer coordinates, fixed-grid overlay can reroute a narrow boundary near
another vertex. `snap_to_grid(1)` rounds the input vertices; `repair=True`
requests repair on that grid. Fixed-grid overlay reconstructs both inputs
together. It can differ from either snapping the polygon alone or clipping
first and snapping the result.

```python exec="on" source="block" result="text"
import gometry as gm

strip = gm.Polygon([(0, 0), (5, 1), (4, 1)])
tile = gm.box(-1, -1, 6, 2)
print(strip.is_valid, gm.covers(tile, strip))
print(strip.snap_to_grid(1, repair=True))
print(gm.intersection(strip, tile, grid_size=1))
```

To preserve contained features in Planar clipping, return the original polygon
when `gm.covers(tile, strip)` is true. If all rows must follow the same
fixed-grid overlay rules, clip contained polygons too.

Spacing and `origin` use XY coordinate units, not meters unless the coordinates do. The result keeps its Space but does not impose the grid on later operations. Operators remain grid-free; use the named aggregate or `dissolve` when all inputs or all members of a group must be reconstructed together.

When geographic overlay output closes across a pole, it closes over the pole
selected by that region; a pole-free strip between regions remains pole-free.
Reaching the seam alone does not add a polar cap.

```python exec="on" source="block" result="text"
import gometry as gm

space = gm.Space(crs=4326, model='chart')
cap = gm.Polygon([(-180, 5), (-90, 5), (0, 5), (90, 5), (180, 5), (-180, 5)], space=space)
connector = gm.box(-10, -20, 10, 10, space=space)
merged = gm.union(cap, connector)
print("selected north pole:", gm.contains(merged, gm.Point(0, 85, space=space)))
print("opposite south pole:", gm.contains(merged, gm.Point(0, -85, space=space)))
```

When one operand is a point set (a `Point`, `MultiPoint`, or point-only
collection) and the other has higher dimension, `intersection` returns the
covered points and `difference(points, other)` returns the uncovered points.
`union` and `symmetric_difference` add only uncovered points to the
higher-dimensional geometry; `difference(geometry, points)` leaves a
higher-dimensional geometry unchanged.

The retained higher-dimensional part
preserves its stored line and polygon coordinates, including ring start,
orientation, collinear vertices, and Z/M values. Ordinates on absorbed points do
not rewrite it. Call [`normalize()`][gometry.Geometry.normalize]
explicitly when a canonical coordinate presentation is needed.

```python exec="on" html="true"
from _figures import panels
import gometry as gm

a, b = gm.box(0, 0, 2, 2), gm.box(1, 1, 3, 3)
frame = [a.exterior, b.exterior]
print(panels(
    [
        ("a & b (intersection)", {'source': frame, 'result': a & b}, "The intersection keeps only the square shared by A and B."),
        ("a | b (union)", {'source': frame, 'result': a | b}, "The union keeps every region covered by A or B as one polygon."),
        ("a - b (difference)", {'source': frame, 'result': a - b}, "The difference removes B's overlapping corner from A."),
        ("a ^ b (symmetric difference)", {'source': frame, 'result': a ^ b}, "The symmetric difference removes the shared square and keeps the non-overlapping parts."),
    ],
    labels={'source': 'A and B outlines'},
))

```

!!! note "Overlay guards your CRS"
    Overlay and [`union_all`][gometry.union_all] reject inputs with
    **conflicting** CRS metadata. Reproject both operands to a common CRS first —
    see the [CRS, units & measurement](crs.md).

### Output coordinates

For overlays, which pieces exist and how they touch are decided from the exact
stored coordinates of the operands. Vertices that come from an operand keep
their stored coordinates. A constructed vertex, such as an edge crossing, is
published at the nearest representable binary64 coordinate to its exact
position whenever that assignment preserves the exact structure.

Occasionally two constructed overlay vertices would round to the same
coordinate, or rounding would make an edge touch a vertex it must miss. The
operation searches the nearest coordinate and its adjacent binary64
values for the constructed vertices in conflict. It publishes only an
assignment that preserves incidence, cyclic order, and faces, and verifies
that assignment before returning it.

Each moved coordinate stays within 1.5
times the larger spacing to its neighboring binary64 values on that axis. A
stored vertex, or an exactly representable constructed coordinate, never
moves. Geographic overlay output does not move a vertex onto a seam or pole.

Z/M values are evaluated at the exact constructed vertex. Planar source edges
use their coordinate fraction, including when the CRS is geographic. Chart and
Spherical source edges use ellipsoidal arclength along the retained source
curve, including across later cuts; see
[Z/M under operations](geometry.md#zm-under-operations).

If no topology-preserving assignment fits the overlay's coordinate choices,
it raises `OverflowError` with
`code == 'output_unrepresentable'` instead of returning geometry with changed
topology. This does not rule out every possible binary64 drawing of the
mathematical result.

For a geographic overlay, exhausting the
bounded work budget raises [`ResourceLimitError`][gometry.ResourceLimitError] with
`code == 'work_limit'` and `operation` naming the call. No geometry is returned;
the error means the operation stopped before it could finish its checked
construction, not that no valid output exists.
Simplify the operands or [`snap`][gometry.snap] near-coincident borders to a
common tolerance first.

Overlaying a published result again is a new operation
on its rounded coordinates and is not promised to reproduce the first result.

### Dissolving many geometries: `union_all`

[`union_all`][gometry.union_all] aggregates the entire sequence in one
construction, avoiding the repeated intermediate rounding of a pairwise loop:

```python exec="on" source="block" result="text"
import gometry as gm

tiles = [gm.box(i, 0, i + 1, 1) for i in range(5)]
merged = gm.union_all(tiles)
print(merged.to_wkt())

```

[`gm.union_all`][gometry.union_all] takes a [`GeometryArray`][gometry.GeometryArray] or any iterable and aggregates it
whole. Grouped aggregation is a separate operation: [`array.dissolve(by=groups)`][gometry.GeometryArray.dissolve] returns
one geometry per first-seen group with the corresponding group keys. `dissolve`
requires `by`; whole-collection aggregation is `gm.union_all(array)`.

!!! note "`union_all([])` raises"
    `union_all([])` raises because an empty sequence has no geometry metadata.
    Filter the sequence or branch on emptiness before aggregation.

## Sample random points

[`sample_points`][gometry.Geometry.sample_points] draws from the highest-dimensional
support: area for polygons, length for lines, and equal-weight point occurrences.
Geographic data defaults to ellipsoid surface area and physical arclength along
the straight source-chart edges. This includes seam crossings and polar regions;
overlapping multipart members contribute separately. Degenerate area falls back
to linework, then vertices. Empty input produces no points, and new sampled
locations are XY.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm
region = gm.box(10, 50, 11, 51, space=gm.Space(crs=4326, model='chart'))
print(len(region.sample_points(100, seed=42)))
```

Omit `seed` for fresh entropy, pass an integer to reproduce a stream, or pass a
NumPy `Generator` to advance that generator once per call. Array calls accept
per-row counts and integer seeds; a scalar seed derives a separate stream for
each row, with row zero matching the scalar call. `metric=` selects the
measurement surface without changing the source Space: `"cartesian"` requires
Planar Space, while `gm.Sphere()` or `gm.Sphere(radius)` selects a physical
sphere for geographic coordinates. `Sphere()` uses the CRS authalic radius;
an explicit positive finite radius is in meters. `metric='cartesian'` selects
coordinate-plane measure. Sampling has no `unit=` option because unit scaling
cancels from its weights.

## Simplify and offset

[`simplify`][gometry.Geometry.simplify] drops vertices within a `tolerance`, keeping the
shape recognizable while shrinking it.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

wiggly = gm.LineString([(0, 0), (1, 0.01), (2, -0.01), (3, 0.01), (4, 0)])
print(wiggly.simplify(0.5))

```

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
        f"At tolerance {tolerance}, simplification retains {len(simple.coords)} vertices; increasing tolerance removes progressively larger zigzags while retaining both endpoints.",
    ))
print(panels(panes, labels={'source': 'original track', 'result': 'retained vertices'}))

```

[`simplify`][gometry.Geometry.simplify] takes a `method`: the default `'vw'`
([Visvalingam–Whyatt](https://en.wikipedia.org/wiki/Visvalingam%E2%80%93Whyatt_algorithm))
drops the *least visually significant* vertices first (the ones spanning the
smallest effective triangle), while `'dp'`
([Douglas–Peucker](https://en.wikipedia.org/wiki/Ramer%E2%80%93Douglas%E2%80%93Peucker_algorithm))
drops vertices within a perpendicular-distance band of the retained chord.
Both use the distance-scale `tolerance` (for `'vw'` the effective-area
threshold is `tolerance**2 / 2`) and share the `preserve_topology=True` default.
With that default, the operation preserves valid non-collapsed polygonal
components, simple lineal components, and topological relationships across the
complete supplied geometry, including [`GeometryCollection`][gometry.GeometryCollection]
members. Array rows are simplified independently; use coverage simplification
when neighboring polygon rows must retain a shared coverage boundary.

`metric=` selects the distance measure on the retained source curves;
`unit='meters'` converts compatible distances. Planar edges retain coordinate
fraction semantics, while Chart and Spherical edges use their original curves
and the selected metric rather than a shared ellipsoid-to-Chart conversion.
Selected vertices retain their original X/Y/Z/M values. VW's effective-area
threshold is not a maximum-displacement guarantee.

### Round bends without moving junctions

Use [`round_corners`][gometry.Geometry.round_corners] for a planar route when
you need a limit on how far it can move. Unlike the `tolerance` in
[`smooth`][gometry.Geometry.smooth], `max_displacement` bounds the distance
between the **original and emitted linework**. Every point on either path,
including chord interiors, has a point within that distance on the other.
Both distances use native XY units, so use a suitable projected Space for a
limit in metres.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

road = gm.LineString([(0, 0), (12, 0), (12, 5), (24, 5)])
junctions = [False, True, False, False]
rounded = road.round_corners(
    max_displacement=0.5, tolerance=0.05, fixed_vertices=junctions
)
print("Junction retained:", (12, 0) in rounded.coords)

```

`tolerance` targets the approximation of each quadratic trim. A tighter target
adds samples rather than increasing the cut. Trims use at most half of each
adjacent edge. Open endpoints and repeated vertices stay put. Closed lines
and polygon rings wrap across the seam; pin either closure copy to keep it.
Z and M follow the input edges and reach each corner's original values at
the trim midpoint.

For a `GeometryArray`, give one bound or one per row. Use a single boolean
mask in `array.coords` order, counting closure copies but skipping missing
and empty rows. The operation does not preserve topology or repair polygons.
Recheck any constraints after separate edits such as snapping to a grid.

### Offset curves

[`offset_curve`][gometry.Geometry.offset_curve] constructs a signed offset of
linework: positive distance selects the left side of travel and negative selects
the right. It shares [`buffer`][gometry.Geometry.buffer]'s round, bevel and
limit-clipped miter joins and scalar positional `tolerance`.

The default clean mode keeps requested offset pieces that remain on the boundary
of the whole supplied lineal geometry's two-sided styled buffer. A nearby branch
can hide part of an offset, split it, or leave an empty result. Visibility is
shared across GeometryCollection members, while their member structure and
emptied members are retained. Array rows remain independent.

Use `mode='raw'` to retain the untrimmed source-corresponding construction,
including reversals, construction excursions and self-intersections. A single
source LineString produces a continuous LineString or a collapsed Point in raw
mode; clean mode can also produce multipart or mixed-dimensional results.
Zero distance preserves the input value in either mode.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

print((gm.LineString([(0, 0), (5, 0)])).offset_curve(1.0))

```

Offsets preserve the complete Space and transport source Z/M rather than taking
the buffer's XY-only attributes. Moved corners retain their original values;
new cuts evaluate the original source parameter. Planar fields use coordinate
fractions, while Chart and Spherical fields use original-CRS ellipsoidal
arclength, independently of the selected measuring metric. Eligible coincident
Z values are averaged; conflicting measures drop M for the affected component.

```python exec="on" html="true"
from _figures import panels
import gometry as gm

line = gm.LineString([(0, 0), (3, 0), (3, 3)])
print(panels([
    ("offset_curve(0.5) (left)", {'source': line, 'result': line.offset_curve(0.5)}, "The positive offset follows the left side of the directed L-shaped line."),
    ("offset_curve(-0.5) (right)", {'source': line, 'result': line.offset_curve(-0.5)}, "The negative offset follows the right side of the directed L-shaped line."),
]))

```

## Snap and segmentize

These reshape a geometry's **vertices** — aligning almost-coincident edges before
an overlay, or adding intermediate vertices so a later planar reproject or overlay
tracks a curve more closely. They do **not** promise a bit-identical representation
or an unchanged geometry kind: snapped coordinates may collapse duplicates, and
related repair paths (for example [`snap_to_grid(..., repair=True)`][gometry.Geometry.snap_to_grid]) can change kind
when a shell pinches.

[`snap`][gometry.snap] moves vertices of `geom` onto a `reference` geometry's
vertices when they fall within the selected metric's `tolerance`. Geographic CRSs
use meters even for Planar values; explicit `metric='cartesian'` selects
coordinate-plane proximity on Planar values. Kind is preserved for the
typed free function ([`LineString`][gometry.LineString] in → `LineString` out); only the vertex
coordinates change. It handles two layers whose shared border is almost but not
exactly coincident:

```python exec="on" html="true"
from _figures import before_after, with_vertices
import gometry as gm

noisy = gm.LineString([(0.16, 0.12), (1.86, -0.14), (4.14, 0.14)])
grid = gm.MultiPoint([(0, 0), (2, 0), (4, 0)])
snapped = gm.snap(noisy, grid, tolerance=0.3)
print(before_after(with_vertices(noisy), with_vertices(snapped),
                   before_caption="misaligned parcel boundary",
                   after_caption="boundary snapped within 0.3 units",
                   before_alt="Three parcel-boundary vertices sit near, but not on, the reference points in a CRS-free unit plane.",
                   after_alt="Snapping moves all three boundary vertices exactly onto nearby reference points."))

```

The metric changes proximity, not the input edge model. A positive physical
allowance can snap a Planar longitude `0°` to a reference at `360°`, creating a
different literal Planar path. Zero tolerance does not identify those distinct
Planar positions. Chart and Spherical aliases retain source-side longitude and
pole records needed by their incident branches.

Moved vertices retain source Z/M. Inserted vertices use their original source
parameters and source-field interpolation, never reference Z/M. Snapping does not
repair topology or bound the deviation of the entire resulting curve.

[`segmentize`][gometry.Geometry.segmentize] has two explicit constraints. Pass a
positional `max_length` when every output segment must be no longer than that
distance, or pass `fraction=` to split each input edge into equal-arclength
pieces (`fraction=0.25` produces four).

By default, inserted vertices stay on the stored Space curves: literal
coordinate segments in Planar Space, continuous longitude/latitude branches in
Chart Space, and great-circle arcs in Spherical Space. See
[CRS, units & measurement](crs.md) for the `max_length` metric.
`metric=` selects the measuring surface, while `path=` selects an explicit
geodesic or rhumb route between source vertices.

The `max_length`
path guarantees that no output segment exceeds the requested distance and
preserves every original vertex. When binary64 rounding would otherwise break
that guarantee, it emits additional vertices so the result still satisfies the
maximum. `unit='meters'` may accompany `max_length`, including with an explicit
path. `fraction=` is dimensionless and cannot be combined with `unit=`.

For a geographic geometry, `path='geodesic'` samples the selected surface's
shortest route and `path='rhumb'` samples a constant-bearing route. Their inserted
vertices are route-spaced, and the output retains its Space curve model. When
that model differs from the selected route, its length approaches the route length as the
pieces get shorter. `path='geodesic'` is planar on projected or CRS-free input;
`path='rhumb'` requires a geographic CRS. A non-`None` `path` cannot be combined
with `unit=`.

A request that would generate more than
**16,000,000** output items from one geometry is refused with a
[`ResourceLimitError`][gometry.ResourceLimitError] whose message names the operation,
produced count, limit, and controlling parameter. The limit bounds what a
parameter makes of each geometry; an array's length is not charged against it:

All modes retain original Z/M-bearing vertices in their stored order. A
zero-length X/Y segment is not subdivided, so consecutive same-X/Y vertices
with different active ordinates remain present.

```python exec="on" html="true"
from _figures import panels, with_vertices
import gometry as gm

line = gm.LineString([(0, 0), (10, 0), (10, 6)])
print(panels(
    [
        (f"original ({len(line.coords)} vertices)", {'source': with_vertices(line)}, "The original L-shaped line has three vertices and two long segments."),
        ("segmentize(3.0)", {'result': with_vertices(line.segmentize(3.0))}, "Segmentizing to a maximum length of 3 units adds vertices without changing the L shape."),
        ("segmentize(fraction=0.25)", {'result': with_vertices(line.segmentize(fraction=0.25))}, "Segmentizing by one-quarter splits each original segment into four equal pieces without changing the L shape."),
    ],
    caption="Both constraints raise vertex density without moving the line.",
    alt="All three panels draw the same L-shaped path; only the number and spacing of its vertices change.",
))

```

## Subdivide

[`Geometry.subdivide`][gometry.Geometry.subdivide] recursively clips a geometry
until each part fits the requested coordinate bound. On geographic input, new
cut vertices remain tied to their original input-edge trace through later
recursive cuts, rather than being interpolated from an already-cut edge. This
also holds where a source edge crosses the CRS-native longitude seam (±180° in
EPSG:4326); the geographic Z/M interpolation rule is described in
[Z/M under operations](geometry.md#zm-under-operations).

## Minimum clearance

[`minimum_clearance`][gometry.Geometry.minimum_clearance] measures separation between
original logical vertex sites and between those sites and nonincident retained
edges. Sites belong to the input's closed support, including its interior:
an explicit point inside a polygon remains a clearance site even though union
output would absorb it. A polygon whose shell and hole cancel to Empty has no
sites of its own. Duplicate positions follow the input Space's model, and
refinement never adds sites.

An edge's original endpoint sites are excluded from its comparisons. A vertex
on another edge's interior counts as zero separation, including when noding
splits that edge at the contact. This feature distance is not a universal
safe-edit radius or a bound on movement that could change a curve's branch.

The selected metric measures the Space's original curves. Geographic physical
measurements default to meters on the CRS ellipsoid; an explicit `Sphere`
changes the measuring surface. Cartesian projected measurements use native
linear units, and CRS-free measurements use raw units. Explicit Cartesian
measurement of geographic Planar input uses native angular units.
Cartesian measurement requires a planar Space. The numerical result is
infinite when there is no eligible pair, including Empty, a bare Point,
a duplicate-only MultiPoint and boundary-free Full; missing rows give NaN.
One surviving original site can still pair with a retained nonincident edge
whose selected endpoints are constructed rather than original sites.

[`minimum_clearance_line`][gometry.Geometry.minimum_clearance_line] realizes the selected
separation using the same model-preserving construction as
[`shortest_line`][gometry.shortest_line]. It preserves the input Space and may
refine the connector when model edges differ from the metric geodesic. No pair
produces an empty LineString; a real zero-distance contact produces a nonempty
zero-length line. Missing connector rows remain missing.

For planar geographic input, a genuine longitude-branch, wrapping or pole
conflict requires explicit conversion to a geographic Space before constructing
the connector. Numerical clearance remains available: distinct planar sites
at longitudes 0° and 360° can have zero physical separation without admitting
a shortest connector that preserves both source spellings.

Connector endpoint fields use the original source resolver. Planar fields follow
coordinate fractions; Chart and Spherical fields follow arclength on the original
CRS ellipsoid, independently of the selected measuring surface. See
[Z/M under operations](geometry.md#zm-under-operations) for contributor resolution.

## Hulls and bounding shapes

| Call | Result |
|------|--------|
| [`convex_hull`][gometry.Geometry.convex_hull] | smallest convex polygon enclosing the input |
| [`concave_hull`][gometry.Geometry.concave_hull] | tighter, possibly non-convex hull (`concavity`) |
| [`minimum_rotated_rectangle`][gometry.Geometry.minimum_rotated_rectangle] | smallest-area enclosing rectangle, any orientation |
| [`envelope`][gometry.Geometry.envelope] | coordinate-aligned enclosure in the input Space |
| [`centroid`][gometry.Geometry.centroid] | the geometry's center of mass |
| [`point_on_surface`][gometry.Geometry.point_on_surface] | a point on the geometry (polygonal interior for areal input) |
| [`polylabel`][gometry.Geometry.polylabel] | the [pole of inaccessibility](https://en.wikipedia.org/wiki/Pole_of_inaccessibility) — the most-interior point |
| [`maximum_inscribed_circle`][gometry.Geometry.maximum_inscribed_circle] | retained largest-inscribed-circle solution with direct center/radius access and polygon realization |
| [`minimum_bounding_circle`][gometry.Geometry.minimum_bounding_circle] | retained smallest-enclosing-circle solution |
| [`minimum_width`][gometry.Geometry.minimum_width] | width of the narrowest enclosing parallel strip |

`envelope(tolerance=None, unit=None)` returns an XY enclosure in the source
Space, including its CRS and epoch. Planar and Chart inputs use their
coordinate-aligned bounds; Chart bounds retain periodic longitude intervals.
Spherical inputs use great-circle edges to conservatively approximate the
coordinate enclosure, including extrema between stored vertices. A latitude-
degenerate point set returns a line that retains every source point rather than
an area that merely hides an uncovered point. Spherical `tolerance` is a
nonnegative distance target in meters; its default is scale-aware, and a target
that cannot be met within the generated-work budget does not discard an
otherwise valid enclosure. Planar and Chart envelopes need no refinement.
Empty input returns an empty Polygon, Full input returns Full, and array missing
rows remain missing.

```python exec="on" source="block" result="text"
import gometry as gm
cloud = gm.MultiPoint([(0, 0), (2, 0), (3, 2), (1, 3), (0, 2), (1, 1)])
print('convex hull:', cloud.convex_hull())
print('centroid:', (cloud.centroid()).to_wkt())

```

`concave_hull` encloses the complete represented support, including retained
linework and filled regions, rather than selecting only stored point
coordinates. Planar and Spherical Spaces are supported; convert Chart input
with `to_space` first. The result is one Point, LineString, or Polygon.
`metric='cartesian'` selects coordinate-plane measurements for Planar Space;
`Sphere()` or `Sphere(radius)` selects a spherical measuring surface for
geographic input. Metric selection changes edge scoring, not the source curve
model. `allow_holes=False` keeps the hull's complement connected, filling
bounded Planar gaps. `allow_holes=True` permits holes but does not require them.

`concavity` sets the greedy peel's distance guard: for a positive value, the
opposite source site must be within `L / concavity` of the complete candidate
edge of selected-metric length `L` and strictly closer than that limit to at
least one endpoint. `0` disables both guards. Higher values can produce a
tighter hull, but the greedy result is not monotone in `concavity`. For fixed
input and `concavity`, increasing `length_threshold` never shrinks the hull;
the threshold uses the selected metric's units. Retained Z and M ordinates are
resolved from their original source records, and an axis is omitted when any
published boundary site lacks it. See the [`concave_hull` reference][gometry.Geometry.concave_hull]
for metric, unit, and array parameter details.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

cloud = gm.MultiPoint([(0, 0), (4, 0), (4, 4), (0, 4), (2, 1.2), (2, 0.8)])
print("convex:", cloud.convex_hull())
print("concave:", cloud.concave_hull(concavity=0.5))

```

```python exec="on" html="true"
from _figures import panels
import gometry as gm

cloud = gm.MultiPoint([(0, 0), (4, 0), (4, 4), (0, 4), (2, 1.2), (2, 0.8)])
print(panels(
    [
        ("convex hull (encloses all points)", {'source': cloud, 'result': cloud.convex_hull()}, "The convex hull spans the outer points and bridges across the inward pair."),
        ("concave hull (follows inward points)", {'source': cloud, 'result': cloud.concave_hull(concavity=0.5)}, "The concave hull bends inward to follow the interior pair while still enclosing every point."),
    ],
))

```

!!! tip "`centroid` can land outside the shape"
    For a C-shaped or ring polygon the center of mass may fall in a hole or
    outside the geometry entirely. [`point_on_surface`][gometry.Geometry.point_on_surface]
    returns a representative point inside the occupied region when it can
    construct one, with a covered boundary point as its fallback. Geographic
    centroids use the CRS ellipsoid by default; see
    [measurement metrics](crs.md#measurement-metrics-and-units) for selecting a sphere.

[`minimum_width`][gometry.Geometry.minimum_width] measures the narrowest strip
enclosing the complete convex hull. It is not minimum clearance, and it is not
the shorter side of the minimum-area rotated rectangle. Holes do not reduce
width; points and collinear support have width zero. Empty and missing rows
have width `NaN`. Choose a planar Space to measure a strip. For a planar value
with a geographic CRS, select the Cartesian metric explicitly; the width is
then in the CRS's angular coordinate units.

### Circles

[`maximum_inscribed_circle`][gometry.Geometry.maximum_inscribed_circle] and
[`minimum_bounding_circle`][gometry.Geometry.minimum_bounding_circle] return a
retained [`Circle`][gometry.Circle] solution with a source-Space center and a
radius in the selected metric's units. Geographic values use their CRS
ellipsoid by default; `metric=gm.Sphere()` selects a sphere, and
`metric='cartesian'` requires Planar Space. A physical solver works on the
selected surface and the complete represented support, including retained
curves and selected polygon interiors.

`tolerance` is an absolute optimization-accuracy target in the radius units.
If omitted, the target depends on the scale of the input. Zero asks for the
best accuracy the numerical and work limits allow; it does not guarantee an
exact global optimum. Use [`polylabel`][gometry.Geometry.polylabel] for
approximate label placement instead.

Call [`Circle.to_geometry`][gometry.Circle.to_geometry] to convert the solved
disk into a Polygon or Point. It approximates the disk in the source Space and
epoch without solving for the circle again.

```python exec="on" source="block" result="text"
import gometry as gm
room = gm.box(0, 0, 8, 4)
circle = room.maximum_inscribed_circle(tolerance=0.01)
print('center:', circle.center.to_wkt(), 'radius:', round(circle.radius, 3))
print('disk:', circle.to_geometry().geometry_type)

```

The minimum covering circle encloses the complete source support, not only its
stored vertices. The maximum inscribed circle stays within the selected filled
region, so holes constrain its center. Full has no finite boundary: its maximum
inscribed radius is infinite, distinct from the empty circle's `NaN` radius.
A single site has zero minimum covering radius and realizes as its source
Point. Missing array rows remain missing; empty circles retain empty centers
and `NaN` radii.

Array circle operations return [`CircleArray`][gometry.CircleArray].
`.center` is a point `GeometryArray`, `.radius` is a writable `float64` NumPy
column, and `.is_missing` distinguishes missing rows from empty results.
Both have `NaN` radii. Indexing returns a `Circle` or `None`; slicing and
`.to_geometry()` preserve row order and missingness.
Type hints preserve the input array's nullability: dense inputs return
`CircleArray[Circle]`, while nullable inputs return `CircleArray[Circle | None]`.
Indexing, iteration, and geometry projections retain that distinction.

## Tessellation: triangulate, Voronoi, polygonize

Use [`triangulate()`][gometry.Geometry.triangulate] for triangle geometries.
For vertex and index buffers from Planar polygons, use
[`triangle_mesh()`](#draw-polygon-interiors-with-indexed-triangles). It keeps
the original rings alongside the triangles, so you can draw the outline
without drawing the interior diagonals.

`triangulate()` requires an algorithm: `method='delaunay'` triangulates input vertices,
`method='earcut'` triangulates polygon interiors, and `method='constrained'`
keeps input edges as constraints. For point-site Delaunay and Voronoi, Planar
Space uses Cartesian distance and Spherical Space uses great-circle distance.
`metric='cartesian'` requires Planar Space; `metric=gm.Sphere()` is available
for Spherical Space and changes the accuracy scale, not the spherical diagram.
Chart Space is unsupported for these site diagrams and raises with an explicit
conversion path. Earcut and constrained triangulation retain their source Space
and edge model. For a valid polygon with a hole touching its shell at one
point, use `method='constrained'`: Earcut requires separate rings.

[`voronoi`][gometry.Geometry.voronoi] returns cells; pass `output='edges'` for
the internal Voronoi edges, which exclude the clip region's exterior boundary.
With `clip=None`, Planar diagrams use their padded coordinate domain and
Spherical diagrams cover the whole surface. Pass a Polygon or MultiPolygon to
restrict either diagram; string-valued clipping modes are not supported.
`tolerance` controls numerical diagram accuracy and never moves or merges input
sites.

Point-site Delaunay uses coordinate-plane distances in Planar Space and
great-circle distances in Spherical Space. Chart point sites must be converted
with [`to_space`][gometry.Geometry.to_space] before Delaunay. Region Earcut and
constrained triangulation preserve the source model, including Chart seam and
polar-cap boundaries. Selecting a sphere for a region does not retag its edges
or change source-ordinate interpolation.

[`Geometry.polygonize()`][gometry.Geometry.polygonize]
polygonizes that geometry's own linework, automatically splitting crossings
and overlaps. [`polygonize_all`][gometry.polygonize_all] pools all supplied
geometries' linework into one graph before polygonization, so a ring can close
across inputs; its default form returns one [`GeometryArray`][gometry.GeometryArray]
of polygons.

The row-wise [`GeometryArray.polygonize()`][gometry.GeometryArray.polygonize]
returns [`ListArray`][gometry.ListArray], one polygon array per input row; missing
rows yield `None` groups and present empty rows yield empty groups.
[`GeometryArray.build_area()`][gometry.GeometryArray.build_area] likewise
builds one areal result per input row without pooling linework between rows;
missing rows remain missing.

For BuildArea fill across several geometry values, combine the linework into
one [`GeometryCollection`][gometry.GeometryCollection] before calling
`build_area()`; `polygonize_all` is the pooled polygonizer and returns polygon
faces instead of the single even-odd fill result.

```python exec="on" source="block" result="text"
import gometry as gm

edges = [
    gm.LineString([(0, 0), (1, 0)]),
    gm.LineString([(1, 0), (1, 1)]),
    gm.LineString([(1, 1), (0, 1)]),
    gm.LineString([(0, 1), (0, 0)]),
]
pooled_area = gm.GeometryCollection(edges).build_area()
row_areas = gm.GeometryArray(edges).build_area()
print(pooled_area.geometry_type, "area:", pooled_area.area)
print("independent empty rows:", [area.is_empty for area in row_areas])
```

```python exec="on" source="block" result="text"
import gometry as gm

planar = gm.Space(crs=4326, model='planar')
corners = gm.MultiPoint([(0, 0), (1, 0), (1, 1), (0, 1)], space=planar)

triangles = corners.triangulate(method='delaunay')
cells = corners.voronoi()
edges = corners.voronoi(output='edges')
print("triangles:", len(triangles))
print("voronoi cells:", len(cells))
print("voronoi edges:", len(edges))

edges = [
    gm.LineString([(0, 0), (1, 0)]),
    gm.LineString([(1, 0), (1, 1)]),
    gm.LineString([(1, 1), (0, 0)]),
]
print("polygonized:", len(gm.polygonize_all(edges)))

```

```python exec="on" source="block" result="text"
import gometry as gm

spherical = gm.Space(crs=4326, model='spherical')
sites = gm.MultiPoint([(0, 0), (120, 0), (-120, 0), (0, 80)], space=spherical)
triangles = sites.triangulate(method='delaunay', metric=gm.Sphere())

planar = gm.Space(crs=4326, model='planar')
planar_sites = gm.MultiPoint([(170, 0), (-170, 0), (-170, 10), (170, 8)], space=planar)
clip = gm.from_wkt(
    "POLYGON ((160 -10, 200 -10, 200 20, 160 20, 160 -10))",
    crs=4326,
    model='planar',
)
print("spherical Delaunay triangles:", len(triangles))
print("clipped Planar Voronoi cells:", len(planar_sites.voronoi(clip=clip)))

polygon = gm.Polygon([(0, 0), (10, 0), (10, 8), (0, 0)], space=planar)
print(
    "constrained triangles:",
    len(polygon.triangulate(method="constrained")),
)

print(
    "Earcut triangles:",
    len(polygon.triangulate(method="earcut")),
)
```

!!! note "Choose the triangulation"
    `method='constrained'` accepts `min_angle` and `max_area` for
    constrained refinement; `method='earcut'` is the direct polygon-interior
    triangulation; `method='delaunay'` needs only the input vertices.
    A valid hole can touch the shell at one point. Earcut rejects this
    contact. Use `method='constrained'` to keep the hole, rather than
    repairing or deleting it.
    Constrained `min_angle`/`max_area` refinement is bounded at 16,000,000 generated
    vertices. A request whose estimated work exceeds that limit, or whose
    quality cannot be satisfied within it, raises a
    [`ResourceLimitError`][gometry.ResourceLimitError] naming the limit rather than
    returning an unconstrained result; relax the refinement targets when that
    happens.

### Draw polygon interiors with indexed triangles

Use [`triangle_mesh()`][gometry.Geometry.triangle_mesh] when a renderer needs
vertex and index buffers rather than a Polygon object for each triangle.
For example, fill a floor while leaving its courtyard open:

```python exec="on" source="block" result="text"
import gometry as gm

floor = gm.Polygon(
    [(0, 0), (0, 6), (6, 6), (6, 0)],
    holes=[[(2, 2), (4, 2), (4, 4), (2, 4)]],
)
mesh = floor.triangle_mesh()
xy = mesh.vertices[:, :2]
print("vertices:", len(xy), "triangles:", len(mesh.triangles))
print("courtyard:", xy[mesh.ring_offsets[1]:mesh.ring_offsets[2]].tolist())
```

The mesh keeps the original ring order and drops each ring's final closing
coordinate. Each row of `triangles` gives three zero-based vertex indices in
counterclockwise XY order. No new vertices are added. Z and M travel with
the source vertices; check `coordinate_axes` for the column order. Absent
ordinates in a mixed batch are `NaN`.

[`GeometryArray.triangle_mesh()`][gometry.GeometryArray.triangle_mesh] packs
all rows into one mesh. Slice the triangles for a row **before** gathering
coordinates. The indices still refer to the full vertex buffer:

```python exec="on" source="block" result="text"
import gometry as gm

rooms = gm.GeometryArray([gm.box(0, 0, 3, 4), None, gm.box(5, 0, 7, 4)])
mesh = rooms.triangle_mesh()
start, stop = mesh.triangle_offsets[2:4]
faces = mesh.triangles[start:stop]
print("last room's triangle coordinates:", mesh.vertices[faces].shape)
```

A scalar is one row. Missing and empty rows both have zero triangles;
`is_missing` distinguishes them. To recover the boundaries, follow
`geometry_offsets` from rows to polygons, `polygon_offsets` from polygons to
rings and `ring_offsets` from rings to vertices. An explicit empty member of
a MultiPolygon has a polygon slot but no rings.

By default, each hole-free Polygon uses Earcut; polygons with holes and
MultiPolygons use constrained triangulation. `method='earcut'` can skip
collinear vertices and rejects ring contacts within a polygon.
With `method='constrained'`, indices at a shared XY site use its first
occurrence within the row. If each polygon needs its own vertex buffer,
expand MultiPolygon parts into separate rows before triangulation.

Meshes use the raw Planar coordinate plane, equivalent to `metric='cartesian'`
even with a geographic CRS (angular units, not meters). Chart and Spherical
inputs raise `GeometryError`. Use `triangulate()` instead for those Spaces
or for refinement with `min_angle` or `max_area`.

### Polygonize diagnostics

[`polygonize_all(..., diagnostics=True)`][gometry.polygonize_all] returns the
pooled polygons plus source-row groups for cut edges, dangles, and invalid
rings. Geographic faces and diagnostics use one topology classification, so
an edge of a returned face is not also reported as an invalid ring.

```python exec="on" source="block" result="text"
import gometry as gm

crs = "+proj=longlat +a=7000000 +rf=150 +type=crs"
space = gm.Space(crs=crs, model="chart")
lines = gm.GeometryArray([
    gm.LineString([(0, 80), (90, 80)], space=space),
    gm.LineString([(90, 80), (180, 80)], space=space),
    gm.LineString([(180, 80), (270, 80)], space=space),
    gm.LineString([(270, 80), (0, 80)], space=space),
])
result = gm.polygonize_all(lines, diagnostics=True)
assert len(result.polygons) == 1
for group in (result.cut_edges, result.dangles, result.invalid_rings):
    assert all(len(row) == 0 for row in group)
print("polygons:", len(result.polygons))
print("cut edges:", [len(row) for row in result.cut_edges])
print("dangles:", [len(row) for row in result.dangles])
print("invalid rings:", [len(row) for row in result.invalid_rings])
```

## Z and M through constructive ops

Constructive operation Z/M behavior follows the [geometry guide's rules](geometry.md#zm-under-operations).

## See also

- [CRS](crs.md) — same CRS metric rule for `buffer` / `offset_curve`.
- [Predicates](predicates.md) — relationships without constructing geometry.
- [Geometry & dimensions](geometry.md) — types, inspection, and Z/M behavior.
- [API: Geometry.buffer][gometry.Geometry.buffer] · [intersection][gometry.intersection] ·
  [union_all][gometry.union_all]

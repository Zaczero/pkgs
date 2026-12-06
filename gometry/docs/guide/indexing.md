---
description: gometry spatial indexing — candidates (bbox prefilter) vs query predicate refinement, nearest with units, and joins for many-to-many work.
---

# Spatial indexing & joins

A spatial index narrows a query to features whose bounding boxes could match,
then applies the requested geometry predicate.
[`gm.SpatialIndex`][gometry.SpatialIndex] builds an in-memory
[R-tree](https://en.wikipedia.org/wiki/R-tree) over geometry envelopes. It exposes
[`space`][gometry.SpatialIndex.space] for the complete interpretation shared by
its rows, with [`crs`][gometry.SpatialIndex.crs] and
[`epoch`][gometry.SpatialIndex.epoch] as convenience properties.

`query`, `candidates`, `nearest`, and `join` accept a `GeometryArray` or an
iterable of `Geometry | None` rows. Missing query rows remain `None` groups
and keep their original row positions.

## Select features for a viewport

Build a [`SpatialIndex`][gometry.SpatialIndex] once over the geometries in a
[`Features`][gometry.Features] snapshot. For each viewport, query a
rectangle in the same Space and use the returned handles to select aligned
geometry, properties, and IDs. This example uses a planar Web Mercator
viewport in EPSG:3857 map units (metres), not ground distances.

```python exec="on" source="block" result="text"
import gometry as gm

space = gm.Space(crs=3857, model="planar")
places = gm.Features.from_columns(
    gm.points([200, 800, 1400], [300, 700, 500], space=space),
    columns={"name": ["Station", "Museum", "Library"]},
    ids=[41, 52, 63],
)
index = gm.SpatialIndex(places.geometries)
viewport = gm.box(0, 0, 1000, 1000, space=space)
rows = index.query(viewport, predicate="intersects")
visible = places[rows]
print(rows.tolist())
print(list(visible.ids))
```

The handles here are row positions in `places`, not its feature IDs.
[`query`][gometry.SpatialIndex.query] checks intersection with the viewport;
[`candidates`][gometry.SpatialIndex.candidates] only checks bounding boxes.
Missing and empty geometries do not match this query. Keep the index and
snapshot together; when replacing or reordering rows, rebuild from the new
snapshot rather than editing the index alone.

For tile-aligned selection, see
[`mvt_query_regions`][gometry.mvt_query_regions] for conservative buffered
rectangles in the tile's preparation Space, or use an
[`MVTSource`][gometry.MVTSource] to have tile preparation select the rows.

## Candidates vs query

[`idx.candidates(q)`][gometry.SpatialIndex.candidates] returns bounding-box
matches. [`idx.query(q, predicate=...)`][gometry.SpatialIndex.query] refines
them with an exact geometry predicate. Both return source-row handles in
ascending order; removing rows does not renumber the remaining handles.

```python exec="on" source="block" result="text" session="index-candidates"
import gometry as gm

query = gm.box(0.0, 0.0, 1.0, 1.0)
geoms = gm.GeometryArray([
    gm.box(0.2, 0.2, 0.8, 0.8),
    gm.Polygon([(0.5, 2.0), (2.0, 2.0), (2.0, 0.5)]),
    gm.box(0.9, 0.9, 1.6, 1.6),
    gm.box(3.0, 3.0, 4.0, 4.0),
])
idx = gm.SpatialIndex(geoms)

cands = idx.candidates(query)                     # bbox prefilter — candidate superset
hits = idx.query(query, predicate="intersects")   # exact refine — matching rows

assert cands.tolist() == [0, 1, 2]
assert hits.tolist() == [0, 2]

print("candidates (bbox):", cands.tolist())
print("exact intersects:", hits.tolist())

```

In this example, geometry **1** is a false
positive because its diagonal triangle's bounding box overlaps the query while the
shape does not.

Array queries return one `ListArray` row per query row. A missing query appears as
`None` and is marked in `ListArray.is_missing`; a present query with no matches
appears as an empty row. Scalar queries keep their flat `int64` result.

```python exec="on" html="true" session="index-candidates"
from _figures import figure

candidate_rows, hit_rows = cands.tolist(), hits.tolist()
print(figure(
    {
        'query': query,
        'candidate': [geoms[row].envelope() for row in candidate_rows],
        'result': [geoms[row] for row in hit_rows],
        'excluded': [geoms[row] for row in candidate_rows if row not in hit_rows],
        'source': [geoms[row] for row in range(len(geoms)) if row not in candidate_rows],
    },
    'The prefilter admits rows 0, 1, 2; refinement keeps rows 0 and 2.',
    alt=(
        'The envelopes of rows 0, 1, and 2 overlap the query envelope, so all '
        'three become candidates. Exact intersects keeps rows 0 and 2 and rejects '
        'the diagonal triangle in row 1; row 3 never becomes a candidate.'
    ),
    # Both rejected rows are 'not a match', for different reasons; naming the
    # reason is the whole point of drawing them apart.
    labels={
        'candidate': 'candidate envelopes',
        'result': 'exact matches',
        'excluded': 'bbox false positive',
        'source': 'never a candidate',
    },
))

```

`candidates` supplies rows for caller-owned refinement or a coarse spatial key.
`query` performs the exact predicate refinement.
A positive-infinite candidate expansion admits every live non-empty indexed row
for a query with bounds.

Planar [curves and surfaces](curves.md) can be indexed and searched with
`candidates`, which uses their true bounds, including arc extrema beyond the
stored control points. Exact lookups (`query` with a predicate, `join`, and
`nearest`) require simple-feature query inputs and raise `GeometryTypeError`
if an indexed curve or surface needs refinement, including during `self_join`.
Use `linearize()` on the curved values before exact lookup if a chord
approximation is suitable.

### Model-aware candidate bounds

Candidate envelopes follow the stored Space. Chart bounds preserve the
CRS-native longitude period and pole; Spherical bounds cover great-circle arcs
and selected regions beyond stored vertices. Planar bounds retain literal
coordinates, even when the CRS is geographic. Exact refinement uses the same
curve model and topology as a direct predicate. EPSG:4807 is a grad-unit
example: one turn is 400 grads, and its north pole is 100 grads.

```python exec="on" source="block" result="text"
import gometry as gm

# EPSG:4807 uses grads, so the north pole is 100.
pole = 100.0
chart = gm.Space(crs=4807, model="chart")
source = gm.Point(0.0, pole, space=chart)
alias = gm.Point(200.0, pole, space=chart)
index = gm.SpatialIndex([source])

print("periodic candidates:", index.candidates(alias).tolist())
print("exact intersects:", index.query(alias, predicate="intersects").tolist())
assert index.candidates(alias).tolist() == [0]
assert index.query(alias, predicate="intersects").tolist() == [0]

```

The Chart bounding-box search reaches the pole's alternate longitude spelling,
and the exact predicate confirms that both spellings identify the same point.

## Predicates

`query` accepts any of the standard spatial predicates via
`predicate=`. The default is `"intersects"`.

The operand order is always `predicate(query_geom, indexed_row)`. For example,
`SpatialIndex(polygons).query(point, predicate="within")` finds polygons where
`gm.within(point, polygon)` is true; `predicate="contains"` would ask whether
the point contains each polygon.

```python exec="on" source="block" result="text"
import gometry as gm

pts = gm.points([21.0, 30.0, 21.5], [52.0, 52.0, 52.1], space=gm.Space(crs=4326))
idx = gm.SpatialIndex(pts)
box = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326))

for pred in ("intersects", "contains", "contains_properly", "covers"):
    print(f"{pred:>17}:", idx.query(box, predicate=pred).tolist())

```

The full vocabulary is the same as the [top-level predicates](predicates.md)
— [`intersects`][gometry.intersects] (the default), [`contains`][gometry.contains], [`contains_properly`][gometry.contains_properly], [`covers`][gometry.covers],
[`within`][gometry.within], [`covered_by`][gometry.covered_by], [`equals`][gometry.equals], [`touches`][gometry.touches], [`crosses`][gometry.crosses], [`overlaps`][gometry.overlaps], plus the
metric [`dwithin`][gometry.dwithin]. Only [`disjoint`][gometry.disjoint] is rejected: it matches everything far
away, which no envelope index can accelerate.

Topological `query`, `join`, and `self_join` calls accept only omitted or
`None` distance, metric, and unit controls; those options do not change a
topological predicate.

For distance predicates, pass `distance=` and choose a measurement metric when
the default is not the one you need:

```python exec="on" source="block" result="text"
import gometry as gm

pts = gm.points([21.0, 21.5, 30.0], [52.0, 52.1, 52.0], space=gm.Space(crs=4326))
idx = gm.SpatialIndex(pts)
probe = gm.Point(21.0, 52.0, space=gm.Space(crs=4326))

print(
    "within 1 coordinate unit:",
    idx.query(probe, predicate="dwithin", distance=1.0, metric="cartesian").tolist(),
)

```

Distance `metric=` follows the rules in [CRS, units & measurement](crs.md).
`metric="cartesian"` requires Planar Space and measures coordinates in their
plane;
`metric=gm.Sphere()` or `metric=gm.Sphere(radius)` selects a spherical metric
for a geographic CRS. `unit="meters"` converts compatible linear units without
changing the selected metric; coordinate-plane measurement is selected with
`metric="cartesian"`. `candidates` applies the same metric to
an explicit distance expansion. Without `distance=`, it remains a model-envelope
prefilter and accepts only omitted or `None` metric and unit controls.

Distance-based shape queries use the selected metric for conservative
bounding-box pruning as well as exact refinement. For example, a small-radius
sphere can admit a distant longitude spelling that the CRS ellipsoid would
exclude:

```python exec="on" source="block" result="text"
import gometry as gm

space = gm.Space(crs=4326, model="planar")
query = gm.LineString([(0, 0), (0.01, 0)], space=space)
index = gm.SpatialIndex([gm.Point(90, 0, space=space)])
sphere = gm.Sphere(radius=1_000)

print(index.candidates(query, distance=2_000, metric=sphere).tolist())
print(index.query(query, predicate="dwithin", distance=2_000, metric=sphere).tolist())
print(index.nearest(query, max_distance=2_000, metric=sphere).tolist())

```

`dwithin` accepts a positive-infinite threshold and matches only
non-empty geometries. On a geographic CRS, `dwithin` raises `CRSError` if the
accumulated evaluation work limit cannot certify whether a present pair is
within the radius; it does not report an unresolved pair as `False`. The [CRS
guide](crs.md#geographic-point-to-segment-accuracy) describes its numerical
accuracy and failure behavior. Successful array results keep one boolean per input pair, and missing
rows and present empty geometries remain in their positions as `False`.

## Nearest neighbors

[`idx.nearest`][gometry.SpatialIndex.nearest] finds the `k` closest indexed geometries to a query
geometry and returns their handles (nearest first). It uses the same
`metric=` selection as distance-based `query` and `candidates`; `unit=` controls
compatible output units without changing the measuring surface.

```python exec="on" source="block" result="text"
import gometry as gm

stations = gm.points([21.0, 21.05, 22.0, 19.0], [52.0, 52.02, 53.0, 51.0], space=gm.Space(crs=4326))
idx = gm.SpatialIndex(stations)
me = gm.Point(21.01, 52.0, space=gm.Space(crs=4326))

ids = idx.nearest(me, k=2, unit="meters")
print("nearest 2 indices (closest first):", ids.tolist())

```

For geographic point pairs, nearest queries use ellipsoidal geodesic distance.
For linework and filled geometries, they measure the represented curves and
selected regions in the shared Space. Conservative model-aware bounds may prune
candidates; refined distances determine the returned order.

- `max_distance=` caps the search radius.
- `return_distance=True` returns `(indices, distances)` for a scalar query or
  `(matches, distances)` for an array query; scalar `indices` is a read-only
  `int64` NumPy array, array `matches` is CSR [`ListArray`][gometry.ListArray], and `distances` is a
  read-only `float64` NumPy array aligned with the ids.
- For array queries, missing input rows are `None` groups; present queries with
  no indexed match are empty groups.
- `exclusive=True` skips candidates structurally equal to the query and returns the
  nearest other features:

```python exec="on" source="block" result="text"
import gometry as gm

stations = gm.points([21.0, 21.05, 22.0], [52.0, 52.02, 53.0], space=gm.Space(crs=4326))
idx = gm.SpatialIndex(stations)

for i, station in enumerate(list(stations)):
    nearest_other = idx.nearest(station, exclusive=True)[0]
    print(f"station {i} → nearest other station {nearest_other}")

```

The top-level function [`gm.nearest(geometry, values, k=..., unit=...)`][gometry.nearest] builds an
index for one-shot queries.

## Measure candidate selectivity

Compare the number of bounding-box candidates with the exact result for the
same query and predicate:

```python exec="on" source="block" result="text"
import gometry as gm

q = gm.box(0.0, 0.0, 1.0, 1.0)
geoms = gm.GeometryArray([
    gm.box(0.2, 0.2, 0.8, 0.8),
    gm.Polygon([(0.5, 2.0), (2.0, 2.0), (2.0, 0.5)]),
    gm.box(0.9, 0.9, 1.6, 1.6),
    gm.box(3.0, 3.0, 4.0, 4.0),
])
idx = gm.SpatialIndex(geoms)

candidate_count = len(idx.candidates(q))
refined_count = len(idx.query(q, predicate="intersects"))
print(f"candidates: {candidate_count} → refined intersects: {refined_count}")

```

A large candidate count relative to the refined count means the envelopes are
not selective; large sparse multipolygons are a common cause.

## Joins: many-to-many done right

[`gm.join`][gometry.join] returns every matching pair across two collections. It
runs the bbox prefilter and exact refine in Rust and returns a
`(left, right)` pair of read-only `int64` NumPy columns. Zipping the columns
produces row pairs.

```python exec="on" source="block" result="text"
import gometry as gm

points = gm.points([21.0, 30.0, 21.5], [52.0, 52.0, 52.1], space=gm.Space(crs=4326))
areas = gm.GeometryArray([
    gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326)),
    gm.box(29.0, 51.0, 31.0, 53.0, space=gm.Space(crs=4326)),
])

left, right = gm.join(points, areas, predicate="within")
print("matched (point, area) pairs:", list(zip(left.tolist(), right.tolist(), strict=True)))
for li, ri in zip(left, right, strict=True):
    print(f"point {li} within area {ri}")

```

`join` refines to exact predicates. Use `distance=`/`unit=` for a
`predicate="dwithin"` join. For a direct index query, compare
`len(idx.candidates(q))` with `len(idx.query(q, predicate=...))` to measure the
candidate superset and its exact refinement. Geographic `dwithin` refinement
raises `CRSError` if the point-edge search exhausts its budget without proving
the threshold result.

!!! note "Many-to-many query cost"
    The brute-force `for a in polys: for b in points: if gm.contains(a, b)` pattern is
    O(N·M). `gm.join` builds and queries
    an index in Rust, then refines candidates exactly. Its cost is driven by
    bounding-box selectivity and candidate count; worst-case overlap can still
    approach O(N·M). Vectorized predicates reject mismatched non-scalar lengths;
    `join` returns the many-to-many result.

## Insert and remove

An index is mutable, and its integer handles identify live rows. Lookup and
removal accept non-negative integer-index handles and reject `bool`.
`idx.get(handle, default)` returns `default` for an unknown or removed handle;
negative and non-index inputs raise. Membership checks return `False` for
non-index probes.

[`insert`][gometry.SpatialIndex.insert] appends a geometry in the index's frame,
and [`remove`][gometry.SpatialIndex.remove] removes a row by
handle. Queries include inserted rows and exclude removed ones without
renumbering the remaining handles.

Batch insertion rejects empty geometries and GeometryArrays containing missing
rows. It validates the complete input and frame before changing the index, so
input-validation errors leave its rows and frame unchanged.

```python exec="on" source="block" result="text"
import gometry as gm

pts = gm.points([21.0, 30.0], [52.0, 52.0], space=gm.Space(crs=4326))
idx = gm.SpatialIndex(pts)
print("bulk rows:", len(idx))
handle = idx.insert(gm.Point(21.5, 52.1, space=gm.Space(crs=4326)))
print("after insert:", len(idx), "| handle:", handle)
print("nearest:", idx.nearest(gm.Point(21.0, 52.0, space=gm.Space(crs=4326)), k=2, metric="cartesian").tolist())
idx.remove(handle)
print("after remove handle", handle, "→ nearest still works:",
      idx.nearest(gm.Point(21.0, 52.0, space=gm.Space(crs=4326)), k=2, metric="cartesian").tolist())

```

### Equality and serialization

`SpatialIndex` compares like a mapping: equality uses its live handle-to-geometry
contents, including after removals. It is mutable and unhashable.

Pickling preserves live handles and prior insertions and removals, rebuilding
the search structure on load. For portable storage, keep the source geometries
as [WKB or EWKB](../ecosystem/text-formats.md) and construct a new index.

## See also

- [Predicates](predicates.md) — the exact relationships [`query`][gometry.SpatialIndex.query] refines with.
- [Discrete grids](grids.md) — cell coverages as another candidate layer.
- [Arrays & performance](arrays.md) — array query → [`ListArray`][gometry.ListArray], vectorized refine.
- [API: SpatialIndex][gometry.SpatialIndex] ·
  [SpatialIndex.candidates][gometry.SpatialIndex.candidates] ·
  [SpatialIndex.query][gometry.SpatialIndex.query] ·
  [SpatialIndex.nearest][gometry.SpatialIndex.nearest] ·
  [join][gometry.join]

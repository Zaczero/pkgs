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
viewport in EPSG:3857 map units (meters), not ground distances.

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

### Filter database or file partitions

If the data is in memory, use [`SpatialIndex.query`][gometry.SpatialIndex.query]
directly. If you have to choose which files or row groups to read first, store
[`page.total_index_windows`][gometry.GeometryArray.total_index_windows] for each
physical page. A page may contain several grid keys, or none. Summarize the
**actual stored geometries** after any rounding, not the cells they fall in.

At query time, compare [`area.index_windows`][gometry.Geometry.index_windows]
with those stored windows in the same `Space`. Each window is an ordinary
`(minx, miny, maxx, maxy)` rectangle, even across the antimeridian. A page
can have two windows, so keep it if **any** pair overlaps, including edges.
Read each selected page once and check its actual rows:

```python exec="on" source="block" result="text"
import gometry as gm

chart = gm.Space(crs=4326, model='chart')
pages = [
    gm.points([179, -179], [20, 23], space=chart),
    gm.points([0, 1], [20, 21], space=chart),
]
stored = [page.total_index_windows for page in pages]
area = gm.box(178, 19, -178, 21, space=chart)
query = area.index_windows

for i, windows in enumerate(stored):
    if any(x0 <= r and x1 >= l and y0 <= t and y1 >= b
           for x0, y0, x1, y1 in windows for l, b, r, t in query):
        page = pages[i]  # Read this page from storage.
        print('page:', i, 'covered:', gm.covers(area, page).tolist())
```

Only page 0 is read. Its first point is covered, the second is not. In SQL,
use the same four inclusive comparisons and select distinct **page IDs**,
not distinct feature IDs. Preserve duplicate rows when refining.

- Store the Space, including epoch, and tie summaries to a data snapshot.
  Recompute on replacement or append. Scan pages with absent, incomplete
  or stale summaries. A known `()` means only empty or missing rows.
- Use these windows on **both** sides, not raw coordinate extrema. They
  account for curved edges, seam aliases and the full longitude range at
  a pole. Keep binary64 endpoints or round outwards.
- This filter is for topological contact, not proximity or disjointness.
  For distances, use [`candidates`][gometry.SpatialIndex.candidates] with
  `distance=` or [`query`][gometry.SpatialIndex.query] with `predicate='dwithin'`.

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
- `ties=True` includes every match at the k-th computed distance. For example,
  a Cartesian point query returns both directions of a two-way street when the
  two nearest lines have exactly reversed coordinates. Nearby distances are
  not grouped by a tolerance.
- `return_distance=True` returns `(indices, distances)` for a scalar query or
  `(matches, distances)` for an array query; scalar `indices` is a writable
  `int64` NumPy array, array `matches` is CSR [`ListArray`][gometry.ListArray], and `distances` is a
  writable `float64` NumPy array aligned with the ids.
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

### Keep both directions of the nearest street

A stop can match two directed edges or none within the search radius.
Use `matches.to_pairs()` to get the original stop and edge positions for
each distance. Zipping the distances with the input stops would mislabel them.

```python exec="on" source="block" result="text"
import gometry as gm

# Local planar coordinates in meters
street = [(0, 0), (40, 0)]
edges = [gm.LineString(street), gm.LineString(street[::-1])]
edge_ids = [(17, 42, 0), (42, 17, 0)]  # (u, v, key)
stops = gm.points([5, 10, 30], [8, 3, 1])
matches, meters = gm.nearest(
    stops, edges, metric="cartesian", max_distance=3,
    ties=True, return_distance=True,
)
i, j = matches.to_pairs()
for stop, edge, distance in zip(i, j, meters, strict=True):
    print(f"stop {stop} → {edge_ids[edge]}: {distance} m")
```

Stop 0 has no match; stop 1 is exactly at the inclusive radius. The cutoff
and ties here use computed binary64 distances, not rounded display values.
Distance alone cannot decide which direction a rider needs.

Start from an OSMnx graph `G` and a GeoPandas point GeoSeries `stops`
in the same projected CRS with meter units. Cartesian
distances on longitude and latitude would be in degrees. Store each edge's
full `(u, v, key)` tuple from the MultiIndex to distinguish parallel edges:

```python title="partial: match projected stops to OSMnx edges"
import gometry as gm
import osmnx as ox
import pandas as pd

roads = ox.graph_to_gdfs(G, nodes=False)
matches, meters = gm.nearest(
    gm.from_geopandas(stops), gm.from_geopandas(roads.geometry),
    metric="cartesian", max_distance=3, ties=True, return_distance=True,
)
i, j = matches.to_pairs()
result = pd.DataFrame({
    "stop": stops.index.take(i),
    "edge": roads.index.take(j).to_list(),
    "meters": meters,
})
```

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
`(left, right)` pair of writable `int64` NumPy columns. Zipping the columns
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

### Find neighboring polygons once per pair

For a polygon coverage, [`self_join`][gometry.SpatialIndex.self_join] with
`touches` counts both shared corners and shared borders (queen adjacency).
To require a shared border (rook adjacency), filter envelope candidates with
the DE-9IM pattern for disjoint interiors and a one-dimensional boundary
intersection. `query` would already test `intersects` by default.

```python exec="on" source="block" result="text"
import gometry as gm

cells = gm.GeometryArray([
    gm.box(0, 0, 1, 1), gm.box(1, 0, 2, 1), gm.box(1, 1, 2, 2),
])
idx = gm.SpatialIndex(cells)
left, right = idx.self_join(predicate="touches")
print("queen:", list(zip(left.tolist(), right.tolist(), strict=True)))

i, j = idx.candidates(cells).to_pairs()
once = i < j
i, j = i[once], j[once]
border = gm.relate_pattern(cells[i], cells[j], "F***1****")
print("rook:", list(zip(i[border].tolist(), j[border].tolist(), strict=True)))
```

Cells 0 and 2 meet only at a corner. Neither rule accepts overlapping
interiors, even if vertices coincide. For a directed neighbor list, include
each pair in both orders and keep the original rows to identify isolates.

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

Batch insertion rejects missing rows and empty geometries. Every row must match
the index's exact Space, including the model even for points. An iterator stops
at the first invalid row. A rejected input adds no rows, consumes no handles and
leaves the index's Space unchanged. An empty column's declared Space must match
a bound index, but inserting it into a fresh index leaves that index unbound.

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
- [Discrete grids](grids.md) — cell assignment, geometric coverage and partitioning.
- [Arrays & performance](arrays.md) — array query → [`ListArray`][gometry.ListArray], vectorized refine.
- [API: SpatialIndex][gometry.SpatialIndex] ·
  [SpatialIndex.candidates][gometry.SpatialIndex.candidates] ·
  [SpatialIndex.query][gometry.SpatialIndex.query] ·
  [SpatialIndex.nearest][gometry.SpatialIndex.nearest] ·
  [join][gometry.join]

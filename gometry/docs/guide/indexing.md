---
description: Spatial indexing and joins in gometry — bbox candidates vs exact query refinement, nearest neighbors, mutable handles, and many-to-many joins.
---

# Spatial indexing & joins

[`gm.SpatialIndex`][gometry.SpatialIndex] builds an in-memory R-tree over
geometry envelopes in a single shared frame ([`crs`][gometry.SpatialIndex.crs],
[`epoch`][gometry.SpatialIndex.epoch]). `candidates`, `query`, `nearest`, and
`join` accept scalars, [`GeometryArray`][gometry.GeometryArray]s, or iterables
of `Geometry | None` (preserving missing query rows as `None` groups).

| Workload | Recommended tool |
| --- | --- |
| One geometry probed against many candidates | Call the predicate directly — a geometry indexes itself automatically after its first few probes |
| Many geometries queried repeatedly | Build [`gm.SpatialIndex(values)`][gometry.SpatialIndex], then call [`query(..., predicate=...)`][gometry.SpatialIndex.query] |
| Bounding-box prefilter only | [`SpatialIndex.candidates`][gometry.SpatialIndex.candidates] |
| Two collections matched many-to-many | [`gm.join(left, right, predicate=...)`][gometry.join] |
| Connected components under a spatial predicate | Build a pair graph via `gm.join` / [`SpatialIndex.self_join`][gometry.SpatialIndex.self_join], then run graph components in `scipy.sparse` or NetworkX |

## Candidates vs query

[`idx.candidates(q)`][gometry.SpatialIndex.candidates] returns bounding-box
matches; [`idx.query(q, predicate=...)`][gometry.SpatialIndex.query] refines
candidates with an exact geometry predicate. Both return ascending row handles
(removing rows never renumbers remaining handles). Scalar queries return a flat
`int64` NumPy array; array queries return a [`ListArray`][gometry.ListArray] of
`int64` arrays (`None` for missing query rows; empty row for no matches).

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

cands = idx.candidates(query)
hits = idx.query(query, predicate="intersects")
print("candidates (bbox):", cands.tolist(), "| exact intersects:", hits.tolist())
```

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
    alt='Rows 0, 1, and 2 overlap the query envelope; exact intersects keeps rows 0 and 2 and drops diagonal triangle 1.',
    labels={
        'candidate': 'candidate envelopes',
        'result': 'exact matches',
        'excluded': 'bbox false positive',
        'source': 'never a candidate',
    },
))
```

On geographic CRSs, candidate envelopes use the CRS-native longitude period and
pole, so alternate longitude spellings and antimeridian crossings are matched
before exact predicate refinement:

```python exec="on" source="block" result="text"
import gometry as gm

# EPSG:4807 uses grads (north pole = 100, full turn = 400).
source = gm.Point(0.0, 100.0, crs=4807)
alias = gm.Point(200.0, 100.0, crs=4807)
index = gm.SpatialIndex([source])
print("candidates:", index.candidates(alias).tolist(), "| intersects:", index.query(alias, predicate="intersects").tolist())
```

## Predicates and `dwithin`

`query` accepts every [spatial predicate](predicates.md) except `disjoint`
(default `'intersects'`), plus `'dwithin'` with `distance=` and `unit=`. Operand
order is always `predicate(query_geom, indexed_row)` — so
`SpatialIndex(polygons).query(point, predicate="within")` tests
`gm.within(point, polygon)`.

```python exec="on" source="block" result="text"
import gometry as gm

pts = gm.points([21.0, 21.5, 30.0], [52.0, 52.1, 52.0], crs=4326)
idx = gm.SpatialIndex(pts)
box = gm.box(20.0, 51.0, 22.0, 53.0, crs=4326)
print("contains:", idx.query(box, predicate="contains").tolist())
print("dwithin 1 deg:", idx.query(gm.Point(21.0, 52.0, crs=4326), predicate="dwithin", distance=1.0, unit="planar").tolist())
```

`dwithin` follows [CRS unit rules](crs.md#measurement-and-unit). On geographic
CRSs, `dwithin` raises `CRSError` if its bounded point-edge search cannot
certify the threshold rather than returning `False` (see
[numerical tolerances](../about/internals.md#ellipsoidal-geodesic-domain-and-search-tolerances)).

## Nearest neighbors

[`idx.nearest(q, k=1, *, max_distance=None, return_distance=False, exclusive=False, unit=None)`][gometry.SpatialIndex.nearest]
returns the `k` closest row handles (nearest first), using ellipsoidal geodesics
for geographic point pairs and closed chart-edge support for geographic shapes
with sound geodesic lower-bound pruning. Use [`gm.nearest`][gometry.nearest] for
one-shot queries.

- `return_distance=True` returns `(indices, distances)` (scalar) or
  `(matches, distances)` (array `ListArray` + aligned `float64` array).
- `exclusive=True` skips candidates structurally equal to the query.

```python exec="on" source="block" result="text"
import gometry as gm

stations = gm.points([21.0, 21.05, 22.0, 19.0], [52.0, 52.02, 53.0, 51.0], crs=4326)
idx = gm.SpatialIndex(stations)
ids, dists = idx.nearest(gm.Point(21.01, 52.0, crs=4326), k=2, return_distance=True, unit="meters")
print("nearest ids:", ids.tolist(), "| meters:", [round(d) for d in dists])
print("nearest other to 0:", idx.nearest(stations[0], exclusive=True).tolist())
```

## Measure candidate selectivity

Compare `len(idx.candidates(q))` with `len(idx.query(q, predicate=...))` to
check envelope selectivity; large sparse multipolygons are a common source of
high false-positive ratios.

## Spatial joins

[`gm.join(left, right, predicate="intersects", ...)`][gometry.join] runs bbox
prefilter and exact predicate refinement in Rust and returns a `(left, right)`
pair of read-only `int64` NumPy arrays (supporting `distance=`/`unit=` for
`'dwithin'`). Join cost depends on envelope selectivity; heavily overlapping
envelopes can approach `O(N·M)`.

```python exec="on" source="block" result="text"
import gometry as gm

points = gm.points([21.0, 30.0, 21.5], [52.0, 52.0, 52.1], crs=4326)
areas = gm.GeometryArray([
    gm.box(20.0, 51.0, 22.0, 53.0, crs=4326),
    gm.box(29.0, 51.0, 31.0, 53.0, crs=4326),
])
left, right = gm.join(points, areas, predicate="within")
print("pairs (point, area):", list(zip(left.tolist(), right.tolist(), strict=True)))
```

## Mutation, equality, and pickling

`SpatialIndex` is mutable and unhashable, keyed by stable integer handles.
[`insert`][gometry.SpatialIndex.insert] appends a geometry (or dense batch,
validated atomically before mutation; empty or missing rows are rejected),
[`remove(handle)`][gometry.SpatialIndex.remove] deletes a live handle without
renumbering others, and `idx.get(handle, default)` looks up a handle safely.

```python exec="on" source="block" result="text"
import gometry as gm

idx = gm.SpatialIndex(gm.points([21.0, 30.0], [52.0, 52.0], crs=4326))
h = idx.insert(gm.Point(21.5, 52.1, crs=4326))
print("len after insert:", len(idx), "| handle:", h)
idx.remove(h)
print("len after remove:", len(idx), "| nearest:", idx.nearest(gm.Point(21.0, 52.0, crs=4326), unit="planar").tolist())
```

Equality compares live handle-to-geometry mappings. Pickling preserves live
handles and geometries and rebuilds the tree on load; for portable storage,
store source geometries as WKB/GeoParquet and rebuild the index.

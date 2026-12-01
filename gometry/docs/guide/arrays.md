---
description: Packed GeometryArray columns, broadcasting, missing rows, ragged ListArray outputs, and bulk ingestion in gometry.
---

# Arrays & performance

Every unary method and binary free function operates on whole
[`GeometryArray`][gometry.GeometryArray] columns in Rust, returning read-only
[NumPy](https://numpy.org/) arrays or packed geometry/list containers without
Python per-row loops.

| Call shape | Input | Output |
| --- | --- | --- |
| `geom.area` / `arr.area` | scalar / array | `float` / `float64` ndarray |
| `geom.buffer(d)` / `arr.buffer(d)` | scalar / array | <code>Polygon \| MultiPolygon</code> / `GeometryArray` |
| `gm.contains(poly, pt)` / `gm.contains(poly, pts)` | scalar / scalar × array | `bool` / `bool_` ndarray |
| `arr.bounds` | array | `(n, 4)` `float64` ndarray (`nan` for empty/missing) |
| `idx.query(scalar)` / `idx.query(arr)` | scalar / array | `int64` ndarray / [`ListArray`][gometry.ListArray] of `int64` |
| `gm.join(a, b)` | two arrays | `(left, right)` pair of `int64` ndarrays |
| `gm.nearest_points(a, b)` | arrays | `(left, right)` pair of point `GeometryArray`s |

Text (`to_wkt`), bytes (`to_wkb`), and diagnostics (`validate`) return Python
lists when no dense ndarray shape fits.

## `GeometryArray` and packed constructors

[`GeometryArray`][gometry.GeometryArray] stores geometries in native columnar
buffers with one shared CRS and epoch for the whole column. Prefer plural
constructors ([`gm.points`][gometry.points],
[`gm.line_strings`][gometry.line_strings], [`gm.polygons`][gometry.polygons],
[`gm.boxes`][gometry.boxes]) and batch parsers ([`from_wkb`][gometry.from_wkb],
[`from_wkt`][gometry.from_wkt], [`from_geojson`][gometry.from_geojson]) over
building Python geometry lists:

```python exec="on" source="block" result="text"
import gometry as gm

pts = gm.points([21.0, 22.0, 23.0], [52.0, 52.5, 53.0], z=[100.0, 150.0, 200.0], crs=4979)
print("len:", len(pts), "| crs:", pts.crs, "| common axes:", pts.common_coordinate_axes)
print("total_bounds:", pts.total_bounds)
```

[`total_bounds`][gometry.GeometryArray.total_bounds] returns `(minx, miny, maxx, maxy)`
(or `None` when empty), reporting `minx > maxx` for antimeridian-crossing
geographic arrays. [`coordinate_axes`][gometry.GeometryArray.coordinate_axes]
gives each row's layout (`None` for missing rows), while
[`common_coordinate_axes`][gometry.GeometryArray.common_coordinate_axes] reports
the shared layout across present rows or `None` when layouts differ.

### Indexing, slicing, and element types

[`GeometryArray`][gometry.GeometryArray], [`CellArray`][gometry.CellArray],
[`H3VertexArray`][gometry.H3VertexArray], and [`H3EdgeArray`][gometry.H3EdgeArray]
share one 1-D indexing contract:

- An integer (`__index__`, excluding `bool`) or 0-D integer NumPy scalar returns
  one typed element (`None` for a missing row).
- A slice, 1-D integer sequence/ndarray, or boolean mask returns a container of
  the same family.
- NumPy selectors with rank greater than 1 raise `TypeError`.

`GeometryArray` is generic over its element type: `gm.points(...)` has static
type `GeometryArray[Point]`, heterogeneous arrays widen to
`GeometryArray[Geometry]`, and nullable arrays carry `| None`. Methods preserve
narrowed types (`points.buffer(...)` returns `GeometryArray[Polygon]`).

```python exec="on" source="block" result="text"
import gometry as gm

arr = gm.GeometryArray([gm.Point(i, i) for i in range(5)])
print("scalar:", type(arr[0]).__name__, arr[0].x, "| slice:", type(arr[1:4]).__name__, len(arr[1:4]))
```

For NumPy coordinate views and `to_numpy()`, see
[NumPy arrays & coordinates](../ecosystem/numpy.md). For Jupyter SVG/lonboard
previews, see [Notebooks & visualization](../ecosystem/visualization.md). For
typed cell columns, see [Grids & geocodes](grids.md#cells-and-cellarray).

## Broadcasting

Binary free functions accept exact length-preserving shapes and refuse implicit
Cartesian products:

| Left | Right | Result |
| --- | --- | --- |
| scalar | array (`n`) | array (`n`) |
| array (`n`) | scalar | array (`n`) |
| array (`n`) | array (`n`) | pairwise (`n`) |
| array (`n`) | array (`m`), `n != m` | raises [`GeometryError`][gometry.GeometryError] |

```python exec="on" source="block" result="text"
import gometry as gm

polys = gm.GeometryArray([
    gm.box(20.0, 51.0, 22.0, 53.0, crs=4326),
    gm.box(29.0, 51.0, 31.0, 53.0, crs=4326),
])
pts = gm.points([21.0, 30.0], [52.0, 52.0], crs=4326)

print("scalar × array:", gm.contains(polys[0], pts).tolist())
print("pairwise:", gm.contains(polys, pts).tolist())
```

For many-to-many matching across collections, use [`gm.SpatialIndex`][gometry.SpatialIndex]
or [`gm.join`][gometry.join] (see [Spatial indexing & joins](indexing.md)).

## Missing rows

`None` is a missing row; a typed empty geometry (`POINT Z EMPTY`) is a present
value with zero coordinates. Dense arrays carry no missing-row mask; arrays with
`None` rows preserve missingness natively through slicing, fancy indexing,
operations, pickle, Arrow, GeoParquet, and dataframe adapters without
downgrading homogeneous GeoArrow columns to WKB.

| Output kind | Missing-row behavior |
| --- | --- |
| Predicates | `False` |
| Floating measures & bounds | `NaN` |
| Integer metadata (e.g., `topological_dimension`, `spatial_key`) | Sentinel (`-1`, `0`) — check [`is_missing`][gometry.GeometryArray.is_missing] |
| Row-aligned geometries & ragged groups (`parts`, `query`) | Missing (`None`) |
| Aggregates (`union_all`, `total_bounds`) | Skipped |
| Exports (`to_wkt`, `to_wkb`, Arrow) | `None` / Arrow null |

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm

geoms = gm.GeometryArray([gm.Point(1, 1), None, gm.from_wkt("POINT EMPTY")])
print("is_missing:", geoms.is_missing.tolist(), "| areas:", geoms.area.tolist())
print("coords:", np.asarray(geoms.coords).tolist(), "| row_index:", geoms.coords.row_index.tolist())
```

`arr.coords` flattens vertices across present rows only; use
[`arr.coords.row_index`][gometry.Coordinates.row_index] to map vertices back to
source rows. Convert nullable arrays to dense with
[`drop_missing()`][gometry.GeometryArray.drop_missing] or
[`fill_missing(value)`][gometry.GeometryArray.fill_missing] before passing them
to APIs that require dense input ([`SpatialIndex`][gometry.SpatialIndex],
[`GeometryCollection`][gometry.GeometryCollection]).

## `ListArray` (ragged results)

Operations that produce a variable number of items per row — array
[`SpatialIndex.query`][gometry.SpatialIndex.query], [`GeometryArray.parts`][gometry.GeometryArray.parts],
array grid covers, and grouped [`line_interpolate`][gometry.GeometryArray.line_interpolate]
— return a [`ListArray`][gometry.ListArray] storing a flat
[`.values`][gometry.ListArray.values] payload (`int64`/`float64` ndarray,
`GeometryArray`, or `CellArray`) and CSR [`.offsets`][gometry.ListArray.offsets]
(plus [`.counts`][gometry.ListArray.counts] and
[`.is_missing`][gometry.ListArray.is_missing]). A missing source row maps to
`None`; a present row with zero results maps to an empty slice.

Construct reusable ragged inputs directly with `ListArray(values, offsets, missing=...)`
(offsets start at `0` and end at `len(values)`; missing rows must have empty
offset windows):

```python exec="on" source="block" result="text"
import gometry as gm

pts = gm.points([21.0, 30.0, 40.0], [52.0, 52.0, 52.0], crs=4326)
zones = gm.GeometryArray([
    gm.box(20.0, 51.0, 22.0, 53.0, crs=4326),
    gm.box(29.0, 51.0, 31.0, 53.0, crs=4326),
])
groups = gm.SpatialIndex(pts).query(zones, predicate="contains")
print("rows:", len(groups), "| offsets:", groups.offsets.tolist(), "| hits:", [g.tolist() for g in groups])
```

## Batching and bulk ingest

- **Repeated probes on one geometry** — call the predicate directly; a geometry
  indexes itself automatically after its first few probes (no `prepare()` step).
- **Many-to-many queries** — build a [`SpatialIndex`][gometry.SpatialIndex] or
  call [`gm.join`][gometry.join] instead of nested loops.
- **Elementwise array identity** — use [`gm.equals_identical(a, b)`][gometry.equals_identical]
  (`a == b` compares whole arrays and returns one `bool`).
- **Pass raw strings/bytes to batch parsers** — `gm.from_geojson(raw_str)`
  parses directly in Rust without `json.loads` overhead, returning a validated
  [`Features`](features.md) snapshot for FeatureCollections; `gm.from_wkb(blobs)`
  and `gm.from_wkt(texts)` decode whole batches in one call. For huge files,
  stream bounded batches at the file/database layer.

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm

wkb = gm.points([0.0, 1.0, 2.0], [50.0, 51.0, 52.0], crs=4326).to_wkb(include_srid=True)
geoms = gm.from_wkb(wkb)
dest = geoms.destination(np.array([90.0, 180.0, 270.0]), np.array([1000.0, 2000.0, 3000.0]))
bounds = gm.crs_transform_bounds(4326, 3857, [(0, 50, 1, 51), (1, 51, 2, 52)])
print("decoded:", len(geoms), "| dest:", dest.geometry_type, "| bounds shape:", bounds.shape)
```

For bulk interchange with pandas, Polars, GeoPandas, Arrow, and GeoParquet, see
[DataFrames](../ecosystem/dataframes.md) and [Arrow & storage](../ecosystem/arrow.md).

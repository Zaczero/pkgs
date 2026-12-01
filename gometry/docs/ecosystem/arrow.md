---
description: Arrow C Data Interface, GeoArrow interchange, dependency-free PyCapsules, and GeoParquet storage in gometry.
---

# Arrow & storage

Exchange geometry columns via [GeoArrow](https://geoarrow.org/), store feature
tables in [GeoParquet](https://geoparquet.org/), or export cell IDs as Arrow
columns. Install PyArrow support for `to_arrow()` and GeoParquet I/O:

```bash
uv add "gometry[arrow]"
```

Consumers speaking the [Arrow PyCapsule protocol](#arrow-pycapsules-without-pyarrow)
can import/export without PyArrow installed.

## GeoArrow round-trip

[`to_arrow()`][gometry.GeometryArray.to_arrow] and
[`gm.from_arrow()`][gometry.from_arrow] round-trip geometry columns with CRS and
coordinate epoch metadata intact:

```python exec="on" source="block" result="text"
import gometry as gm

arr = gm.GeometryArray([gm.Point(21.0, 52.0, crs=4326), gm.Point(22.0, 52.0, crs=4326)])
ga = arr.to_arrow()
restored = gm.from_arrow(ga)
print("type:", ga.type, "| crs:", restored.crs.to_authority(), "| wkt:", restored.to_wkt())
```

### Geographic drawings

GeoArrow and GeoParquet use literal planar edges. Typed conversion adapts
geographic geometries by canonicalizing longitude aliases, splitting seam
crossings (which can promote single-part rows to multipart), and adding finite
pole closures on export, or subdividing long literal edges on import. Original
Z/M values survive; inserted export seam vertices use ellipsoidal source
arclength while import vertices use affine wire interpolation. Use
[raw WKT/WKB](text-formats.md) when you need literal stored coordinates without
typed geographic adaptation.

## Feature tables

[`gm.from_arrow`][gometry.from_arrow] returns a
[`GeometryArray`][gometry.GeometryArray] for a geometry column and an immutable
[`Features`][gometry.Features] snapshot for a table, record batch, or stream
provider (no PyArrow required for capsule providers).
[`gm.from_arrow_batches(reader, crs=..., epoch=...)`][gometry.from_arrow_batches]
streams one `Features` snapshot per batch.

```python exec="on" source="block" result="text"
import numpy as np
import pyarrow as pa
import gometry as gm

features = gm.Features.from_columns(
    gm.points([10, 20, 30], [40, 50, 60], crs=3857),
    columns={"name": pa.array(["west", "center", "east"]), "rank": np.array([2, 4, 6], dtype=np.int16)},
    ids=np.array([1000, 1001, 1002], dtype=np.uint64),
)
table = features[[2, 0]].with_columns({"rank": np.array([7, 9], dtype=np.int16)}).to_arrow()
restored = gm.from_arrow(table)
print("names:", list(restored.column("name")), "| IDs:", list(restored.ids), "| rank:", table.schema.field("rank").type)
```

- Input buffers are snapshotted at admission; use
  [`features.materialize()`][gometry.Features.materialize] to detach a small
  selection from larger backing buffers.
- Values without a lossless Python scalar (such as nanosecond timestamps) stay
  wrapped in [`ArrowValue`][gometry.ArrowValue] (supporting `as_py()` when
  lossless and Arrow export).
- Feature IDs use an explicit role recorded in schema metadata
  `gometry:feature_id` — a column merely named `id` stays a regular property
  unless selected with `id_column="fid"` (pass `id_column=None` to import all
  non-geometry columns as properties; pass `geometry="col"` when multiple
  geometry columns exist).

## GeoParquet storage

[`to_geoparquet()`][gometry.GeometryArray.to_geoparquet] (on `Geometry`,
`GeometryArray`, and `Features`) writes GeoParquet files or writable binary
streams (`io.BytesIO`, `pyarrow.NativeFile`);
[`gm.from_geoparquet()`][gometry.from_geoparquet] reads them back as
[`Features`][gometry.Features] preserving CRS, epoch, missing rows, and ID role.

```python exec="on" source="block" result="text"
import tempfile
import gometry as gm

geoms = gm.GeometryArray([gm.Point(21.0, 52.0, crs=4326), None, gm.Point(22.0, 52.5, crs=4326)])
with tempfile.TemporaryDirectory() as tmp:
    path = f"{tmp}/places.parquet"
    geoms.to_geoparquet(path, attributes={"name": ["west", None, "east"]})
    features = gm.from_geoparquet(path)

print("crs:", features.geometries.crs.to_authority(), "| missing:", features.geometries.is_missing.tolist(), "| names:", list(features.column("name")))
```

- **Encodings**: `'wkb'` (default, GeoParquet 1.1 + bbox covering), `'geoarrow'`
  (separated coordinates in GeoParquet 1.1), and `'geometry'` (native Parquet
  `GEOMETRY` with GeoParquet 2.0 metadata). Only `'geometry'` supports M
  ordinates; 1.1 encodings reject M rather than silently dropping it.
- **Spatial reads**: `gm.from_geoparquet(path, bbox=(xmin, ymin, xmax, ymax))`
  prunes with bbox coverings or Parquet row-group statistics, then refines with
  exact intersection (composing with `columns=`, `filters=`, and `row_groups=`).
  Geographic boxes support seam crossings (`west > east`).
- **Streams**: binary streams are supported (seekable for read, writable for
  write) and left open by gometry; text streams are unsupported.

## Arrow PyCapsules without pyarrow

`Geometry` and `GeometryArray` implement `__arrow_c_schema__`,
`__arrow_c_array__`, and `__arrow_c_stream__` with zero optional dependencies.
Cell arrays (`CellArray`, `H3EdgeArray`, `H3VertexArray`) also implement
`__arrow_c_array__`, exporting `uint64` IDs (or UTF-8 tokens for geohash) with
Arrow nulls for missing rows — pass `type=gm.H3Cell` (etc.) when importing IDs
back because primitive Arrow columns do not carry the grid kind.

```python exec="on" source="block" result="text"
import pyarrow as pa
import gometry as gm

values = gm.points([21.0, 22.0], [52.0, 52.5], crs=4326)
schema_cap, array_cap = values.__arrow_c_array__()
print("capsules:", "arrow_schema" in repr(schema_cap), "arrow_array" in repr(array_cap))

cells = gm.CellArray([gm.H3Cell(13.4, 52.5, resolution=7), None])
ids = pa.array(cells)
print("cell IDs:", ids.type, ids.to_pylist(), "| restored:", gm.CellArray(ids.to_pylist(), type=gm.H3Cell).grid)
```

Requested C schemas must match the exported physical layout. Some PyArrow
`DataType` requests strip GeoArrow extension metadata; use `to_arrow()` when the
result must retain GeoArrow extension metadata.

## Native layouts, CRS metadata, and trust boundary

- **Native vs. WKB fallback**: homogeneous XY/XYZ/XYM/XYZM geometry arrays
  without explicit empty multipart members export native GeoArrow separated
  `x`/`y`/`z`/`m` buffers (sharing immutable gometry buffers on export). Mixed
  types, mixed axes, or `GeometryCollection` fall back to GeoArrow WKB. Imports
  always copy and validate foreign memory.
- **CRS and epoch metadata**: GeoArrow and GeoParquet metadata store CRS as
  **PROJJSON**, plus `gometry:crs_definition` (restored after verifying
  equivalence to PROJJSON so exact CRS equality survives round-trips) and an
  extension `epoch` field (not part of the base GeoArrow standard; third-party
  tools may omit both extensions).

### Arrow C capsule trust model

The [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html)
is an ABI trust boundary: producers must supply valid pointers, readable spans,
release callbacks, and quiescent memory during capture. gometry copies and
validates all imported geometry buffers, rejecting malformed schemas, offsets,
validity bitmaps, encodings, and non-finite coordinates. See
[Security & untrusted input](../about/security.md) for untrusted-input posture
and resource limits.

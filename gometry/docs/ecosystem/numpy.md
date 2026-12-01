---
description: NumPy interchange in gometry — read-only typed ndarrays, PEP-3118 inputs, coordinate views, cell ID arrays, and SciPy/scikit-learn handoffs.
---

# NumPy arrays & coordinates

[NumPy](https://numpy.org/) is a core dependency. Every dense numeric bulk
result is a read-only typed `ndarray` (`float64` for measures and coordinates,
`bool_` for predicate masks, `int64` for indices/handles, `uint64` for grid IDs
and space-filling keys).

## Numeric results

```python exec="on" source="block" result="text"
import gometry as gm

zones = gm.GeometryArray([gm.box(i, 0, i + 2, 2) for i in range(4)])
areas = zones.area
mask = gm.intersects(zones, gm.box(0.5, 1, 1.5, 3))
left, right = gm.SpatialIndex(zones).self_join()

print("areas:", areas.dtype, repr(areas))
print("mask:", mask.dtype, repr(mask))
print("pairs:", left.dtype, list(zip(left.tolist(), right.tolist())))
```

Returned arrays are read-only, so `np.asarray(result)` is zero-copy when the
dtype matches. Per-row `bounds` are `(n, 4)` `float64` arrays (`nan` for empty
or missing rows); ragged index queries return [`ListArray`][gometry.ListArray]
of `int64` arrays. Text, bytes, and diagnostics remain Python lists.

Numeric column inputs accept PEP-3118 buffers (converting `float32` to native
`float64` on copy); keep input buffers quiescent until the call returns.

## Coordinate views and matrices

[`geom.coords`][gometry.Coordinates] exposes read-only `float64` columns `.x`,
`.y`, `.z`, and `.m` (`NaN` where Z/M is absent), [`to_dict()`][gometry.Coordinates.to_dict]
for dataframe construction, `np.asarray(coords, dtype=np.float64)` for a dense
`(N, D)` matrix copy, and [`.row_index`][gometry.Coordinates.row_index] to map
flattened array vertices back to source rows. Use
[`coords.select('XY'|'XYZ'|'XYM'|'XYZM')`][gometry.Coordinates.select] to fix a
view's layout without modifying the geometry.

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm

arr = gm.GeometryArray([gm.Point(1, 2), gm.LineString([(0, 0), (1, 1)])])
coords = arr.coords
print("x read-only:", not coords.x.flags.writeable)
print("matrix:", np.asarray(coords, dtype=np.float64).tolist(), "| rows:", coords.row_index.tolist())
```

To replace coordinates in bulk, pass a rank-2 `(N, D)` matrix (or keyword
columns `x=`, `y=`, `z=`, `m=`) to
[`with_coordinates()`][gometry.Geometry.with_coordinates]; see
[Z/M under operations](../guide/geometry.md#zm-under-operations).

## Object arrays, ufuncs, and cell arrays

- **Geometry ↔ object array**: [`arr.to_numpy()`][gometry.GeometryArray.to_numpy]
  and `np.asarray(arr, dtype=object)` materialize an object `ndarray` of
  geometry handles; [`gm.GeometryArray(obj_arr)`][gometry.GeometryArray]
  imports object arrays of geometries or `__geo_interface__` objects.
- **Ufuncs**: `Geometry` and `GeometryArray` set `__array_ufunc__ = None` (so
  numeric ufuncs raise `TypeError` cleanly). `Coordinates` implements `__array__`
  returning a read-only `float64` matrix — ufuncs allocate a new writable result
  and reject `out=matrix`.
- **Cell arrays**: [`CellArray.to_numpy()`][gometry.CellArray.to_numpy] exports
  zero-copy `uint64` IDs for contiguous dense H3/S2/tile arrays, and read-only
  `object` arrays for geohash cells or masked cell arrays (rejecting explicit
  `dtype=uint64` when missing rows are present, or `copy=False` when copying is
  required).

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm

matrix = np.asarray(gm.LineString([(0.0, 1.0), (2.0, 3.0)]).coords)
shifted = np.add(matrix, 1.0)
print("export writeable:", matrix.flags.writeable, "| result writeable:", shifted.flags.writeable)

cells = gm.h3_cells([21.0, 22.0], [52.0, 52.5], resolution=7)
print("cell ids:", cells.to_numpy().dtype, cells.to_numpy().size)
```

For 1-D integer/boolean indexing rules, see
[array indexing](../guide/arrays.md#indexing-slicing-and-element-types).

## Handing off to SciPy and scikit-learn

Extract a projected `float64` coordinate matrix with `np.asarray(..., dtype=np.float64)`
for clustering or interpolation in [SciPy](https://scipy.org/) or
[scikit-learn](https://scikit-learn.org/):

```python exec="on" source="block" result="text"
import numpy as np
import gometry as gm
from sklearn.cluster import KMeans

pts = gm.points([13.35, 13.36, 13.37, 13.50, 13.51, 13.52], [52.48, 52.49, 52.50, 52.51, 52.52, 52.53], crs=4326)
xy = np.asarray(pts.to_crs(pts.estimate_local_crs()).coords, dtype=np.float64)
print("labels:", KMeans(n_clusters=2, n_init=10, random_state=0).fit_predict(xy).tolist())
```

## Python Array API compatibility

gometry implements NumPy's `__array__` and `__array_ufunc__ = None` protocols
and consumes PEP-3118 numeric inputs, but is **not** a
[Python Array API](https://data-apis.org/array-api/) provider (no
`__array_namespace__`).

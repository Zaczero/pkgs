---
description: Typed conversion between GeometryArray or Features and pandas, Polars, or GeoPandas with lazy optional imports.
---

# DataFrames

Convert dataframe columns to [`GeometryArray`][gometry.GeometryArray] or
[`Features`][gometry.Features] for computation, then convert back. Optional
dependencies are imported lazily only when their converter is called.

| Extra | Storage | Into gometry | Out of gometry |
| --- | --- | --- | --- |
| `pandas` (`pandas>=3.0.3`; add `arrow` for GeoArrow `ArrowDtype`) | `GeometryExtensionArray`, GeoArrow `ArrowDtype`, or object Series | [`gm.from_pandas(series)`][gometry.from_pandas] | [`array.to_pandas()`][gometry.GeometryArray.to_pandas], [`features.to_pandas()`][gometry.Features.to_pandas] |
| `polars` | WKB/EWKB `Binary` Series | [`gm.from_polars(series)`][gometry.from_polars] | [`array.to_polars()`][gometry.GeometryArray.to_polars], [`features.to_polars()`][gometry.Features.to_polars] |
| `geopandas` | [Shapely](https://shapely.readthedocs.io/) geometry column | [`gm.from_geopandas(data)`][gometry.from_geopandas] | [`gm.to_geopandas(values)`][gometry.to_geopandas], [`features.to_geopandas()`][gometry.Features.to_geopandas] |

## pandas geometry storage

[`GeometryArray.to_pandas()`][gometry.GeometryArray.to_pandas] wraps native
storage in a `gometry.geometry` extension dtype (and
[`Features.to_pandas()`][gometry.Features.to_pandas] builds a `DataFrame` with
aligned properties and IDs). [`gm.from_pandas()`][gometry.from_pandas] shares
`GeometryExtensionArray` storage without copying; it also imports GeoArrow
`pd.ArrowDtype` columns via [`from_arrow`][gometry.from_arrow] (preserving
chunks, CRS, and epochs) and ordinary `object` Series of geometries, WKB,
GeoJSON mappings, or `__geo_interface__` objects (`None`/`pd.NA` become missing
rows; empty geometries stay values). Use `from_geopandas()` for a `GeoSeries` so
its CRS is preserved.

```python exec="on" source="block" result="text"
import pandas as pd
import pyarrow as pa
import gometry as gm

points = gm.points([21.0, 22.0], [52.0, 52.5], crs=4326)
series = points.to_pandas(name="geometry")
frame = series.to_frame()
frame["buffered"] = gm.from_pandas(series).buffer(500).to_pandas(index=frame.index)

arrow = gm.points([1.0, 2.0], [3.0, 4.0], crs=4326, epoch=2020.0).to_arrow()
arrow_series = pd.Series(pa.chunked_array([arrow]), dtype=pd.ArrowDtype(arrow.type))
obj_series = pd.Series([gm.Point(1, 2), pd.NA, {"type": "Point", "coordinates": [3, 4]}], dtype=object)

print("dtype:", series.dtype, "| cols:", frame.columns.tolist())
print("from ArrowDtype epoch:", gm.from_pandas(arrow_series).epoch)
print("from object Series:", gm.from_pandas(obj_series).to_wkt())
```

pandas operations such as `dropna`, `factorize`, `groupby`, and `value_counts`
work directly on `GeometryExtensionArray`.

## Polars binary storage

[`GeometryArray.to_polars()`][gometry.GeometryArray.to_polars],
[`Features.to_polars()`][gometry.Features.to_polars], and
[`gm.from_polars()`][gometry.from_polars] eagerly batch-encode and decode Polars
`Binary` WKB/EWKB Series without requiring PyArrow (no Polars expression
namespace or `LazyFrame` deferral is registered).

```python exec="on" source="block" result="text"
import gometry as gm

geoms = gm.points([21.0, 22.0], [52.0, 52.5], crs=4326).buffer(500)
series = geoms.to_polars(name="geometry")
restored = gm.from_polars(series)
print("dtype:", series.dtype, "| rows:", series.len(), "| areas:", [round(a) for a in restored.area])
```

EPSG CRSs ride as EWKB SRIDs; non-EPSG CRSs and coordinate epochs require
`drop_crs=True` / `drop_epoch=True` on export and explicit `crs=` / `epoch=` on
[`from_polars`][gometry.from_polars]. Missing rows round-trip as Polars nulls.

## GeoPandas interchange

[`gm.from_geopandas(data)`][gometry.from_geopandas] converts a `GeoSeries` to a
`GeometryArray` or a `GeoDataFrame` to [`Features`][gometry.Features] via
vectorized WKB. [`gm.to_geopandas(values)`][gometry.to_geopandas] (and
`.to_geopandas()` on `GeometryArray`/`Features`) performs the reverse.

```python exec="on" source="block" result="text"
import geopandas as gpd
import gometry as gm

frame = gpd.GeoDataFrame(
    {"fid": [0, 7], "name": ["A", "B"]},
    geometry=gpd.points_from_xy([21.0, 22.0], [52.0, 52.5], crs=4326),
)
features = gm.from_geopandas(frame, id_column="fid")
back = features.to_geopandas()
print(type(back).__name__, len(back), back.crs, "| ids:", list(gm.from_geopandas(back).ids))
```

The feature ID role is recorded in `GeoDataFrame.attrs["gometry:feature_id"]`
(dataframe operations that drop `attrs` require passing `id_column=` again;
indexes and columns named `id` are never guessed). GeoPandas cannot represent
coordinate epochs, so epoch-bearing exports require `drop_epoch=True`. Pass
`features` directly to [`gm.explore(features)`][gometry.explore] for interactive
[lonboard](https://developmentseed.org/lonboard/) maps with aligned attributes.

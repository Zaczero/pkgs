---
description: Typed conversion between GeometryArray and pandas, Polars, or GeoPandas, with lazy optional integrations and pandas dtype discovery.
---

# DataFrames

Convert dataframe columns to [`GeometryArray`][gometry.GeometryArray] for
geometry computation, then attach the results to your dataframe.

| Extra | Storage | Into gometry | Out of gometry |
| --- | --- | --- | --- |
| `pandas` (`gometry[pandas]`, `pandas>=3.0.3`; add `gometry[arrow]` for GeoArrow-backed `ArrowDtype`) | `GeometryExtensionArray`, GeoArrow-backed `ArrowDtype`, or object Series | [`gm.from_pandas(series)`][gometry.from_pandas] | [`array.to_pandas()`][gometry.GeometryArray.to_pandas] |
| `polars` | WKB/EWKB `Binary` Series | [`gm.from_polars(series)`][gometry.from_polars] | [`array.to_polars()`][gometry.GeometryArray.to_polars] |
| `geopandas` | Shapely geometry column | [`gm.from_geopandas(series_or_frame)`][gometry.from_geopandas] | [`gm.to_geopandas(geometry_or_features)`][gometry.to_geopandas] |

Install the adapters you use:

```bash
uv add "gometry[pandas]"
uv add "gometry[arrow]"
uv add "gometry[polars]"
uv add "gometry[geopandas]"
```

## pandas geometry storage

`GeometryArray.to_pandas()` constructs a Series backed by gometry's concrete
extension array. The Series and gometry array share immutable geometry storage,
so `gm.from_pandas()` returns that native column without a WKB round trip.

`from_pandas()` also imports ordinary object Series whose rows are Geometry
objects, WKB buffers, [literal geometry mappings](text-formats.md#__geo_interface__), or objects exposing
`__geo_interface__`. That path constructs geometry rows rather than sharing
the Series' storage. `None`, `pd.NA`, and pandas-recognized missing values
become missing geometry rows; empty geometries remain values. Pass a
GeoSeries directly to `gm.from_pandas` or `gm.GeometryArray` to keep its CRS.
The same applies to a pandas Series or Index backed by a GeoPandas geometry
array. `list(series)` and `frame.iterfeatures()` lose the column CRS before
gometry sees the rows. To keep frame attributes, use `gm.from_geopandas(frame)`.

A GeoArrow column can arrive as a PyArrow array or as a pandas Series, Index
or extension array backed by `pd.ArrowDtype`. `gm.GeometryArray`, `gm.require`
and `gm.SpatialIndex` read its **declared** Space, even for an empty or
all-missing column. `space=` checks that Space; it doesn't relabel a decoded
column. `gm.from_pandas(series)` uses [`from_arrow`][gometry.from_arrow]
for Arrow storage, preserving nulls, dimensions, CRS, edge model and
coordinate epoch. This requires `pyarrow` (`gometry[arrow]`).

Use `gm.from_wkb` for **plain** binary columns, not `geoarrow.wkb` storage.
Even if two columns contain identical bytes, the extension can declare that
the path from 170° to −170° is a short arc across the date line, not a
straight line across the map. `Features.from_columns` keeps a declared
geometry attribute as geometry and an ordinary binary attribute as bytes.

```python exec="on" source="block" result="text"
import pandas as pd

import gometry as gm

points = gm.points([21.0, 22.0], [52.0, 52.5], space=gm.Space(crs=4326))
buffered = points.buffer(500)
series = buffered.to_pandas(name="geometry")
restored = gm.from_pandas(series)
typed = pd.Series([gm.Point(23.0, 53.0, space=gm.Space(crs=4326))], dtype='gometry.geometry')

print("dtype:", series.dtype)
print("registered dtype:", typed.dtype)
print("rows:", len(series))
print("frame:", restored.crs.to_authority())
```

```python exec="on" source="block" result="text"
import pandas as pd
import pyarrow as pa

import gometry as gm

geometry = gm.points([1.0, 2.0], [3.0, 4.0], space=gm.Space(crs=4326, epoch=2020.0))
arrow = geometry.to_arrow()
chunked = pa.chunked_array([arrow.slice(0, 1), arrow.slice(1)])
series = pd.Series(chunked, dtype=pd.ArrowDtype(chunked.type))
restored = gm.from_pandas(series)

print("dtype:", series.dtype)
print(
    "stored CRS definition preserved:",
    restored.crs.definition == geometry.crs.definition,
)
print("epoch:", restored.epoch)
```

```python exec="on" source="block" result="text"
import pandas as pd
import gometry as gm

series = pd.Series(
    [gm.Point(1, 2), pd.NA, {"type": "Point", "coordinates": [3, 4]}],
    dtype=object,
)
geometries = gm.from_pandas(series)
print(geometries.to_wkt())
```

`GeometryDtype` registers as `gometry.geometry` when the pandas adapter is
imported. Use that name with `pandas_dtype`, `Series(..., dtype=...)`, and
`astype(...)`; `array.to_pandas()` remains the direct path from gometry.

Missing rows are native `GeometryArray` state. `None` and
`pd.NA` are missing; an empty geometry is a value. pandas operations such as
`dropna`, `factorize`, `groupby`, and `value_counts` use the extension-array
protocol directly.

To calculate a new column, convert once, compute in gometry, then attach the
result:

```python exec="on" source="block" result="text"
import gometry as gm

points = gm.points([21.0, 22.0], [52.0, 52.5], space=gm.Space(crs=4326))
series = points.to_pandas(name="geometry")
frame = series.to_frame()
geometry = gm.from_pandas(series)
frame["area"] = geometry.area
frame["buffered"] = geometry.buffer(500).to_pandas(index=frame.index)
print(frame.columns.tolist())
```

## Polars binary storage

Polars stores the boundary as a `Binary` Series. `to_polars()` encodes the
whole column through native batched WKB; `from_polars()` decodes it in one
native call. Neither direction requires PyArrow.

```python exec="on" source="block" result="text"
import gometry as gm

points = gm.points([21.0, 22.0], [52.0, 52.5], space=gm.Space(crs=4326))
geometries = points.buffer(500)
series = geometries.to_polars(name="geometry")
geometry = gm.from_polars(series)
areas = geometry.area

print("storage:", series.dtype)
print("rows:", series.len())
print("areas (m²):", areas.round(2).tolist())
```

An automatic EWKB SRID preserves an explicit EPSG code or a recognized wire
alias. Other CRS definitions, coordinate epochs, and curve models are not
carried by Polars Binary storage. A CRS without an encodable identifier is
omitted; supply the source's complete interpretation with
`gm.from_polars(..., space=...)` when restoring metadata. Missing rows encode
as Polars nulls and round-trip as missing geometry rows.
Pass `srids={identifier: crs}` to `to_polars()` when its emitted SRID belongs
to a database-local namespace; gometry checks that mapping against the source
CRS and never uses it to transform coordinates.

gometry registers no Polars Series or Expr namespace. `to_polars()` eagerly
encodes a `GeometryArray` as a binary Series, and `gm.from_polars()` eagerly
decodes the supplied Series into a `GeometryArray` in one native batch. These
conversions run when called; they do not become deferred `LazyFrame`
expressions.

## GeoPandas interchange

`gm.from_geopandas()` decodes a GeoSeries to a `GeometryArray`, or a
GeoDataFrame to aligned `Features`. Geometry conversion uses vectorized WKB.
`gm.to_geopandas()` returns a GeoSeries for geometries and a GeoDataFrame for
features. Export requires Planar Space because GeoPandas uses Shapely's planar
geometry model; convert non-Planar geometries explicitly before exporting.

### Assign geometry to the right rows

Gometry keeps row **order**, not pandas index labels. When you assign a Series,
pandas matches **labels**. After a sort, the default `RangeIndex` can silently
put one row's geometry on another row. Pass `index=frame.index` to label the
result in the current order, or assign `.array` to use positions directly.

```python exec="on" source="block" result="text"
import geopandas as gpd
import gometry as gm

frame = gpd.GeoDataFrame(
    {"fid": [0, 7], "name": ["A", "B"]},
    geometry=gpd.points_from_xy([21.0, 22.0], [52.0, 52.5], crs=4326),
).sort_values("name", ascending=False)
values = gm.from_geopandas(frame.geometry)
frame["site"] = values.to_geopandas(index=frame.index, name="site")
assert frame["site"].equals(frame.geometry)

# Equivalent positional assignment when the row order hasn't changed:
frame["site"] = values.to_geopandas().array
print(frame["name"].tolist(), frame["site"].x.tolist())

features = gm.from_geopandas(frame, id_column="fid")
rows = [1, 0]
back = gm.to_geopandas(features[rows], index=frame.index.take(rows))
print(type(back).__name__, len(back), back.crs)
print(list(gm.from_geopandas(back).ids))
```

If you select or reorder rows, select the same labels in the same order.
`index=` supplies one label per result row; it never rearranges values. Both
`to_pandas()` and `to_geopandas()` accept it on arrays and features. Only
arrays take a Series `name=`. Feature tables retain their column names by
default. Override `geometry=` or `id_column=` on export to avoid a collision
with a property name.

Pass a pandas `Index` (including `MultiIndex`) to preserve its dtype, levels
and names. A `range` gives a `RangeIndex`. Other label sequences give an
object index: each tuple is one label, and a fractional or missing label
won't round large integer IDs to floats. If the source already rounded the
IDs, exporting cannot recover them.

The ID role is recorded in `GeoDataFrame.attrs["gometry:feature_id"]`; a
dataframe operation that drops `attrs` also drops that hint. Supply `id_column`
again to restore it, or pass `id_column=None` to treat the column as an ordinary
property. Neither the dataframe index nor a column named `id` is inferred as
the feature ID. Missing pandas IDs (including `NaN`) become `None`. Nonmissing
IDs must be strings or finite numbers, not timestamps. Sparse properties become
nullable dataframe columns.

!!! warning "Moving a GeoPandas overlay? Choose the repair policy first"
    GeoPandas `overlay` repairs invalid polygon inputs by default. Don't
    assume that converting the inputs and running an intersection makes the
    same choice. In the Chicago groceries example, an invalid Norwood Park
    boundary changed the unserved area by about 0.51 km² even though the
    intersection counts matched. To retain an existing policy, repair before
    conversion and use those same boundaries for area totals. Otherwise
    [choose a repair method](../guide/validation.md#fixing-repair) and check
    the resulting footprint against the intended boundary.

This boundary copies. Use the pandas extension path when native shared geometry
storage is the goal. GeoPandas preserves CRS metadata, but not coordinate epoch.
It does not represent Chart or Spherical curves or selected global regions, so
`to_geopandas()` rejects non-Planar Space rather than silently changing their
meaning. Preserving M requires Shapely 2.1 or later with GEOS 3.12 or later.
GEOS infers the axes of multipart geometries and collections from their members,
so export rejects values such as `MULTIPOINT Z EMPTY` with no members, even
inside another collection. Use `to_wkb()` to keep their declared axes.

For interactive maps, pass the aligned snapshot directly to `gm.explore(features)`.
Its selected properties and IDs travel with the geometry into lonboard; no
separate attribute table is needed.

## Exact feature property values

[`Features.to_pandas()`][gometry.Features.to_pandas],
[`Features.to_geopandas()`][gometry.Features.to_geopandas], and
[`Features.to_polars()`][gometry.Features.to_polars] preserve integers that
cannot be represented exactly as `float64`, including when the column also
contains floats or missing values. If an exact native dtype is unavailable,
the property column uses an object dtype. Polars uses an integer dtype when
all values fit in a single supported integer type. Object columns can also
retain NumPy temporal values or extended-precision floats without narrowing.

When a numeric property has missing rows, `to_pandas()` and `to_geopandas()`
use nullable numbers where possible. For example, `[0.5, None, float("nan")]`
retains one missing value and one floating-point NaN through a GeoDataFrame
round trip. `dropna()` removes only the missing row. Arrow integer and
floating-point columns use their own validity mask, including after selection.
If a third-party column has already converted `None` to a float
NaN, Gometry cannot recover that distinction. Use a nullable dtype or keep
the original values. IDs have a separate [missing-value policy](#geopandas-interchange).

For a Python property mixing integers and floats, Polars uses `Float64` if
the integers are exactly representable and `Object` otherwise, regardless of
row order. `Decimal` mixed with other numbers uses `Object`, as do text mixed
with bytes, booleans mixed with numbers, dates mixed with datetimes, naive
mixed with aware datetimes, and timezone-aware times of day. Aware datetimes
with different offsets keep their instants but share a column timezone.
`Object` also keeps nonfinite decimals, decimals that need more than 38 digits
at a common scale, and Python `timedelta` values outside the signed 64-bit
microsecond range. If a nested field needs the object fallback, including
decimals with different scales, the whole property uses `Object`.

`Features.from_columns`, `with_columns`, `with_ids`, and `from_geopandas`
read pandas columns by position. Pass the column itself: iterating a string
or categorical column first can turn missing labels into floating-point NaNs.
Gometry reads missing labels, `NA`, and `NaT` as `None`. It looks up
categories in their original dtype, so adjacent large integer IDs stay
distinct and Arrow time values keep their nanoseconds. An ordinary float
NaN remains a float in a property. Numeric feature IDs must be finite.
Arrow and GeoParquet have
[exact property type limits](arrow.md#exact-property-values).

Gometry reads timezone-aware pandas datetime columns as Python
datetimes when every instant is exact to the microsecond. Use `zoneinfo.ZoneInfo`
or a fixed `datetime.timezone` offset in whole seconds. A fixed offset with
fractional seconds stays in an object column on export to avoid rounding.
For finer timestamp precision, use a typed Arrow column, not individual pandas
timestamps. A pandas `ArrowDtype` column already carries its Arrow storage;
Gometry uses it directly, including for nested fields.

Pass a Polars `Series` directly, for example
`features.with_columns({'observed': frame['observed']})`. Iterating it first
can truncate nanoseconds to microseconds. Gometry keeps the time unit, time
zone and nulls, including in structs and lists, without requiring PyArrow.
Categorical values become labels. A nested `Null` field uses all-null text
storage, keeping a missing list distinct from an empty list or a list of
nulls. `Object` values follow the Python property rules.
Pass 128-bit integers and temporal values in separate
columns rather than fields of the same struct.

### Keep Arrow properties in a GeoDataFrame

`to_pandas()` and `to_geopandas()` keep [Arrow temporal values](arrow.md#feature-tables)
as exact `ArrowValue` objects. For column operations or another Arrow writer,
avoid Python objects entirely. With PyArrow installed, pass the **Planar**
table to GeoPandas and select pandas' Arrow-backed dtypes:

```python exec="on" source="block" result="text"
import geopandas as gpd
import gometry as gm
import pandas as pd
import pyarrow as pa

samples = gm.Features.from_columns(
    gm.points([13, 14, 15], [52, 53, 54], space=gm.Space(crs=4326)),
    columns={"at": pa.array([1, None, 2], type=pa.timestamp("ns", tz="UTC"))},
    ids=[100, 101, 102],
)
frame = gpd.GeoDataFrame.from_arrow(
    samples.to_arrow(id_column="fid"),
    to_pandas_kwargs={"types_mapper": pd.ArrowDtype},
)
print(frame["at"].astype("int64[pyarrow]").to_list())
selected = gm.from_geopandas(frame.iloc[::-1], id_column="fid")
print(list(selected.ids))
```

The column retains its unit and validity even when every selected row is
null. Work on the column: extracting individual pandas scalars can truncate
times of day or return `NaT` for a valid timestamp. Specify the ID role on
reimport because third-party operations need not preserve it. For storage
alone, use `samples.to_geoparquet(path)` directly.

## Import behavior

`import gometry` imports none of pandas, Polars, GeoPandas, PyArrow, or
lonboard. Accessing a converter imports only its requested optional framework.
No manual setup is needed for the converters.

## See also

- [Arrow & storage](arrow.md) — GeoArrow capsules, PyArrow objects, and GeoParquet.
- [Text & binary formats](text-formats.md) — the WKB/EWKB encoding used by Polars.
- [Ecosystem & interoperability](index.md) — the complete boundary matrix.

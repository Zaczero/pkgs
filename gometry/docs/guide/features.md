---
description: Work with geometries, properties, and IDs together using immutable feature snapshots.
---

# Features & attributes

Use [`Features`][gometry.Features] when each geometry has properties or an ID.
It keeps those values aligned as you select and transform rows.

```python exec="on" source="block" result="text"
import gometry as gm

places = gm.Features(
    gm.points([1, 2, 3], [4, 5, 6], space=gm.Space(crs=4326)),
    properties=[
        {"name": "A", "rank": 2},
        {"name": "B", "rank": 1},
        {"name": "C", "rank": 3},
    ],
    ids=[10, 11, 12],
)

selected = places[[2, 0]]
print(list(selected.column("name")))
print(list(selected.ids))
```

Integer indexing returns a [`Feature`][gometry.Feature] row. Slices, integer
selections, and boolean masks return [`Features`][gometry.Features], carrying
the corresponding [`properties`][gometry.Features.properties] and
[`ids`][gometry.Features.ids] with the [`geometries`][gometry.Features.geometries].

## Complete feature rows

If you already have `Feature` objects, use
[`Features.from_rows`][gometry.Features.from_rows]. It consumes an iterator once
and keeps each geometry, its properties and its ID together, even when the
geometry is missing.

```python exec="on" source="block" result="text"
import gometry as gm

rows = [
    gm.Feature(gm.Point(1, 2), properties={"name": "A"}, id=10),
    gm.Feature(None, properties={"name": "B"}, id=11),
]
places = gm.Features.from_rows(reversed(rows))
print(list(places.column("name")))
print(list(places.ids))
```

For an existing table, `gm.Features.from_rows(places)` returns `places` itself.
Prefer `places[indices]` over rebuilding a selection from individual rows:
rows alone cannot retain a table schema, an all-null ID column declaration,
or the Space of an empty or entirely missing geometry column.

`gm.Features(...)`, `from_columns` and `with_geometries` expect a geometry
column, not complete features. Pass `places.geometries` to use only the
geometries. For GeoJSON features, use [`gm.from_geojson`][gometry.from_geojson].

## Property rows or columns

Use one mapping per geometry, as above, when your data arrives as records.
A single mapping passed to `properties=` is **one row shared by every
geometry**. For example, `properties={"rank": [2, 1]}` gives both features
the entire list as their `rank` value; it does not assign one rank per feature.

If your data arrives as one array per attribute, use
[`Features.from_columns`][gometry.Features.from_columns]:

```python exec="on" source="block" result="text"
import gometry as gm

points = gm.points([1, 2], [4, 5])
places = gm.Features.from_columns(points, columns={"rank": [2, 1]})
print(list(places.column("rank")))
```

## Filter and update

Compute a mask from the [`GeometryArray`][gometry.GeometryArray] with a free
predicate such as [`gm.intersects`][gometry.intersects], then apply it to the
feature snapshot:

```python exec="on" source="block" result="text"
import gometry as gm

places = gm.Features(
    gm.points([1, 2, 3], [4, 5, 6], space=gm.Space(crs=4326)),
    properties=[{"name": "A"}, {"name": "B"}, {"name": "C"}],
)
area = gm.box(0, 0, 2, 5, space=gm.Space(crs=4326))
nearby = places[gm.intersects(places.geometries, area)]
print(list(nearby.column("name")))
```

Snapshots are immutable. Use [`with_geometries`][gometry.Features.with_geometries],
[`with_columns`][gometry.Features.with_columns], or
[`with_ids`][gometry.Features.with_ids] to create a replacement, and
[`select_columns`][gometry.Features.select_columns] to choose properties.
Unchanged data can be shared with the original.

```python exec="on" source="block" result="text"
import gometry as gm

places = gm.Features(
    gm.points([1, 2], [4, 5]),
    properties=[{"name": "A"}, {"name": "B"}],
)
ranked = places.with_columns({"rank": [2, 1]})
print(list(ranked.column("rank")))
```

Selections can keep their parent storage alive. Call
[`materialize()`][gometry.Features.materialize] when a small selection should
own compact storage instead.

## Exchange features

GeoJSON can carry a feature ID and a property called `id` in the same row.
A flat table needs distinct column names. Choose `geometry=` and `id_column=`
on export rather than changing the properties:

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

parcel = gm.Feature(gm.Point(2, 3), id=91,
                    properties={"id": "A7", "geometry": "marker"})
rows = gm.Features.from_rows([parcel])
frame = rows.to_geopandas(geometry="shape", id_column="fid")
print(frame.active_geometry_name, frame["fid"][0], frame["id"][0])

```

The same keywords work on `to_pandas`, `to_polars`, `to_arrow`,
`to_geoparquet` and `gm.explore`. They apply to one export. Omit them to
keep imported names or use the defaults `geometry` and `id`. `id_column=`
renames an existing ID column; it never promotes a property to an ID.

- Read [GeoJSON](../ecosystem/text-formats.md#geojson) with
  [`gm.from_geojson`][gometry.from_geojson]. Write WGS 84 longitude and latitude with
  [`Feature.to_geojson()`][gometry.Feature.to_geojson] or
  [`Features.to_geojson()`][gometry.Features.to_geojson].
- Use [`__geo_interface__`](../ecosystem/text-formats.md#features__geo_interface__)
  to pass literal Planar coordinates, properties and IDs to another Python library.
  This also works for projected or pixel coordinates. It does not carry a CRS.
- [Arrow & GeoParquet](../ecosystem/arrow.md#feature-tables) exchange typed
  columns through [`Features.to_arrow`][gometry.Features.to_arrow],
  [`Features.to_geoparquet`][gometry.Features.to_geoparquet],
  [`gm.from_arrow`][gometry.from_arrow], and
  [`gm.from_geoparquet`][gometry.from_geoparquet] while preserving the declared
  ID role.
- [DataFrames](../ecosystem/dataframes.md) convert `Features` directly to
  [pandas](https://pandas.pydata.org/) via
  [`Features.to_pandas`][gometry.Features.to_pandas],
  [Polars](https://pola.rs/) via
  [`Features.to_polars`][gometry.Features.to_polars], and
  [GeoPandas](https://geopandas.org/) via
  [`Features.to_geopandas`][gometry.Features.to_geopandas] /
  [`gm.from_geopandas`][gometry.from_geopandas].
- [Vector tiles (MVT and MLT)](../ecosystem/vector-tiles.md) prepare `Features` for
  rendering as tiles with [`gm.mvt_prepare`][gometry.mvt_prepare] and
  [`gm.to_mvt`][gometry.to_mvt].

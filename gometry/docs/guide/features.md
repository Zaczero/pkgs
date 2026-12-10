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

- [GeoJSON](../ecosystem/text-formats.md#__geo_interface__) reads features with
  [`gm.from_geojson`][gometry.from_geojson] and writes them with
  [`Feature.to_geojson()`][gometry.Feature.to_geojson],
  [`Features.to_geojson()`][gometry.Features.to_geojson], or `__geo_interface__`.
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

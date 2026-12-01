---
description: Text and binary geometry I/O in gometry — WKB/EWKB, WKT/EWKT, GeoJSON, __geo_interface__, and pickle round-trip rules.
---

# Text & binary formats

gometry serializes and parses WKB, EWKB, WKT, EWKT, GeoJSON, `__geo_interface__`,
and [pickle](https://docs.python.org/3/library/pickle.html). Z is preserved
wherever supported; M is preserved when supported and **rejected** (never
silently dropped) when unsupported; SRID embedding is opt-in.

## Round-trip cheat sheet

| Format | CRS | Coordinate epoch | Z / M |
| --- | --- | --- | --- |
| [ISO WKB](#wkb-and-ewkb) / [WKT](#wkt-and-ewkt) | Not stored | Not stored | Both preserved |
| [EWKB](#wkb-and-ewkb) / [EWKT](#wkt-and-ewkt) | Integer SRID | Not stored | Both preserved |
| [GeoJSON](#geojson) / [`__geo_interface__`](#__geo_interface__) | WGS 84 lon/lat; no source label | Not stored | Z preserved; M rejected |
| [GeoArrow](arrow.md) | PROJJSON | gometry extension metadata | Both preserved |
| [pandas](dataframes.md#pandas-geometry-storage) | Preserved | Preserved | Both preserved |
| [GeoPandas](dataframes.md#geopandas-interchange) | Preserved | Not stored | Preserved where peer supports |
| [Polars](dataframes.md#polars-binary-storage) | EWKB SRID, unless dropped | Not stored | Both preserved |
| [Pickle](#pickle-multiprocessing-and-copies) | Preserved | Preserved | Both preserved |

Serializers that cannot store an epoch require `drop_epoch=True` when one is
present (`__geo_interface__` has no flag — clear with `with_epoch(None)` first).
WKT and WKB preserve dimensional empties (`POINT Z EMPTY`); GeoJSON emits a
coordinate-less top-level empty and raises rather than flattening Z/M or empty
multipart slots.

## WKB and EWKB

[`to_wkb()`][gometry.Geometry.to_wkb] writes portable **ISO WKB** by default
(dropping CRS metadata). Pass `include_srid=True` to write PostGIS **EWKB** with
an integer EPSG SRID (also mapping `OGC:CRS84` → 4326 and `OGC:CRS84h` → 4979;
other non-EPSG CRSs raise). Because `CRS(4326) != CRS("OGC:CRS84")`, pass
`crs="OGC:CRS84"` to [`gm.from_wkb`][gometry.from_wkb] when decoding if you want
to restore the OGC spelling. Epoch never rides WKB or EWKB.

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(21.0, 52.0, crs=4326)
iso, ewkb = p.to_wkb(), p.to_wkb(include_srid=True)
print("ISO bytes:", len(iso), "crs:", gm.from_wkb(iso).crs)
print("EWKB bytes:", len(ewkb), "crs:", gm.from_wkb(ewkb).crs)
```

For database boundaries (SQLite, PostgreSQL/PostGIS), batch-encode and decode
whole columns in one `to_wkb` / `from_wkb` call rather than per-row loops:

```python exec="on" source="block" result="text"
import sqlite3
import gometry as gm

geoms = gm.points([21.0, 22.0], [52.0, 53.0], crs=4326)
db = sqlite3.connect(":memory:")
db.execute("create table places (id integer primary key, geom blob not null)")
db.executemany("insert into places values (?, ?)", enumerate(geoms.to_wkb(include_srid=True), start=1))
restored = gm.from_wkb([row[0] for row in db.execute("select geom from places order by id")])
db.close()

print("restored:", restored.crs.to_authority(), restored.to_wkt())
print("WKB Arrow type:", geoms.to_arrow(encoding="wkb").type)
```

## WKT and EWKT

WKT preserves `Z`, `M`, and `ZM` tags; pass `include_srid=True` for PostGIS
`SRID=...;` EWKT, or `precision=N` to quantize coordinates on write:

```python exec="on" source="block" result="text"
import gometry as gm

pz = gm.Point(21.0, 52.0, z=100.0, crs=4979)
print("WKT:", pz.to_wkt(), "| EWKT:", pz.to_wkt(include_srid=True))
print("parsed axes:", gm.from_wkt("POINT ZM (1 2 3 4)").coordinate_axes)
```

## GeoJSON

[RFC 7946](https://datatracker.ietf.org/doc/html/rfc7946) GeoJSON defines
WGS 84 `[lon, lat, (alt)]` positions with no M or epoch slot:
[`to_geojson`][gometry.Geometry.to_geojson] raises on M (clear with
`with_coordinates(m=None)` or `force_2d()`) and requires `drop_epoch=True` for
epoch-bearing geometry. Tagged input must already be in the WGS 84 geographic
family (no silent reprojection); CRS-free input is validated against
`[-180, 180]` × `[-90, 90]`. Antimeridian-crossing geometries split into RFC
7946 pieces with inserted Z values interpolated by ellipsoidal arclength (see
[Z/M under operations](../guide/geometry.md#zm-under-operations)).

[`gm.from_geojson`][gometry.from_geojson] parses raw JSON strings/bytes,
mappings, Features, FeatureCollections, and `__geo_interface__` objects,
stamping `crs='OGC:CRS84'` by default (pass `crs=4326` or `crs=None` to
override). Every vertex within a single line, multipoint, or ring must share one
axis layout (mixed 2D/3D positions raise [`ParseError`][gometry.ParseError]).

```python exec="on" source="block" result="text"
import json
import gometry as gm

crossing = gm.LineString([(170, 10, 10), (-170, 10, 30)], crs="OGC:CRS84")
print("split GeoJSON:", json.loads(crossing.to_geojson())["type"], json.loads(crossing.to_geojson())["coordinates"])

fc = {
    "type": "FeatureCollection",
    "features": [
        {"type": "Feature", "id": 7, "properties": {"name": "A"}, "geometry": {"type": "Point", "coordinates": [1.0, 2.0]}},
        {"type": "Feature", "properties": {"name": "B"}, "geometry": {"type": "Point", "coordinates": [3.0, 4.0]}},
    ],
}
features = gm.from_geojson(fc)
print("Features:", len(features), features.ids, features.properties)
```

## `__geo_interface__`

Geometries implement `__geo_interface__` (interoperating directly with Shapely
and other Python geo libraries).

### `Features.to_geojson()` and `Features.__geo_interface__` {#features__geo_interface__}

[`Feature.to_geojson()`][gometry.Feature.to_geojson] and
[`Features.to_geojson()`][gometry.Features.to_geojson] write compact RFC 7946
strings; `feature.__geo_interface__` and `features.__geo_interface__` return
fresh Python dicts. Missing geometries and `"properties": null` remain `null`
(omitted `properties` normalize to `{}` on GeoJSON read); rows without IDs omit
`id`. The same WGS 84, M, and epoch rules apply.

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(21.0, 52.0, crs=4326)
print("mapping:", p.__geo_interface__)
print("round-trip:", gm.from_geojson(p.__geo_interface__, crs=4326).to_wkt())
```

## Pickle, multiprocessing, and copies

All durable value and container types (`Geometry`, `GeometryArray`, `Circle`,
`CircleArray`, `CellArray`, `ListArray`, `Features`, `Feature`, `CRS`, cell
classes, `Coordinates`, `GeometryParts`, and `SpatialIndex`) support `pickle`,
`multiprocessing`, `copy.copy`/`deepcopy` (sharing immutable storage), and
`copy.replace` on `Feature`/`Features` (Python 3.13+). Pickles preserve CRS,
epochs, Z/M, missing masks, solved exact circles, and live spatial-index
handles, while rebuilding derived caches and search trees on load. With pickle
protocol 5, packed `GeometryArray` buffers support out-of-band `PickleBuffer`
callbacks.

```python exec="on" source="block" result="text"
import pickle
import gometry as gm

point = gm.Point(1, 2, crs=4326, epoch=2020.5)
restored = pickle.loads(pickle.dumps(point))
print("pickle match:", restored == point, restored.crs, restored.epoch)
```

New releases remain backward-compatible with older released pickle formats. Only
unpickle trusted data — for cross-service or untrusted exchange, use WKB,
GeoJSON, or [Arrow / GeoParquet](arrow.md).

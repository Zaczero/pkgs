---
description: gometry text and binary IO — WKB/EWKB for databases, WKT/EWKT, GeoJSON Z/M rules, Features.__geo_interface__, pickle, and CRS/epoch round-trip behavior.
---

# Text & binary formats

gometry moves geometry in and out as WKB, EWKB, WKT, EWKT, GeoJSON, the
`__geo_interface__` protocol, and [pickle](https://docs.python.org/3/library/pickle.html). Each format carries CRS, curve model, Z, and M
differently. Z is preserved unless you ask to drop it; M is preserved in formats
that can hold it and **rejected** in formats that can't (rather than silently
discarded); SRID is embedded only when you
opt in.

## Choose an interchange format

- **WKT or WKB** for geometry text or bytes. Both preserve Z and M, but
  neither carries feature properties or IDs. Export `Feature.geometry` or
  `Features.geometries` and send attributes separately. Plain WKT and WKB
  also omit CRS, model, and epoch; [EWKT](#wkt-and-ewkt) and
  [EWKB](#wkb-and-ewkb) can carry an integer SRID, not a complete Space.
- **GeoJSON** for geographic features with properties and IDs. Use
  [`from_geojson(..., as_features=True)`][gometry.from_geojson] when reading
  features. Output uses WGS 84 longitude and latitude, with straight
  coordinate-space segments; it preserves supported Z, rejects M, and
  omits the source CRS and epoch. Property values can be null, booleans,
  integers, finite floats, Unicode strings, arrays, or objects with string
  keys, recursively. Convert non-finite floats, decimals, bytes, temporal
  values, or geometry-valued properties explicitly before writing. A bad
  property value raises [`GeometryError`][gometry.GeometryError] on export
  or [`ParseError`][gometry.ParseError] on input, with the feature row and
  property name. See [GeoJSON](#geojson) for geometry constraints.
- **GeoArrow** for geometry columns or [feature tables](arrow.md#feature-tables)
  with typed properties and IDs. Native encoding uses coordinate columns
  for supported homogeneous kinds and axes. With `encoding='auto'` (the
  default), export falls back to GeoArrow WKB when the native layout cannot
  represent the rows;
  use `encoding='wkb'` when the peer explicitly expects it. Both encodings
  carry CRS and planar or spherical edge metadata, and can carry gometry's
  epoch extension and Z/M. See [native layouts and WKB fallback](arrow.md#native-packed-layouts-vs-wkb-fallback).
- **Mapbox Vector Tiles (MVT)** for rendering, not a lossless feature
  archive. Preparation converts geometry to a tile's planar integer XY grid
  and can drop clipped, collapsed, missing, or empty geometry. It discards
  Z/M only with opt-in. The tile stores scalar attributes and optional
  unsigned integer IDs; null attributes are omitted. Retain the tile address,
  CRS, and epoch separately. See the [vector-tile guide](vector-tiles.md).

## Round-trip cheat sheet

| Format | CRS | Curve model | Coordinate epoch | Z / M |
| --- | --- | --- | --- | --- |
| [ISO WKB](#wkb-and-ewkb) / [WKT](#wkt-and-ewkt) | Not stored | Not stored; Planar unless declared on import | Not stored | Both preserved |
| [EWKB](#wkb-and-ewkb) / [EWKT](#wkt-and-ewkt) | Integer SRID | Not stored; Planar unless declared on import | Not stored | Both preserved |
| [GeoJSON](#geojson) | WGS 84 lon/lat; no source CRS label | Planar | Not stored | Z preserved; M rejected |
| [`__geo_interface__`](#__geo_interface__) | Not stored; literal coordinates | Planar | Not stored | Z preserved; M rejected |
| [GeoArrow](arrow.md) | PROJJSON | Declared Planar or Spherical edges | gometry extension metadata | Both preserved |
| [GeoParquet](arrow.md#geoparquet-durable-columnar-storage) | PROJJSON | Declared Planar or Spherical edges | Decimal year metadata | Z preserved; M requires `encoding='geometry'` |
| [pandas](dataframes.md#pandas-geometry-storage) | Preserved | Preserved | Preserved | Both preserved |
| [GeoPandas](dataframes.md#geopandas-interchange) | Preserved | Planar only; non-Planar export is rejected | Not stored | Preserved where the peer supports them |
| [Polars](dataframes.md#polars-binary-storage) | EWKB SRID when encodable; otherwise not stored | Not stored; Planar unless declared on import | Not stored | Both preserved |
| [Pickle](#pickle-multiprocessing-and-copies) | Preserved | Preserved, including selected polygon interiors | Preserved | Both preserved |

Coordinate formats omit an epoch when they have no epoch field; serialization
does not change the source value. GeoJSON also requires you to remove M
explicitly. GeoArrow epoch preservation requires gometry or another consumer
that understands its extension metadata. Pickle is for trusted Python data only.

WKB and WKT serialize coordinates, not the complete Space. Use
`gm.from_wkb(..., model=...)` or `gm.from_wkt(..., model=...)` when the source
declares a non-Planar model, or pass `space=` when the source contract also
supplies CRS and epoch. GeoArrow and GeoParquet retain their declared Planar or
Spherical edge model; neither format names gometry's periodic Chart model.

## WKB and EWKB

[`to_wkb`][gometry.Geometry.to_wkb] writes **ISO** [WKB](https://www.ogc.org/standard/sfa/)
by default — the portable, standards-based binary boundary. It does **not** embed
an SRID. `srid=None` omits one, `srid='auto'` selects an explicit EPSG code or a
recognized PostGIS wire alias, and an integer writes that destination identifier
directly. `srid=0` explicitly means unspecified. EWKB is a PostGIS extension
(not an OGC standard); use it with systems
that explicitly speak PostGIS EWKB (PostGIS itself, and some drivers that
document EWKB support). For a portable boundary, prefer ISO WKB plus CRS in side
metadata (or GeoArrow).

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(21.0, 52.0, space=gm.Space(crs=4326))
iso = p.to_wkb()
ewkb = p.to_wkb(srid='auto')
print('ISO WKB bytes:', len(iso))
print('EWKB bytes:', len(ewkb))
print('from ISO WKB crs:', gm.from_wkb(iso).crs)
print('from EWKB crs:', gm.from_wkb(ewkb).crs)
```

!!! warning "ISO WKB drops the CRS; EWKB carries an integer SRID"
    [`from_wkb(to_wkb(...))`][gometry.from_wkb] returns geometry with **no CRS** — ISO WKB has nowhere
    to store one. EWKB can embed an integer EPSG SRID when the geometry's CRS has
    an EPSG authority code, or when it is one of the exact **PostGIS wire aliases**
    `OGC:CRS84` → SRID 4326 and `OGC:CRS84h` → SRID 4979
    (`to_wkb(srid='auto')` rejects other non-EPSG CRS values). These aliases
    are a deliberate PostGIS serialization convention (lon/lat storage matches
    EPSG:4326 on the wire), **not** universal CRS identity: object equality
    [`CRS(4326) == CRS("OGC:CRS84")`][gometry.CRS] stays `False`, and a bare EWKB round-trip
    therefore loses the OGC spelling:

    ```python exec="on" source="block" result="text"
    import gometry as gm

    point = gm.Point(10, 50, space=gm.Space(crs="OGC:CRS84"))
    print(gm.from_wkb(point.to_wkb(srid="auto")).crs)
    ```

    Pass `crs="OGC:CRS84"` at decode to restore the alias when the embedded SRID
    is exactly 4326 (a genuine SRID/CRS conflict still raises). Epoch and curve
    model do not ride either WKB flavor; supply a complete `space=` when
    restoring the source interpretation.

### NumPy batches of WKB or EWKB

Pass a list of the original `bytes` objects or build the batch with
`numpy.asarray(payloads, dtype=object)`. [`from_wkb`][gometry.from_wkb] rejects
fixed-width NumPy `S` and `V` arrays. Accessing an `S` row strips trailing
NUL bytes, which may be part of a coordinate; a `V` row can include padding
rather than preserving the original payload length. Casting an `S` array
already created from the payloads cannot recover those lengths. Arrow binary
columns are a separate interchange path and keep their explicit row widths.

### The database boundary

The **portable** binary boundary is ISO WKB with CRS/epoch in side metadata, or
GeoArrow with CRS plus gometry's epoch extension when the peer understands it.
Use **EWKB** with PostGIS or another system that documents EWKB SRID support.
For PostgreSQL, the [Gres](https://gres.monicz.dev/) driver maps PostGIS
values to gometry directly; see [PostgreSQL & PostGIS](postgis.md). With other
database clients, keep the boundary
binary and columnar — write bytes out, read bytes back, and decode the whole
 column in one `gm.from_wkb` call rather than a per-row geometry
loop:

```python exec="on" source="block" result="text"
import sqlite3

import gometry as gm

geoms = gm.points([21.0, 22.0], [52.0, 53.0], space=gm.Space(crs=4326))
ewkb_rows = geoms.to_wkb(srid='auto')

db = sqlite3.connect(":memory:")
db.execute("create table places (id integer primary key, geom blob not null)")
db.executemany(
    "insert into places (id, geom) values (?, ?)",
    enumerate(ewkb_rows, start=1),
)

payloads = [row[0] for row in db.execute("select geom from places order by id")]
restored = gm.from_wkb(payloads)
db.close()

print(restored)
print("crs:", restored.crs.to_authority())
print(restored.to_wkt())
```

Use EWKB (`srid='auto'`) when talking to PostGIS-compatible storage that
should embed an EPSG SRID. Use plain ISO WKB when the CRS lives in a side column
or table contract, then attach it at ingress with
`gm.from_wkb(payloads, crs=...)`. For columnar handoff (DuckDB, Arrow IPC),
prefer GeoArrow via [`to_arrow`][gometry.GeometryArray.to_arrow] — including
`encoding='wkb'` when a WKB Arrow column is the peer contract rather than a
packed GeoArrow layout.

For database-local SRIDs, pass `srids={identifier: crs}` to
[`from_wkb`][gometry.from_wkb] or [`from_wkt`][gometry.from_wkt] to resolve
nonzero wire identifiers. A supplied mapping is the complete namespace; an
unknown identifier fails instead of being interpreted as EPSG. Readers resolve
each identifier the first time it occurs in the column. Unrelated entries in
the catalog do not change a geography value.

If the same column mixes plain and tagged records, supply the common CRS
with `crs=` or `space=`. A tag on one record never labels the others. Missing
rows don't participate in this check. Omitting `space` lets the reader infer
the CRS; `space=gm.Space()` asserts that there is **no** CRS and rejects a
nonzero SRID.

For a database interface that expects binary fields rather than a GeoArrow
extension, [`to_wkb_column`][gometry.GeometryArray.to_wkb_column] returns an
owning, nullable Arrow large-binary array provider. Pass it directly to
[`from_wkb`][gometry.from_wkb] or another Arrow C array consumer. Missing rows
remain null; an empty geometry is a non-null WKB value. An explicit destination
SRID is checked against the declared array CRS even when every value is null.
Use `from_arrow` for GeoArrow extension columns so the declared CRS and edge
model are preserved. The binary column does
not carry a coordinate epoch or model. Select `convention='postgis_geography'`
on both the writer and reader for PostGIS geography rather than treating its
rings as planar geometry.

[`to_wkb`][gometry.Geometry.to_wkb] and [`to_wkt`][gometry.Geometry.to_wkt]
accept the same mapping to validate an emitted nonzero identifier against the
geometry CRS. This check labels coordinates; it does not transform them.

```python exec="on" source="block" result="text"
import gometry as gm

geoms = gm.points([21.0, 22.0], [52.0, 53.0], space=gm.Space(crs=4326))
wkb_arrow = geoms.to_arrow(encoding="wkb")
print(wkb_arrow.type)
```


## Numeric parsing guarantees

WKT and GeoJSON parse coordinates as binary64 values. The shortest decimal
representation that gometry writes for a finite coordinate parses back to the
same numeric value. Integer coordinates in Python mappings must be exactly
representable in binary64. GeoJSON feature properties and IDs are not subject
to the coordinate conversion rules.

## WKT and EWKT

WKT is the human-readable format. gometry reads and writes the `Z`, `M`, and
`ZM` dimensional tags, preserving the ordinates the geometry carries. Pass
`srid='auto'` to emit **EWKT** with an `SRID=` prefix so the CRS survives
the text round-trip.

```python exec="on" source="block" result="text"
import gometry as gm

pz = gm.Point(21.0, 52.0, z=100.0, space=gm.Space(crs=4979))
print("default:", pz.to_wkt())
print("force 2D:", pz.force_2d().to_wkt())
print("EWKT:", pz.to_wkt(srid='auto'))

print("parse:", gm.from_wkt("POINT ZM (1 2 3 4)").coordinate_axes)
```

!!! note "WKT is for humans, not throughput"
    Use WKT for debugging, logs, and copy-paste. For high-volume storage prefer
    WKB/EWKB or GeoArrow — parsing decimal text is far slower than reading packed
    binary.

## GeoJSON

[GeoJSON](https://datatracker.ietf.org/doc/html/rfc7946) (RFC 7946) defines
positions as `[lon, lat]` with an optional third altitude element. It has no
place for M or coordinate epoch metadata. [`to_geojson`][gometry.Geometry.to_geojson]
and `__geo_interface__` reject M; they omit coordinate epoch without modifying
the source value.

GeoJSON uses OGC:CRS84 longitude/latitude order and carries no source CRS label.
A tagged geometry must already be in the WGS 84 geographic family. GeoJSON
coordinates use Planar edges; convert Chart or Spherical values to a complete
Planar Space before export. Serialization does not reproject, densify, or cut
the stored path. A CRS-free geometry is an explicit assumption that its
coordinates already have OGC:CRS84 semantics. Output validates longitude in
`[-180, 180]` and latitude in `[-90, 90]`, while preserving antimeridian-crossing
segments as stored coordinate paths. Polygon output follows the right-hand
rule: counterclockwise shells and clockwise holes.

[`gm.from_geojson`][gometry.from_geojson] reads documents (text, bytes,
mappings or batches of these), not native geometries or protocol providers.
Pass `obj.__geo_interface__` explicitly only if you know the mapping represents
RFC 7946 coordinates. For projected or pixel coordinates, use
[`gm.from_geo_interface`](#__geo_interface__) instead. `gm.require` also
applies GeoJSON validation to JSON text and bytes, but reads mappings literally.

On read, the default `crs='OGC:CRS84'` and Planar model record these semantics;
pass `crs=4326` for EPSG:4326, `crs=4979` for a 3D frame or `crs=None` only when you intentionally want to discard CRS metadata.

An antimeridian-crossing Planar line remains one line with its original
coordinates. No seam vertex is introduced. Z stays attached to the stored
vertices; see [Z/M under operations](../guide/geometry.md#zm-under-operations).

```python exec="on" source="block" result="text"
import json

import gometry as gm

crossing = gm.LineString([(170, 10, 10), (-170, 10, 30)], space=gm.Space(crs='OGC:CRS84'))
geojson = json.loads(crossing.to_geojson())
print(geojson["type"])
print(geojson["coordinates"])
```

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(21.0, 52.0, space=gm.Space(crs=4326))
print("2D:", p.to_geojson())

pz = gm.Point(21.0, 52.0, z=100.0, space=gm.Space(crs=4979))
print("with Z:", pz.to_geojson())
```

Construction accepts M; the restriction applies at **serialization** time:

```python exec="on" source="block" result="text"
import gometry as gm

pm = gm.Point(21.0, 52.0, m=5.0, space=gm.Space(crs=4326))
try:
    pm.to_geojson()
except gm.InvalidGeometryError as e:
    print("M ordinate raises on to_geojson:", type(e).__name__)
```

!!! warning "GeoJSON cannot carry M or epoch"
    `to_geojson` and `__geo_interface__` raise on M. Epoch is omitted from the
    coordinates without changing the source value. Clear M with
    [`with_coordinates(m=None)`][gometry.Geometry.with_coordinates] or
    [`force_2d()`][gometry.Geometry.force_2d]. WKB/EWKB preserves M but not
    epoch. For lossless M/epoch interchange, use gometry's
    GeoArrow extension metadata with gometry or an extension-aware consumer;
    standard GeoArrow metadata alone does not carry epoch.

A `FeatureCollection` decodes to [`Features`][gometry.Features] with aligned
geometries, properties and IDs. A single Feature decodes to [`Feature`][gometry.Feature],
and a geometry document decodes to a geometry.

### Stream a GeoJSON FeatureCollection

[`to_geojson`][gometry.to_geojson] returns a complete UTF-8 `bytes` document.
For a large collection, pass an iterable of [`Features`][gometry.Features]
pages and set `stream=True`. The iterator writes one collection header and
footer, not a separate document per page. It encodes each nonempty page only
when requested. If you already have one large `Features` collection, `stream=True` also
encodes it in groups of rows without building a second, document-sized byte
buffer. One very large feature can still produce a large chunk. Explicit
pages let you control the boundaries yourself.

```python exec="on" source="block" result="text"
from tempfile import TemporaryFile

import gometry as gm

pages = (gm.Features([gm.Point(lon, 52.0)]) for lon in (21.0, 22.0))
with TemporaryFile(mode="w+b") as output:
    output.writelines(gm.to_geojson(pages, stream=True))
    output.seek(0)
    print(len(gm.from_geojson(output.read(), as_features=True)))
```

The same chunks can feed a compressor or an HTTP response that accepts a
synchronous byte iterator. On failure, discard the incomplete file. A
response that has already sent bytes cannot replace them with a JSON error.
For a Python text string, use [`Features.to_geojson`][gometry.Features.to_geojson].

### Read newline-delimited features in pages

When each line is a **complete GeoJSON Feature**, read the file in binary mode
and pass a page of lines directly to [`from_geojson`][gometry.from_geojson].
There is no need to decode UTF-8 or construct Python dictionaries first.
Consume each page before requesting the next; memory depends on the size of
its records, not just how many lines you choose.

```python exec="on" source="block" result="text"
from io import BytesIO
from itertools import islice

import gometry as gm

# Two complete Feature records, as they would appear in a binary file.
with BytesIO(b'{"type":"Feature","id":1,"geometry":null,"properties":{}}\n'
             b'{"type":"Feature","id":2,"geometry":null,"properties":{}}\n') as source:
    while lines := list(islice(source, 1_000)):
        features = gm.from_geojson(lines, as_features=True)
        print(list(features.ids))
```

This is a different format from one `FeatureCollection` document. A newline
in a pretty-printed collection is **not** a record boundary, and chunks from
a file or an HTTP body may split a JSON value or a UTF-8 character. Supply
the complete document to `from_geojson` in that case.

### GeoJSON feature properties

`Feature` and `Features` can store values that GeoJSON cannot represent.
`__geo_interface__`, `to_geojson()` and [`from_geojson`][gometry.from_geojson]
use the same property rules: null, booleans, Unicode strings, integers, finite
floating-point numbers, and arrays or string-keyed objects of those values.
The protocol mapping publishes nested arrays and objects as Python lists and
dicts. Python's integer-to-decimal digit limit also applies to JSON text.

Property errors name the zero-based feature index and property. Replace NaN or
infinity with `None` if it means missing. Choose an explicit representation for
other values before export: strings for exact decimals or ISO 8601 timestamps,
a chosen text encoding for bytes, or a separately exported geometry mapping.
No automatic conversion is applied to those values, and the source properties
are not changed.

!!! note "Uniform axes per coordinate sequence"
    RFC 7946 makes the third ordinate optional per *position*, but a gometry
    coordinate sequence is one set of columns: every vertex in a [`LineString`][gometry.LineString],
    [`MultiPoint`][gometry.MultiPoint], or ring must share the same axes (all XY or all XYZ). Mixed
    positions such as `[[0, 0], [1, 1, 5]]` raise [`ParseError`][gometry.ParseError] rather than
    inventing elevation (`0`) or using non-finite sentinels (NaN is rejected
    by the finite-coordinate contract). Distinct members of a
    [`GeometryCollection`][gometry.GeometryCollection] may still differ in axes.

```python exec="on" source="block" result="text"
import gometry as gm

g = gm.from_geojson({"type": "Point", "coordinates": [1.0, 2.0]})
print(g.to_wkt(), g.crs)
fc = {
    "type": "FeatureCollection",
    "features": [
        {"type": "Feature", "id": 7, "properties": {"name": "A"},
         "geometry": {"type": "Point", "coordinates": [1.0, 2.0]}},
        {"type": "Feature", "properties": {"name": "B"},
         "geometry": {"type": "Point", "coordinates": [3.0, 4.0]}},
    ],
}
print(gm.from_geojson(fc))
features = gm.from_geojson(fc)
print(features.properties, features.ids, len(features))
```

The [`Features`][gometry.Features] container has aligned
`geometries`, `properties` and `ids` fields. Iterating over it yields `Feature`
rows, and `len(features)` gives the row count. Use `as_features=True` to
normalize geometry documents or geometry-only batches to the same container.

[`Features`][gometry.Features] is an immutable, row-aligned snapshot. Integer
indexing returns one `Feature`; slices, masks and gathers select geometry,
properties and IDs together. Property mappings are read-only, including nested
mappings; input lists become immutable sequences. A missing
`properties` member normalizes to `{}`, while an explicit GeoJSON
`"properties": null` remains `None` and round-trips as JSON null.
When constructing [`Features`][gometry.Features] directly, omitted or explicit
`properties=None` records `None` for every row; pass `properties={}` when
empty mappings are wanted. Edits return replacement snapshots rather than
changing an existing row.

Use `gm.Features.from_rows(rows)` for native `Feature` rows. For separate
columns, pass **geometries**, not feature records, to `gm.Features` or
`gm.Features.from_columns`. One property mapping broadcasts across rows;
IDs must be aligned. [`features.to_geojson()`][gometry.Features.to_geojson]
writes a GeoJSON FeatureCollection. For projected data, transform the
geometries to a WGS 84 Planar Space before writing.

## `__geo_interface__`

Use [`gm.from_geo_interface`][gometry.from_geo_interface] for one Python
mapping or external provider whose coordinates should be read **as they are**.
It returns a geometry, even for a Feature. Here the coordinates are metres
in UTM zone 32N, not longitude and latitude:

```python exec="on" source="block" result="text"
import gometry as gm

site = {
    "type": "Feature",
    "properties": {"name": "station"},
    "geometry": {"type": "Point", "coordinates": (500_000, 5_800_000)},
}
point = gm.from_geo_interface(site, space=gm.Space(crs=32632))
print(point.to_wkt())
print(point.__geo_interface__["coordinates"])
```

`space=` assigns a planar frame without transforming coordinates. Omit it
to adopt a named `crs` in the mapping, or get unreferenced coordinates if
there is none. Labels must agree in meaning across the Feature, geometry,
nested collection members and any supplied Space. An explicit `gm.Space()`
means *unreferenced* and conflicts with a label.

Type names are case-insensitive. Open polygon rings with at least three
positions close by repeating the first position, including Z. A ring already
closed in XY must also close in Z. A top-level Feature must have a non-null
`geometry`; properties, ID, `bbox` and other annotations are ignored. This
reader doesn't unpack FeatureCollections. Malformed geometry mappings raise
`ParseError` with `format="geo_interface"` and a `path` locating the error.

Pass **Shapely geometries directly** to `gm.from_geo_interface`, `gm.require`
or `gm.GeometryArray` rows. Gometry reads EWKB to preserve axes (including
M and empty Z geometries) and interprets nonzero SRIDs as EPSG codes.
A raw mapping would interpret a third ordinate as Z. For database-local
SRIDs use `gm.from_wkb(shapely.to_wkb(obj, include_srid=True), srids=catalog)`
with your [SRID mapping](#the-database-boundary).

### Rasterio masks

With Rasterio installed and a georeferenced raster open as `src`, use the
same transform when extracting and burning the mask. Rasterio can read
gometry polygons directly:

```python exec="off" title="partial: round-trip the mask of an open Rasterio dataset"
import gometry as gm
from rasterio.features import rasterize, shapes

mask = src.dataset_mask()
space = gm.Space(crs=src.crs.to_wkt())
regions = shapes(mask, mask=mask != 0, transform=src.transform)
rows = [(gm.from_geo_interface(g, space=space), int(v)) for g, v in regions]
restored = rasterize(rows, out_shape=src.shape, transform=src.transform)
```

For pixel coordinates, omit both `transform` arguments and `space=`.

### `Features.__geo_interface__`

`Geometry`, `GeometryArray`, `Feature` and `Features` expose literal Planar
XY or XYZ coordinates with the original polygon winding. Both containers
produce FeatureCollections. The mapping omits CRS and epoch; pass the frame
separately. M, curves, Full, Chart or Spherical geometry and empties whose
axes cannot be represented are rejected.

`features.__geo_interface__` includes properties and IDs, which must be
JSON-compatible. Missing geometries and properties remain `null`; rows
without an ID omit `id`. Use `to_geojson()` instead for [GeoJSON](#geojson)
output with WGS 84 bounds and standardized winding.

## Pickle, multiprocessing, and copies

Pickle applies to durable public value and container types: [`Geometry`][gometry.Geometry],
`GeometryArray`, [`Circle`][gometry.Circle], [`CircleArray`][gometry.CircleArray],
[`CellArray`][gometry.CellArray], [`ListArray`][gometry.ListArray],
[`Features`][gometry.Features], `CRS`, [`H3Cell`][gometry.H3Cell], and
[`S2Cell`][gometry.S2Cell].
Their CRS, epoch, and Z/M metadata remain intact through pickle.

Use these values with tools that serialize through pickle, such as
[`multiprocessing`](https://docs.python.org/3/library/multiprocessing.html),
[`concurrent.futures`](https://docs.python.org/3/library/concurrent.futures.html),
joblib, and pickle-backed caches.

Spatial indexes and prepared
geometries serialize durable input state and rebuild derived acceleration
structures when loaded. A pickled [`Coordinates`][gometry.Coordinates] view
keeps its selected layout and flattened row indexes.
[`GeometryParts`][gometry.GeometryParts] is restored from its parent geometry.
Iterators cannot be pickled.

Both [`copy.copy(features)`](https://docs.python.org/3/library/copy.html#copy.copy)
and [`copy.deepcopy(features)`](https://docs.python.org/3/library/copy.html#copy.deepcopy)
share immutable geometry, property, and ID storage without visiting each row.
Use `features.materialize()` if a small selection should no longer keep its
larger parent buffers alive.

On Python 3.13 and newer, `copy.replace` works with both `Feature` and `Features`.
It shares omitted fields and validates replacement values. An explicit `None`
clears a field; omitting it retains the original.

```python exec="on" source="block" result="text"
from copy import replace

import gometry as gm

feature = gm.Feature(gm.Point(1, 2))
features = gm.Features([feature.geometry])
transformed_geometries = gm.points([3], [4])
updated_row = replace(feature, id=42)
updated_features = replace(features, geometries=transformed_geometries)
```

For named property columns, use `features.with_columns({"rank": new_ranks})`.
The supplied columns must match the feature count. `with_geometries`, `with_ids`
and `select_columns` compose with the same immutable snapshot and alignment rules.

With pickle protocol 5, packed `GeometryArray` payload columns and their offsets
can be sent out of band when the pickler uses `buffer_callback`. Those buffers
are read-only `PickleBuffer` values; the unpickler must receive the collected
buffers. Pickle protocol 5 alone does not make ordinary process-pool transfers
zero-copy or create shared memory.

Circle pickles retain the solved disk, including its exact planar values and
working CRS. Loading does not repeat the optimization or replace the solution
with its rounded center and radius.

### Stored-format compatibility

Treat pickles as specific to the gometry release that wrote them.

The durable state includes coordinate dimensions, CRS definitions, coordinate
epochs, missing rows, group offsets, and spatial-index handles, including removed
handles. Packed numeric columns use little-endian values with fixed-width
offsets, independent of the host architecture. Derived indexes, prepared
geometry, CRS caches, and validation verdicts are rebuilt, so numerical results
and diagnostics can reflect bug fixes and updated CRS authority data.

WKB, WKT, GeoJSON, GeoArrow, and GeoParquet retain their standard formats rather
than acquiring a gometry-specific envelope. GeoParquet carries its own format
version; unknown major versions are rejected. For storage shared with other
applications, use [Arrow and GeoParquet](arrow.md) and check their documented
CRS, epoch, and dimension support. Pickles require gometry and any optional
packages used by the stored objects; only load pickles from trusted sources.

```python exec="on" source="block" result="text"
import pickle

import gometry as gm

point = gm.Point(1, 2, space=gm.Space(crs=4326, epoch=2020.5))
restored = pickle.loads(pickle.dumps(point))
print(restored == point, restored.crs, restored.epoch)
```

!!! note "Dimensional empties"
    WKT and WKB preserve empty axes (`POINT Z EMPTY` stays XYZ). GeoJSON has no
    dimensional-empty or explicit empty-multipart encoding — `to_geojson()` emits
    a coordinate-less top-level empty, and raises rather than dropping a member
    or flattening Z/M identity. Prefer WKT/WKB/[`equals_identical`][gometry.equals_identical]
    when axes or multipart member positions matter.

Coming from Shapely? See [Migrating](../migrating/index.md#coming-from-shapely).

## See also

- [Arrow & storage](arrow.md) — the columnar boundary that carries gometry's epoch extension, plus GeoParquet and lonboard.
- [DataFrames](dataframes.md) — Polars uses the WKB/EWKB binary storage boundary.
- [Ecosystem & interoperability](index.md) — choosing an interchange boundary.

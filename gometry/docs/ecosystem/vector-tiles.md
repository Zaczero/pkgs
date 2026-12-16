---
description: Encode and read Mapbox Vector Tiles (MVT) and experimental MapLibre Tiles (MLT), including vertex and triangle columns.
---

# Vector tiles (MVT and MLT)

[Mapbox Vector Tiles (MVT)](https://github.com/mapbox/vector-tile-spec/blob/master/2.1/README.md)
contain tile-local geometry and scalar attributes for rendering. Use gometry
to prepare a feature snapshot for a tile, encode MVT bytes,
and decode selected layers and properties. The caller owns tile storage and
transport.

## Prepare and encode

### Encode a point layer

For XYZ tiles, start with points in a known coordinate reference system
(CRS). Here the input is WGS 84 longitude and latitude in degrees.

```python exec="on" source="block" result="text"
import gometry as gm

points = gm.points(
    [-73.9857, -73.9851], [40.7484, 40.7489], space=gm.Space(crs=4326)
)
features = gm.Features.from_columns(
    points, columns={'name': ['Empire State Building', 'Koreatown']}
)
tile = gm.Tile(x=1206, y=1539, zoom=12)
payload = gm.to_mvt(features, layer='places', tile=tile)
local = gm.from_mvt(payload, layer='places')
print(list(local.features.column('name')))
```

Use [`Features.from_columns`][gometry.Features.from_columns] for one array per
attribute, or `Features(points, properties=[...])` for one mapping per point.
A single `properties` mapping is a shared row, not a mapping of columns.

### Clipping, buffer and grid rounding

XYZ tiles use planar Web Mercator. By default, gometry clips to the tile plus
the buffer. `extent` sets the number of grid units across the tile; `buffer` is
measured in those units. Pass `clip=False` to keep preselected points outside the
buffer. This also disables per-tile spatial selection for an `MVTSource`, so do
not use it to page through an unfiltered data set.

Curve conversion uses a positional objective of 0.1 continuous grid units
before rounding to the nearest integer; exact ties round toward positive
infinity (for example, −0.5 becomes 0 and 0.5 becomes 1). See
[`mvt_prepare`][gometry.mvt_prepare] for the defaults and simplification methods.

MVT stores XY only. Set `drop_zm=True` to permit discarding Z or M after any
coordinate conversion that needs those ordinates. Components
that collapse on the grid are omitted by default; set `on_collapse='raise'`
to detect them. Missing and empty geometries are also omitted, but their
IDs and properties are still checked. For counts instead of individual
markers, see [render point counts as a cluster layer](../guide/grids.md#render-point-counts-as-a-cluster-layer).

For a different projection or tile scheme, supply a `TileBounds` with bounds
and a planar `space`. Omitted Space means an unreferenced plane. A referenced
frame can use `space=gm.Space(crs=3857, model='planar')`; chart and spherical
models are not affine tile frames. Its upper-left corner maps to `(0, 0)`.

```python exec="on" source="block" result="text"
import gometry as gm

frame = gm.TileBounds((0, 0, 100, 100))
places = gm.Features([gm.Point(25, 75)], ids=[0])
layer = gm.mvt_prepare(places, frame=frame, extent=4096)
payload = gm.to_mvt({'places': layer})
```

`MVTLayer` holds already prepared tile-local geometry. Its `features` and
`extent` can be inspected or encoded again without another projection.

## Reuse a source or consume batches

For repeated tiles, construct an `MVTSource` once. It retains the original
interpreted geometry needed for tile-scale curve refinement, spatial preparation
and tile settings. `target_space` selects its planar preparation Space; omission
means planar EPSG:3857 without an epoch. XYZ requests also accept equivalent
Web Mercator labels, such as ESRI:102100, without an epoch. Custom requests
must match the model, epoch and coordinate frame of the preparation Space.
Use [`with_options`][gometry.MVTSource.with_options] to change tile settings
without preparing the source again. The target Space, declared coverage, and
decision to drop Z/M remain unchanged.

```python exec="on" source="block" result="text"
import gometry as gm

features = gm.Features(
    [gm.Point(-73.9857, 40.7484, space=gm.Space(crs=4326))],
    properties=[{'name': 'Empire State Building'}],
    ids=[1],
)
tile = gm.Tile(x=1206, y=1539, zoom=12)
source = gm.MVTSource(features, extent=4096, buffer=64)
another_policy = source.with_options(tolerance=1, method='vw')

tiles = gm.mvt_tiles({'places': another_policy}, tiles=[tile])
address, payload = next(tiles)
tiles.close()
```

The explicit-address iterator preserves order and repeated addresses, including
empty tiles. Use `min_zoom` and `max_zoom` instead of `tiles` to traverse
nonempty tiles in `(zoom, x, y)` order; this requires clipping to be enabled.
Close an iterator when ending early.
For a valid polygonal coverage, `coverage=True` makes shared boundaries part
of source preparation.

For externally selected data, `mvt_prepare` and `to_mvt` also accept an
iterable of `Features` batches. The iterable is consumed once; the caller
continues to own its reader. `mvt_query_regions` returns conservative rectangles
including the work halo, in planar EPSG:3857 for XYZ tiles or the custom frame's
complete Space. Each returned frame exposes `.bounds` and `.space`. External
spatial selection needs an index in that same Space; these rectangles are not
inverse-projected windows in an arbitrary dataset CRS. See
[select features for a viewport](../guide/indexing.md#select-features-for-a-viewport)
for how to gather feature rows from index results.

## Decode

```python exec="on" source="block" result="text"
import gometry as gm

tile = gm.Tile(x=1, y=1, zoom=1)
features = gm.Features([gm.Point(0, 0, space=gm.Space(crs=4326))], ids=[1])
payload = gm.to_mvt(features, layer='places', tile=tile)
local = gm.from_mvt(payload, layer='places')
print(local.extent)
print(local.features.geometries.to_wkt())

located = gm.from_mvt(
    payload, layer='places', tile=tile,
    target_space=gm.Space(crs=4326, model='chart'),
)
```

Without a tile or frame, decoding returns `MVTLayer` objects with local
integer coordinates. With one, it first places geometry affinely in the planar
tile/frame Space and returns located `Features`. An optional `target_space`
then performs actual shape conversion, including model changes; it does not
relabel projected edges as geographic curves. Omission retains the placement
Space, while an explicit target with `epoch=None` clears its epoch. Decode's
`tolerance` and `unit` use ordinary spatial `to_space` semantics for that
conversion, rather than preparation's integer-grid simplification units. Use
`layers=[...]` to select several layer names, `layer='name'` for one layer,
and `properties=[...]` to select fields. Unknown layer names raise `KeyError`;
unknown property names are skipped. MVT bytes do not carry the tile address,
Space, or coordinate epoch, so retain that context separately.

Feature IDs are unsigned integers; a missing ID remains distinct from ID zero.
MVT properties are strings, booleans, integers, or floating-point values.
Null properties are omitted when encoded. These functions exchange
uncompressed tile bytes.

## Write a PMTiles archive

Install the external archive package with `uv add pmtiles`. Using the `source`
prepared above, stream addressed tiles into its writer:

```python title="partial: archive an existing MVTSource with pmtiles"
import gzip

from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import write

with write("places.pmtiles") as archive:
    for tile, payload in gm.mvt_tiles(
        {"places": source}, min_zoom=2, max_zoom=12
    ):
        archive.write_tile(
            zxy_to_tileid(tile.zoom, tile.x, tile.y),
            gzip.compress(payload, mtime=0),
        )
    archive.finalize(
        {"tile_type": TileType.MVT, "tile_compression": Compression.GZIP},
        {"vector_layers": [{"id": "places", "fields": {"name": "String"}}]},
    )
```

Convert XYZ addresses with `zxy_to_tileid`; gometry's packed `Tile.id` uses a
different encoding. The archive writer owns file storage and directory memory.

## Read and write experimental MapLibre Tiles

Use [`to_mlt`][gometry.to_mlt] to prepare XY features on the same XYZ or
custom grid as MVT and write a v2 tile directly. Without a tile or frame,
the input must already have unreferenced integer tile coordinates. A v2
extent is a power of two from 64 through 2,097,152. Nested properties stay
nested; exact integer IDs are not converted to floating point.

```python exec="on" source="block" result="text"
import gometry as gm

stops = gm.Features(
    gm.points([8, 24], [16, 32]),
    properties=[{'routes': [7, 11]}, {'routes': []}],
    ids=[2**53 + 1, None],
)
tile = gm.to_mlt(stops, layer='stops', extent=64)
layer = gm.from_mlt(tile, layer='stops')
print(layer.vertices.tolist(), layer.properties['routes'])
```

[`from_mlt`][gometry.from_mlt] accepts v1 and v2 layers, including a tile
with both versions. It returns one [`MLTLayer`][gometry.MLTLayer] for
`layer=`, or a name-to-layer mapping in tile order. `vertices` and
`triangles` are read-only NumPy views that keep the local grid alive. XY
coordinates use grid units with Y increasing downward. When present, Z is a
grid integer whose decimal meter step and height reference belong to the
layer; named vertex and triangle measures retain their own types and scope.

For ordinary XY layers, `from_mlt(payload, layer="stops", frame=frame)` returns
placed features directly without building renderer-facing vertex arrays. A tile
or frame can also be supplied to `layer.to_features()`. Without placement,
`layer.to_features()` materializes local XY outlines and feature
properties. Missing cells in a property column become `None` in those
rows; a column does not distinguish an absent row key from a null value.
A mesh, a stored polygon tessellation, a vertical reference or named
measures cannot survive that conversion: inspect the layer columns instead.
To write a decoded mesh or outlined layer without losing that information,
pass the layer to `to_mlt`. Rewriting stored ordinary polygon tessellation
raises `RepresentabilityError`; rebuilding outlines from triangles would
change the geometry. A fresh feature input with a null-valued key inside a
nested map is rejected rather than quietly removing that key.

`from_mlt` checks the tile structure, not polygon validity. For example,
two polygons in a `MultiPolygon` can overlap even when their rings decode
correctly. For an ordinary XY layer, inspect
`layer.to_features().geometries.is_valid` before spatial analysis.
`from_mvt` rejects such overlaps in selected layers, and both writers reject
invalid source polygons when preparing features for a tile or frame.

### Upgrading an MLT cache

Include the writer build in cache keys. The [experimental MLT v2 wire format](https://maplibre.org/maplibre-tile-spec/specification/v2/)
can change without a new layer tag. A mismatched reader can **silently
return the wrong feature IDs or vertex measures**. A successful decode
alone does not establish compatibility.

`to_mlt` does not use FastPFOR or nested row shapes. For cached v2 tiles
from other writers, check that they match the `mlt-core` 0.28 layout:
four interleaved lanes per FastPFOR block, 64-bit FastPFOR offsets for
ALP floating-point values, and no nested row shapes. If in doubt, rebuild
from source with matching writers and readers. If tiles are your only copy,
keep the original reader to recover the data first. Prefer MVT for clients
you have not tested against your MLT writer.

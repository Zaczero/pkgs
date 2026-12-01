---
description: Prepare, encode and decode Mapbox Vector Tiles with immutable features.
---

# Mapbox Vector Tiles

[Mapbox Vector Tiles](https://github.com/mapbox/vector-tile-spec) (MVT) contain
tile-local geometry and scalar attributes for rendering. gometry prepares
[`Features`][gometry.Features] snapshots for a tile, encodes MVT bytes with
[`gm.to_mvt`][gometry.to_mvt], and decodes selected layers and properties with
[`gm.from_mvt`][gometry.from_mvt]. The caller owns tile storage and transport.

## Prepare and encode

```python exec="on" source="block" result="text"
import gometry as gm

features = gm.Features(
    [gm.Point(-73.9857, 40.7484, crs=4326)],
    properties=[{'name': 'Empire State Building'}],
    ids=[1],
)
tile = gm.Tile(x=1206, y=1539, zoom=12)
payload = gm.to_mvt(features, layer='places', tile=tile)
print('encoded bytes:', len(payload))
```

XYZ [`Tile`][gometry.Tile] addresses use Web Mercator. gometry transforms
CRS-aware input, clips it to a buffered work region, and constructs an integer
grid. `extent` controls grid resolution and `buffer` is measured in grid units;
their defaults are 4096 and 64. The default `tolerance=0` preserves grid detail.
Set `tolerance` and `method='vw'` or `'dp'` to simplify in tile-grid units.

```python exec="on" html="true"
from _figures import figure
import gometry as gm

frame = gm.TileBounds((0, 0, 100, 100), crs=None)
tile_extent = gm.box(0, 0, 100, 100)
buffer_halo = gm.box(-12.5, -12.5, 112.5, 112.5)
source_poly = gm.Polygon([(-25, 25), (65, 15), (125, 55), (75, 120), (15, 85)])
prepared = gm.mvt_prepare(
    gm.Features([source_poly], ids=[1]),
    frame=frame,
    extent=4096,
    buffer=512,
)
clipped = gm.from_mvt(
    gm.to_mvt({'area': prepared}),
    layer='area',
    frame=frame,
).geometries

print(figure(
    {
        'source': source_poly,
        'candidate': buffer_halo.exterior,
        'query': tile_extent.exterior,
        'result': clipped,
    },
    'MVT preparation clips source geometry to the tile extent plus buffer halo.',
    alt='A source polygon extends outside the tile extent and buffer halo; the prepared MVT polygon keeps geometry inside the tile extent plus the surrounding buffer halo and trims everything beyond the halo.',
    labels={
        'source': 'source geometry',
        'candidate': 'clip region (tile + buffer halo)',
        'query': 'tile extent',
        'result': 'clipped MVT geometry',
    },
))
```

MVT stores XY only. Set `drop_zm=True` to permit discarding Z or M. Components
that collapse on the grid are omitted by default; set `on_collapse='raise'`
to detect them.

For a different projection or tile scheme, supply a
[`TileBounds`][gometry.TileBounds] with bounds and an explicit CRS. Its
upper-left corner maps to `(0, 0)`.

```python exec="on" source="block" result="text"
import gometry as gm

frame = gm.TileBounds((0, 0, 100, 100), crs=None)
places = gm.Features([gm.Point(25, 75)], ids=[0])
layer = gm.mvt_prepare(places, frame=frame, extent=4096)
payload = gm.to_mvt({'places': layer})
print('layer extent:', layer.extent, '| features:', len(layer.features), '| bytes:', len(payload))
```

[`MVTLayer`][gometry.MVTLayer] holds already prepared tile-local geometry. Its
[`features`][gometry.MVTLayer.features] and [`extent`][gometry.MVTLayer.extent]
can be inspected or encoded again without another projection.

## Reuse a source or consume batches

For repeated tiles, construct an [`MVTSource`][gometry.MVTSource] once. It owns
its projection, spatial index, and tile preparation settings;
[`with_options`][gometry.MVTSource.with_options] shares the source preparation
with a different tile policy.

```python exec="on" source="block" result="text"
import gometry as gm

features = gm.Features(
    [gm.Point(-73.9857, 40.7484, crs=4326)],
    properties=[{'name': 'Empire State Building'}],
    ids=[1],
)
tile = gm.Tile(x=1206, y=1539, zoom=12)
source = gm.MVTSource(features, extent=4096, buffer=64)
another_policy = source.with_options(tolerance=1, method='vw')

tiles = gm.mvt_tiles({'places': another_policy}, tiles=[tile])
address, payload = next(tiles)
tiles.close()
print('tile:', address, '| bytes:', len(payload))
```

The explicit-address [`gm.mvt_tiles`][gometry.mvt_tiles] iterator preserves
order and repeated addresses, including empty tiles. Use `min_zoom` and
`max_zoom` instead of `tiles` to traverse nonempty tiles in `(zoom, x, y)`
order. Close an iterator when ending early. For a valid polygonal coverage,
`coverage=True` makes shared boundaries part of source preparation.

For externally selected data, [`gm.mvt_prepare`][gometry.mvt_prepare] and
[`gm.to_mvt`][gometry.to_mvt] also accept an iterable of
[`Features`][gometry.Features] batches. The iterable is consumed once; the
caller continues to own its reader.
[`gm.mvt_query_regions`][gometry.mvt_query_regions] returns conservative source
[`TileBounds`][gometry.TileBounds] rectangles, including the work halo, for
external spatial selection.

## Decode

```python exec="on" source="block" result="text"
import gometry as gm

tile = gm.Tile(x=1, y=1, zoom=1)
features = gm.Features([gm.Point(0, 0, crs=4326)], ids=[1])
payload = gm.to_mvt(features, layer='places', tile=tile)
local = gm.from_mvt(payload, layer='places')
print(local.extent)
print(local.features.geometries.to_wkt())

located = gm.from_mvt(payload, layer='places', tile=tile, crs=4326)
print('located:', located.geometries.to_wkt(), '| crs:', located.geometries.crs)
```

Without a tile or frame, decoding returns [`MVTLayer`][gometry.MVTLayer] objects
with local integer coordinates. With one, it returns located
[`Features`][gometry.Features]. Use `layers=[...]` to select several layer
names, `layer='name'` for one layer, and `properties=[...]` to select fields.
MVT bytes carry neither their tile address nor their CRS, so retain that
context separately.

Feature IDs are unsigned integers; a missing ID remains distinct from ID zero.
MVT properties are strings, booleans, integers, or floating-point values.
Null properties are omitted when encoded. These functions exchange
uncompressed tile bytes.

## Write a PMTiles archive

Install the external [PMTiles](https://github.com/protomaps/PMTiles) archive
package with `uv add pmtiles`, then stream addressed tiles into its writer:

```python title="partial: requires pmtiles"
import gzip

import gometry as gm
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import write

features = gm.Features(
    [gm.Point(21.01, 52.23, crs=4326)],
    properties={"name": ["Warsaw"]},
)
source = gm.mvt_prepare(features)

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

Convert XYZ addresses with `zxy_to_tileid`; gometry's packed
[`Tile`][gometry.Tile] `.id` uses a different encoding. The archive writer owns
file storage and directory memory.

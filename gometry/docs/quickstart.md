---
description: Find blocks within 500 meters of a station, then cover the area with H3 cells.
---

# Quickstart

Find which blocks intersect a station's 500-meter radius, then cover the area
with [H3](https://h3geo.org/) cells. Requires **CPython 3.11 or newer** — see
[Installation](installation.md) to install `gometry` (`uv add gometry` or
`pip install gometry`).

## 1. Create a station

Create a [`Point`][gometry.Point] in WGS 84 (`EPSG:4326`) with a Chart
[`Space`][gometry.Space]:

```python exec="on" source="block" result="text" session="catchment"
import gometry as gm

geographic = gm.Space(crs=4326, model="chart")
station = gm.Point(2.2945, 48.8584, space=geographic)
print(station)
```

## 2. Buffer by 500 meters

On a [geographic CRS](guide/crs.md), [`buffer(500)`][gometry.Geometry.buffer]
uses a physical radial distance of 500 meters rather than 500 degrees (on Planar
values, `metric='cartesian'` selects coordinate-plane distance instead):

```python exec="on" source="block" result="text" session="catchment"
service_area = station.buffer(500)
print("service area m²:", round(service_area.area))
```

## 3. Load GeoJSON features

[`gm.from_geojson(...)`][gometry.from_geojson] parses a GeoJSON
FeatureCollection into an immutable [`Features`][gometry.Features] snapshot with
aligned geometries and properties. GeoJSON edges are straight in the coordinate
plane, so read them as Planar. For this query, use
[`with_space`][gometry.GeometryArray.with_space] to interpret those coordinates
in Chart Space without moving them:

```python exec="on" source="block" result="text" session="catchment"
payload = '''
{"type":"FeatureCollection","features":[
  {"type":"Feature","id":"champ-edge","properties":{"name":"Champ-de-Mars edge"},
   "geometry":{"type":"Polygon","coordinates":[[[2.290,48.855],[2.296,48.855],[2.296,48.858],[2.290,48.858],[2.290,48.855]]]}},
  {"type":"Feature","id":"trocadero-side","properties":{"name":"Trocadero side"},
   "geometry":{"type":"Polygon","coordinates":[[[2.287,48.860],[2.293,48.860],[2.293,48.864],[2.287,48.864],[2.287,48.860]]]}},
  {"type":"Feature","id":"out-of-range","properties":{"name":"Out-of-range block"},
   "geometry":{"type":"Polygon","coordinates":[[[2.305,48.865],[2.311,48.865],[2.311,48.870],[2.305,48.870],[2.305,48.865]]]}}
]}
'''
geojson_space = gm.Space(crs=4326, model="planar")
features = gm.from_geojson(payload, space=geojson_space)
blocks = features.geometries.with_space(geographic)
properties = features.properties
names = [row["name"] for row in properties]
print(len(blocks), "blocks loaded:", names)
```

```python exec="on" html="true" session="catchment"
from _figures import figure
print(figure(
    {'source': blocks, 'query': service_area, 'anchor': station},
    'The station, its 500 m service area, and the three blocks.',
    alt='A station anchors a 500 m service area drawn over three nearby polygon blocks.',
))
```

## 4. Query with `SpatialIndex`

Build a [`SpatialIndex`][gometry.SpatialIndex] over the blocks and query with
`predicate='intersects'`. [`query`][gometry.SpatialIndex.query] runs a
bounding-box prefilter followed by exact refinement (use
[`candidates`][gometry.SpatialIndex.candidates] for prefilter row indices only):

```python exec="on" source="block" result="text" session="catchment"
idx = gm.SpatialIndex(blocks)
reachable = idx.query(service_area, predicate="intersects")
print("rows intersecting:", reachable.tolist(), "| matched:", [names[i] for i in reachable])
```

```python exec="on" html="true" session="catchment"
matched_rows = set(reachable.tolist())
print(figure(
    {
        'query': service_area,
        'result': [blocks[i] for i in reachable],
        'excluded': [b for i, b in enumerate(blocks) if i not in matched_rows],
        'anchor': station,
    },
    'Two blocks intersect the service area; the third is out of range.',
    alt='The query returns the two intersecting blocks and excludes the out-of-range block.',
))
```

## 5. Cover the service area with H3 cells

[`gm.h3_cover`][gometry.h3_cover] selects the H3 cells touching the service
area. To check a station's membership, use the service area itself with
[`gm.covers`][gometry.covers]:

```python exec="on" source="block" result="text" session="catchment"
cells = gm.h3_cover(service_area, resolution=10)
print("H3 cells:", len(cells), "| source covers station:", gm.covers(service_area, station))
```

```python exec="on" html="true" session="catchment"
print(figure(
    {'candidate': cells.polygon, 'source': service_area, 'anchor': station},
    'H3 cells cover the service area; the geometry still decides membership.',
    alt='H3 cells extend past the source service area, so exact membership uses the source geometry.',
))
```

## Next steps

Read [The mental model](mental-model.md), browse the
[User guide](guide/index.md) (including [Curves & surfaces](guide/curves.md) and
[PostgreSQL & PostGIS](ecosystem/postgis.md)), or look up symbols in the
[API reference](api/index.md).

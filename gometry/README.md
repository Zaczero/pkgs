<p align="center">
  <img src="docs/assets/logo.svg" alt="gometry" width="180">
</p>

<h1 align="center">gometry</h1>

<p align="center">
  <strong>Geospatial engine for Python</strong>, written in Rust.<br>
  One package for geometry, CRS, geodesy, grids, and spatial indexing.
</p>

<p align="center">
  <a href="https://pypi.org/project/gometry/"><img src="https://shields.monicz.dev/pypi/pyversions/gometry" alt="PyPI - Python Version"></a>
  <a href="https://liberapay.com/Zaczero/"><img src="https://shields.monicz.dev/liberapay/patrons/Zaczero?logo=liberapay&amp;label=Patrons" alt="Liberapay Patrons"></a>
  <a href="https://github.com/sponsors/Zaczero"><img src="https://shields.monicz.dev/github/sponsors/Zaczero?logo=github&amp;label=Sponsors&amp;color=%23db61a2" alt="GitHub Sponsors"></a>
</p>

<p align="center">
  <a href="https://gometry.monicz.dev/">Documentation</a> ·
  <a href="https://gometry.monicz.dev/installation/">Installation</a> ·
  <a href="https://gometry.monicz.dev/quickstart/">Quickstart</a> ·
  <a href="https://gometry.monicz.dev/guide/">User guide</a> ·
  <a href="https://gometry.monicz.dev/api/">API reference</a> ·
  <a href="https://gometry.monicz.dev/migrating/">Migrating</a>
</p>

---

- **One package for a specialist stack** — self-contained wheels for geometry,
  CRS transforms, [H3](https://h3geo.org/)/[S2](https://s2geometry.io/),
  geohash/tile keys, and spatial indexing — no system libraries to install
- **Curves and measures stay distinct** — measure the paths retained by the
  geometry's Space. Geographic CRSs default to their ellipsoid; projected CRSs
  use native linear units, and unreferenced values use raw coordinate units.
  Selecting a measurement metric does not change the curve. See the
  [CRS, units & measurement guide](https://gometry.monicz.dev/guide/crs/)
- **Vectorized in Rust** — predicates, overlays, buffering, geodesics, and
  coverage run over packed buffers. Geometry-valued operations return a
  `GeometryArray`; dense measurements and predicates return
  [NumPy](https://numpy.org/) arrays. The same names work on a `Geometry` or on
  a Rust-owned `GeometryArray`
- **Exchange data** — [GeoArrow](https://geoarrow.org/)
  packed arrays for homogeneous XY/XYZ/XYM/XYZM geometries, WKB fallback for
  mixed types, WKT/WKB/EWKB/GeoJSON codecs, and
  [Mapbox Vector Tiles](https://gometry.monicz.dev/ecosystem/vector-tiles/)
- **Keep features together** — immutable
  [feature snapshots](https://gometry.monicz.dev/guide/features/) keep
  geometries, properties, and IDs aligned
- **Grids and indexes on one geometry type** — H3, S2, geohash, and XYZ tiles
  share a typed `CellArray`; spatial indexes keep bounding-box `candidates`
  separate from exact `query`
- **Typed** — stubs, narrowed signatures, public cross-grid protocols, and a
  structured exception hierarchy
- **Apache-2.0 OR MIT** · [Python compatibility](https://gometry.monicz.dev/about/compatibility/)

## Installation

```bash
uv add gometry # or: pip install gometry
```

On x86_64, wheels require an x86-64-v2 CPU (roughly 2009 or newer); arm64
wheels target native arm64. The [installation guide](https://gometry.monicz.dev/installation/)
covers requirements and extras for [PyArrow](https://arrow.apache.org/docs/python/),
[pandas](https://pandas.pydata.org/), [Polars](https://pola.rs/),
[GeoPandas](https://geopandas.org/), and [lonboard](https://developmentseed.org/lonboard/)
notebook maps.

## gometry in action

The same coordinate rectangle has two area measures: Chart Space measures its
straight edges on the CRS ellipsoid in **square meters**, while Planar Space
with `metric='cartesian'` measures its coordinate-plane area in degree².

```python
import gometry as gm

chart = gm.Space(crs=4326, model='chart')
city = gm.box(2.0, 48.0, 3.0, 49.0, space=chart)
station = gm.Point(2.35, 48.85, space=chart)
planar_city = gm.box(
    2.0, 48.0, 3.0, 49.0, space=gm.Space(crs=4326, model='planar')
)
contains_station = gm.contains(city, station)
area_km2 = f'{city.area / 1_000_000.0:.1f} km²'
planar_area = f'{gm.area(planar_city, metric="cartesian"):.4f} degree²'
print(contains_station)  # True
print(area_km2)  # 8217.7 km²
print(planar_area)  # 1.0000 degree²
```

Arrays return NumPy ndarrays instead of Python-object lists:

```python
import gometry as gm
area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326))
points = gm.points([21.0, 30.0], [52.0, 52.0], space=gm.Space(crs=4326))
mask = gm.contains(area, points)
print(type(mask).__name__, mask.tolist())  # ndarray [True, False]
```

## Benchmarks

Faster on 81 of 86 measured workloads against
[Shapely](https://shapely.readthedocs.io/), [Spherely](https://spherely.readthedocs.io/),
[GeoPandas](https://geopandas.org/), [pyproj](https://pyproj4.github.io/pyproj/), and
[h3-py](https://uber.github.io/h3-py/) (faster on every Shapely, pyproj, and h3-py
workload, and 12 of 16 spherical workloads against Spherely). For 1,000 bounding-box
candidate queries, gometry is 1.56× faster than Shapely with 1,000 indexed polygons,
1.60× faster with 5,000, and 1.80× faster with 10,000.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/benchmark-spatial-index-cardinality-dark.svg">
  <img src="docs/assets/benchmark-spatial-index-cardinality-light.svg" alt="Spatial-index query times for 1,000 bounding-box candidate queries: gometry is faster than Shapely across 1,000, 5,000, and 10,000 indexed polygons (1.56× to 1.80× faster).">
</picture>

These are candidate queries, before exact predicate refinement.
[See all workloads, measurements, and methodology](https://gometry.monicz.dev/benchmarks/).

## What it replaces

| Instead of | use |
|---|---|
| [Shapely](https://shapely.readthedocs.io/) geometry, predicates, overlays, constructive ops | `gm.Point/box/...`, `gm.contains(a, b)`, `geom.buffer(...)` |
| [pyproj](https://pyproj4.github.io/pyproj/) transforms and CRS introspection | `geom.to_space(...)`, `gm.CRS(...)`, `gm.crs_*` |
| [GeographicLib](https://geographiclib.sourceforge.io/) / [haversine](https://github.com/mapado/haversine) geodesy | CRS-aware `area`/`length` along retained curves, geodesic point-to-point `distance`, `gm.bearing(..., path='rhumb')` / `point.destination(..., path='rhumb')` |
| [h3-py](https://uber.github.io/h3-py/), [s2sphere](https://s2sphere.readthedocs.io/) | `gm.h3_cover(geom, ...)`, fixed `gm.s2_cover(geom, level=...)` or adaptive `gm.s2_cover(geom, target_cells=...)`, typed cell arrays |
| [pygeohash](https://github.com/wdm0006/pygeohash), [Mercantile](https://mercantile.readthedocs.io/) | `gm.geohash_cover(geom, ...)` / `gm.tile_cover(geom, ...)` |
| [rtree](https://rtree.readthedocs.io/) | `gm.SpatialIndex(values)` with exact-predicate refinement |
| [polyline](https://github.com/frederickjansen/polyline), [openlocationcode](https://github.com/google/open-location-code) | `gm.from_polyline(...)`, `gm.pluscode_*` |

See the [migration guide](https://gometry.monicz.dev/migrating/) for symbol-level
mappings.

## Is gometry right for you?

Use gometry for geometry computation; keep your dataframe or database for
storage and queries. A `GeometryArray` shares one complete Space: CRS, epoch,
and curve model. Choose `model="spherical"` for predicates and boolean
operations on great-circle geometry.

## Support

Bug reports, feature requests, and questions go in the
[GitHub issue tracker](https://github.com/Zaczero/pkgs/issues).

For correctness review, migration help, performance audits, or prioritized
work, commercial support is available through
[monicz.dev](https://monicz.dev). See the
[Support page](https://gometry.monicz.dev/about/support/) for details.

Security disclosures use GitHub's
[private vulnerability reporting](https://github.com/Zaczero/pkgs/security/advisories/new).

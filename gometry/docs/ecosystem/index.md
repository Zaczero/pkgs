---
description: How gometry fits the Python geospatial stack — NumPy, Arrow/GeoArrow, GeoParquet, pandas, polars, GeoPandas, and lonboard, with explicit copy behavior.
---

# Ecosystem & interoperability

Use gometry with NumPy, dataframes, Arrow, and common geometry formats.
The adapters make copying and metadata loss explicit.

## Choose your boundary

- **Coordinates and bulk numeric results** → [NumPy arrays & coordinates](numpy.md).
  NumPy is a required dependency; every dense result is a typed ndarray.
- **Columnar interchange & storage** → [Arrow & storage](arrow.md)
  (Arrow PyCapsules, pyarrow optional, and GeoParquet files).
- **DataFrames** → [DataFrames](dataframes.md) (explicit pandas extension
  storage, Polars WKB Series, and GeoPandas round-trip).
- **Text & binary formats** → [Text & binary formats](text-formats.md)
  (WKB/EWKB, WKT/EWKT, GeoJSON, `__geo_interface__`, pickle).
- **Map tiles** → [Mapbox Vector Tiles](vector-tiles.md) (tile preparation,
  encoding, decoding, and reusable sources).
- **Notebooks & maps** → [Notebooks & visualization](visualization.md)
  (built-in adaptive SVG/HTML previews and interactive lonboard maps).

## Partner matrix

"Native" integrations need no optional install.

| Partner | Install | → gometry | gometry → | CRS carried | Copy/ownership note |
| --- | --- | --- | --- | --- | --- |
| **[NumPy](https://numpy.org/)** | *(required)* | coordinate buffers → constructors / factories | ndarray returns, [`geom.coords`][gometry.Geometry.coords] → matrix / row-index views | n/a | matrix export copies; per-axis columns may borrow |
| **Arrow / [GeoArrow](https://geoarrow.org/)** | *(native capsules)* | consume `__arrow_c_array__`/`__arrow_c_stream__` | export GeoArrow geometry and cell ID/token columns | PROJJSON | packed geometry or primitive cell values |
| **[PyArrow](https://arrow.apache.org/docs/python/)** | `gometry[arrow]` | [`from_arrow`][gometry.from_arrow], [`from_arrow_batches`][gometry.from_arrow_batches] | [`to_arrow`][gometry.Geometry.to_arrow] | PROJJSON | native layouts |
| **[GeoParquet](https://geoparquet.org/)** | `gometry[arrow]` | [`from_geoparquet`][gometry.from_geoparquet] | [`geom.to_geoparquet()`][gometry.Geometry.to_geoparquet], [`arr.to_geoparquet()`][gometry.GeometryArray.to_geoparquet], [`features.to_geoparquet()`][gometry.Features.to_geoparquet] | PROJJSON header | via PyArrow |
| **[pandas](https://pandas.pydata.org/)** | `gometry[pandas]` | [`from_pandas`][gometry.from_pandas] | [`arr.to_pandas()`][gometry.GeometryArray.to_pandas], [`features.to_pandas()`][gometry.Features.to_pandas] | registered `gometry.geometry` dtype | native extension storage |
| **[Polars](https://pola.rs/)** | `gometry[polars]` | [`gm.from_polars(series)`][gometry.from_polars] | [`arr.to_polars()`][gometry.GeometryArray.to_polars], [`features.to_polars()`][gometry.Features.to_polars] | EWKB EPSG SRID only | encode/decode copy |
| **[GeoPandas](https://geopandas.org/)** | `gometry[geopandas]` | [`from_geopandas`][gometry.from_geopandas] | [`arr.to_geopandas()`][gometry.GeometryArray.to_geopandas], [`features.to_geopandas()`][gometry.Features.to_geopandas] | from frame | vectorized WKB |
| **Arrow C consumers** | *(none)* | — | consume gometry `__arrow_c_*__` | metadata | capsule path |
| **[lonboard](https://developmentseed.org/lonboard/)** | `gometry[viz]` | — | [`explore`][gometry.explore] (geometries, features, cells), `GeometryArray._repr_html_` | reprojects toward WGS 84 | Arrow capsule route; inline SVG/HTML previews need no extra |
| **[Shapely](https://shapely.readthedocs.io/)** | *(none)* | `__geo_interface__`, [`GeometryArray([...])`][gometry.GeometryArray] | [`geom.__geo_interface__`](text-formats.md#__geo_interface__), [`Features.__geo_interface__`](text-formats.md#features__geo_interface__) | no (GeoJSON) | — |
| **[pyproj](https://pyproj4.github.io/pyproj/)** | *(none)* | [`CRS(pyproj_crs)`][gometry.CRS] (duck-typed) | [`crs.to_wkt()`][gometry.CRS.to_wkt] / [`to_authority()`][gometry.CRS.to_authority] | — | — |
| **[SciPy](https://scipy.org/) / [scikit-learn](https://scikit-learn.org/)** | *(none)* | — | `np.asarray(geom.coords, dtype=np.float64)` → ndarray | project first | matrix copy |
| **pickle / [multiprocessing](https://docs.python.org/3/library/multiprocessing.html)** | *(none)* | [`pickle.loads`](https://docs.python.org/3/library/pickle.html#pickle.loads) | [`pickle.dumps`](https://docs.python.org/3/library/pickle.html#pickle.dumps) | preserved (+ epoch) | — |

## Optional extras

Install an extra for the adapter you use, such as `pip install "gometry[pandas]"`.
See [Installation](../installation.md#optional-extras) for all extras.

### Zero import cost when unused

`import gometry` does not import pandas, Polars, PyArrow, arro3, GeoPandas, or
lonboard. Adapters import the requested framework when called.

## Python Array API compatibility

Gometry is not a Python Array API provider; see [NumPy arrays & coordinates](numpy.md#python-array-api-compatibility)
for the supported NumPy protocols and coordinate handoff.

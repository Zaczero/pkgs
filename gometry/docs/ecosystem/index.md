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

The extra column names what to install for each adapter; "None" means the base
install already works. CRS shows whether the coordinate reference system survives the
handoff.

| Library | gometry extra | Into gometry | Out of gometry | CRS | Data path |
| --- | --- | --- | --- | --- | --- |
| **[NumPy](https://numpy.org/)** | None; NumPy is always installed | Coordinate arrays passed to constructors and factories | ndarray results; [`geom.coords`][gometry.Geometry.coords] as a matrix or row views | No; coordinates only | Matrix export copies; per-axis columns can share memory |
| **Arrow PyCapsule interface ([GeoArrow](https://geoarrow.org/))** | None | Any object with `__arrow_c_array__` or `__arrow_c_stream__` | GeoArrow geometry and cell ID or token columns that any Arrow library can read | Yes, as PROJJSON | Packed geometry or primitive cell buffers |
| **[PyArrow](https://arrow.apache.org/docs/python/)** | `gometry[arrow]` | [`from_arrow`][gometry.from_arrow], [`from_arrow_batches`][gometry.from_arrow_batches] | [`to_arrow`][gometry.Geometry.to_arrow] | Yes, as PROJJSON | Native GeoArrow layouts |
| **[GeoParquet](https://geoparquet.org/)** | `gometry[arrow]` | [`from_geoparquet`][gometry.from_geoparquet] | [`geom.to_geoparquet()`][gometry.Geometry.to_geoparquet], [`arr.to_geoparquet()`][gometry.GeometryArray.to_geoparquet], [`features.to_geoparquet()`][gometry.Features.to_geoparquet] | Yes, as PROJJSON in the file metadata | Through PyArrow |
| **[pandas](https://pandas.pydata.org/)** | `gometry[pandas]` | [`from_pandas`][gometry.from_pandas] | [`arr.to_pandas()`][gometry.GeometryArray.to_pandas], [`features.to_pandas()`][gometry.Features.to_pandas] | Yes, in the `gometry.geometry` dtype | gometry extension array storage |
| **[Polars](https://pola.rs/)** | `gometry[polars]` | [`gm.from_polars(series)`][gometry.from_polars] | [`arr.to_polars()`][gometry.GeometryArray.to_polars], [`features.to_polars()`][gometry.Features.to_polars] | EPSG codes only, as EWKB SRIDs | WKB encoding and decoding copies |
| **[GeoPandas](https://geopandas.org/)** | `gometry[geopandas]` | [`from_geopandas`][gometry.from_geopandas] | [`arr.to_geopandas()`][gometry.GeometryArray.to_geopandas], [`features.to_geopandas()`][gometry.Features.to_geopandas] | Yes, from the frame's CRS | Vectorized WKB conversion |
| **[lonboard](https://developmentseed.org/lonboard/)** | `gometry[viz]` | — | [`explore`][gometry.explore] maps geometries, features and cells; `GeometryArray._repr_html_` | Reprojected to WGS 84 for display | Arrow PyCapsule interface; the built-in SVG/HTML previews need no extra |
| **[Shapely](https://shapely.readthedocs.io/)** | None | Objects with `__geo_interface__`, for example in [`GeometryArray([...])`][gometry.GeometryArray] | [`geom.__geo_interface__`](text-formats.md#__geo_interface__), [`Features.__geo_interface__`](text-formats.md#features__geo_interface__) | No; GeoJSON has no CRS | GeoJSON-like mappings |
| **[pyproj](https://pyproj4.github.io/pyproj/)** | None | [`CRS(pyproj_crs)`][gometry.CRS] accepts a pyproj CRS | [`crs.to_wkt()`][gometry.CRS.to_wkt], [`crs.to_authority()`][gometry.CRS.to_authority] | The CRS itself | CRS definition text |
| **[SciPy](https://scipy.org/) and [scikit-learn](https://scikit-learn.org/)** | None | — | `np.asarray(geom.coords, dtype=np.float64)` | No; project to a suitable CRS first | Coordinate matrix copy |
| **[pickle](https://docs.python.org/3/library/pickle.html) and [multiprocessing](https://docs.python.org/3/library/multiprocessing.html)** | None | [`pickle.loads`](https://docs.python.org/3/library/pickle.html#pickle.loads) | [`pickle.dumps`](https://docs.python.org/3/library/pickle.html#pickle.dumps) | Yes, with the coordinate epoch | Serialized bytes |

## Optional extras

Install an extra for the adapter you use, such as `pip install "gometry[pandas]"`.
See [Installation](../installation.md#optional-extras) for all extras.

### Zero import cost when unused

`import gometry` does not import pandas, Polars, PyArrow, arro3, GeoPandas, or
lonboard. Adapters import the requested framework when called.

## Python Array API compatibility

gometry is not a Python Array API provider; see [NumPy arrays & coordinates](numpy.md#python-array-api-compatibility)
for the supported NumPy protocols and coordinate handoff.

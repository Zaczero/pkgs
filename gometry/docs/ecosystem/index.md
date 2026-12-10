---
description: How gometry fits the Python geospatial stack — NumPy, Arrow/GeoArrow, GeoParquet, pandas, polars, GeoPandas, and lonboard, with explicit copy behavior.
---

# Ecosystem & interoperability

Use gometry with NumPy, dataframes, Arrow, and common geometry formats.
The adapters make copying and metadata loss explicit.

## Choose your boundary

- **Coordinates and bulk numeric results** → [NumPy arrays & coordinates](numpy.md).
  NumPy is a required dependency; every dense result is a typed ndarray.
- **Columnar interchange and storage** → [Arrow & storage](arrow.md)
  (Arrow PyCapsules without PyArrow, plus GeoParquet files with the `arrow` extra).
- **DataFrames** → [DataFrames](dataframes.md) (explicit pandas extension
  storage, Polars WKB Series, and GeoPandas round-trip).
- **Files and wire formats** → [Text & binary formats](text-formats.md)
  (WKB/EWKB, WKT/EWKT, GeoJSON, `__geo_interface__`, pickle).
- **PostgreSQL and PostGIS** → [PostgreSQL & PostGIS](postgis.md) (the Gres
  driver returns and binds gometry values directly).
- **Map tiles** → [Vector tiles (MVT and MLT)](vector-tiles.md) (tile preparation,
  encoding, decoding, and reusable sources).
- **Notebook previews and interactive maps** → [Notebooks & visualization](visualization.md).

<a id="partner-matrix"></a>

## Other Python interfaces

- Use [`__geo_interface__`](text-formats.md#__geo_interface__) to exchange
  geometry mappings with other libraries without an optional adapter.
- Pass a pyproj CRS to [`gm.CRS`][gometry.CRS], or export a CRS as WKT or an
  authority ID. See [CRS, units & measurement](../guide/crs.md#the-crs-object-and-standards-export).
- Use [pickle](text-formats.md#pickle-multiprocessing-and-copies) to pass gometry
  values between Python processes while retaining their Space.

## Optional extras

Install an extra for the adapter you use, such as `pip install "gometry[pandas]"`.
See [Installation](../installation.md#optional-extras) for all extras.

### Zero import cost when unused

`import gometry` does not import pandas, Polars, PyArrow, arro3, GeoPandas, or
lonboard. Adapters import the requested framework when called.

## Python Array API compatibility

gometry is not a Python Array API provider; see [NumPy arrays & coordinates](numpy.md#python-array-api-compatibility)
for the supported NumPy protocols and coordinate handoff.

---
description: Install gometry from PyPI — self-contained wheels with no system libraries to install, NumPy core dependency, and optional Arrow and DataFrame extras.
---

# Installation

Install gometry from PyPI on CPython 3.11 or newer, including free-threaded
CPython 3.14 and newer.

=== "uv"

    ```bash
    uv add gometry
    ```

=== "pip"

    ```bash
    pip install gometry
    ```

## Requirements

| Requirement | Detail |
|---|---|
| Python | [Supported runtimes and wheel families](about/compatibility.md#python-and-wheels) |
| Runtime dependencies | NumPy 1.26 or newer (2.5 or newer on CPython 3.15+); `typing-extensions>=4.15` on CPython below 3.15 |
| Prebuilt wheels | Linux, macOS, and Windows on `x86-64-v2` and Arm64 |

- Wheels bundle PROJ and its CRS database. To add regional grids, see
  [Transformation resources](guide/crs.md#transformation-resources).
- For Linux wheel families and upstream extra dependencies, see
  [Compatibility](about/compatibility.md).

## Optional extras

Install the extras for the integrations you use. They are imported only when
needed.

| Extra | Purpose |
|---|---|
| `arrow` | [`to_arrow`][gometry.Geometry.to_arrow] / [`gm.from_arrow`][gometry.from_arrow] [PyArrow](https://arrow.apache.org/docs/python/) materialization and [GeoParquet](https://geoparquet.org/) I/O |
| `pandas` | concrete extension storage via [`arr.to_pandas()`][gometry.GeometryArray.to_pandas], [`features.to_pandas()`][gometry.Features.to_pandas], and [`gm.from_pandas()`][gometry.from_pandas] for [pandas](https://pandas.pydata.org/) |
| `polars` | WKB/EWKB Binary Series and DataFrames via [`arr.to_polars()`][gometry.GeometryArray.to_polars], [`features.to_polars()`][gometry.Features.to_polars], and [`gm.from_polars()`][gometry.from_polars] for [Polars](https://pola.rs/) |
| `geopandas` | vectorized `GeoSeries` / `GeoDataFrame` conversion for [GeoPandas](https://geopandas.org/) via [`to_geopandas`][gometry.to_geopandas] and [`Features.to_geopandas`][gometry.Features.to_geopandas] |
| `viz` | interactive [lonboard](https://developmentseed.org/lonboard/) maps via [`gm.explore`][gometry.explore] (geometries, features, cells) and `GeometryArray._repr_html_`; built-in SVG/HTML notebook previews need no extras |

For example, add PyArrow support with:

=== "uv"

    ```bash
    uv add "gometry[arrow]"
    ```

=== "pip"

    ```bash
    pip install "gometry[arrow]"
    ```

Geometry objects also expose Arrow PyCapsules without PyArrow installed.
[Arrow & storage](ecosystem/arrow.md) covers both interfaces.

<a id="verify-and-start-coding"></a>

## Verify

Confirm your install and run your first geographic query:

```python exec="on" source="block" result="text"
import gometry as gm

station = gm.Point(2.2945, 48.8584, space=gm.Space(crs=4326))
corridor = station.buffer(500)
print("area m²:", round(corridor.area))
```

## Build from source

To build from the PyPI source distribution, install the Rust toolchain named in
its `rust-toolchain.toml`, a C/C++ toolchain, and CMake. Then run:

```bash
python -m pip install --no-binary=gometry gometry
```

## Next steps

- **[Quickstart](quickstart.md)** — walk through a complete runnable example:
  buffering a station, loading GeoJSON features, querying a
  [`SpatialIndex`][gometry.SpatialIndex], and covering the area with H3 cells.
- **[The mental model](mental-model.md)** — understand how CRS frames, planar
  topology, and discrete grid keys fit together.
- **[User guide](guide/index.md)** — jump straight to code examples for
  predicates, overlays, CRS transforms, and arrays.
- **[Migrating to gometry](migrating/index.md)** — adapt
  [Shapely](https://shapely.readthedocs.io/),
  [pyproj](https://pyproj4.github.io/pyproj/),
  [h3-py](https://uber.github.io/h3-py/),
  [s2sphere](https://s2sphere.readthedocs.io/), and
  [rtree](https://rtree.readthedocs.io/) workflows.

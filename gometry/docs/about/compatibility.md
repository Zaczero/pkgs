---
description: gometry runtime, platform, optional-integration, and semantic-versioning compatibility matrix.
---

# Compatibility

Check which Python runtimes and platforms can install gometry from a wheel.

<a id="runtime-and-platform-matrix"></a>

## Python and wheels

| Distribution | Coverage |
| --- | --- |
| Interpreter-specific wheels | Standard CPython 3.11–3.15 and free-threaded CPython 3.14–3.15 |
| Stable-ABI wheels | Standard and free-threaded CPython 3.15 or newer, using the same wheel on each platform |

## Platforms

Both wheel families cover Linux (glibc 2.28+ or musl 1.2+), macOS 11+, and
Windows on `x86-64-v2` and Arm64.

Wheels do not require system GEOS, GDAL, or PROJ. See
[Installation](../installation.md#requirements) for Python dependencies.

## Optional integration matrix

Optional dependencies are imported when their adapters are used. Each adapter
defines how it handles copying, CRS, epochs, and missing rows.
On Alpine, the `geopandas` and `viz` extras can require source builds of upstream
dependencies such as Pyogrio and geoarrow-rust-core when matching musllinux
wheels are unavailable. The core, Arrow, pandas, and Polars installations do not
require those extras.

| Boundary | Extra and minimum dependency | Supported entry points | Important boundary behavior |
| --- | --- | --- | --- |
| Arrow / GeoArrow | `gometry[arrow]`, `pyarrow>=24.0.0` for PyArrow objects | [`to_arrow`][gometry.Geometry.to_arrow], [`from_arrow`][gometry.from_arrow] | Geometry uses GeoArrow capsules; cell arrays export primitive IDs or geohash tokens without PyArrow. C providers are trusted ABI participants and their buffer contents are validated. |
| pandas | `gometry[pandas]`, `pandas>=3.0.3`; `gometry[arrow]` for GeoArrow-backed `ArrowDtype` | [`to_pandas`][gometry.GeometryArray.to_pandas], [`from_pandas`][gometry.from_pandas] | Extension storage is shared; object Series rows and GeoArrow-backed Arrow columns are imported, and missing values become missing rows. |
| Polars | `gometry[polars]`, `polars>=1.42.0` | [`to_polars`][gometry.GeometryArray.to_polars], [`from_polars`][gometry.from_polars] | WKB/EWKB retains coordinate records and encodable identifiers, not the curve model or coordinate epoch. Supply the original Space on import when that interpretation matters. |
| GeoPandas | `gometry[geopandas]`, `geopandas>=1.1.4` | [`to_geopandas`][gometry.GeometryArray.to_geopandas], [`from_geopandas`][gometry.from_geopandas] | Accepts planar geometry; explicitly convert non-planar geometry before export. GeoPandas retains supported CRS metadata, not the coordinate epoch. |
| GeoParquet | `gometry[arrow]` | [`to_geoparquet`][gometry.GeometryArray.to_geoparquet], [`from_geoparquet`][gometry.from_geoparquet] | Uses PyArrow and GeoParquet column metadata; see [Arrow & storage](../ecosystem/arrow.md) for CRS and epoch portability. |
| lonboard maps | `gometry[viz]`, `lonboard>=0.16.0` plus its map runtime | [`explore`][gometry.explore], notebook HTML preview | Prepare a planar WGS 84 display copy without changing the source geometry. |
| NumPy | [`numpy` version requirements](../installation.md#requirements) | Coordinate views and dense result arrays | Computed results are writable NumPy arrays; views of gometry-owned storage are read-only (`.copy()` gives a writable array); input buffer capture requires a quiescent producer and copies into native storage. gometry is not a Python Array API provider. See [NumPy arrays & coordinates](../ecosystem/numpy.md). |

For protocol-level details, see [Ecosystem & interoperability](../ecosystem/index.md),
[Arrow & storage](../ecosystem/arrow.md), and [Text & binary formats](../ecosystem/text-formats.md).

## Semantic versioning

- Patch releases fix bugs and documentation without intentionally breaking the
  documented public contract.
- Minor releases may add public APIs.
- Incompatible public removals wait for the next major release unless the API is
  security-sensitive or demonstrably unusable as documented.

## See also

- [Installation](../installation.md) — Python and CPU requirements,
  dependencies, and optional extras.
- [License](license.md) — package and bundled-component licensing.
- [Support](support.md) — issue tracker, security disclosure, and commercial
  support.

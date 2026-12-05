---
description: How gometry's native engine, bundled PROJ, and concurrency model affect Python applications.
---

# Engine and concurrency {#internals}

gometry runs geometry operations in Rust and uses Python for ecosystem
integration. This keeps array operations out of Python loops and lets the
package bundle its geometry and CRS engines together.

## Native and Python responsibilities {#ownership-layers}

| Layer | Responsibility |
| --- | --- |
| Native geometry core | Construction, predicates, overlay, measurement, CRS handling, geodesy, grids, indexing, validation, repair, and geometry I/O. |
| Python interface | Python protocols, type annotations, and optional adapters. |
| CRS transformations | Bundled PROJ reads CRS definitions and supplies datum transformations, including grid-based transforms. Gometry checks Spaces and uses X/Y order regardless of the native axis order. |
| Interchange adapters | Convert between gometry values and Arrow/GeoArrow, dataframes, GeoParquet, and maps. |

## Bundled CRS transformations {#crs-authority-boundary}

Gometry bundles PROJ and its CRS database; no system installation is needed.
The Python API uses X/Y even when an authority definition declares a different
native axis order. See [CRS, units & measurement](../guide/crs.md) for frame
matching, units, and transformation resources.

## Geographic topology {#geographic-quotient-embedding}

Chart topology treats seam-equivalent longitudes and pole aliases as the same
locations. Spherical topology follows great-circle arcs without a longitude
seam; Planar topology uses literal X/Y. Physical measurement does not change the
stored curve model. Results use binary64 coordinates, and an operation reports
an error rather than silently changing topology when rounded coordinates cannot
preserve the required relationships. Z and M behavior remains specific to each operation; see
[geometry and coordinates](../guide/geometry.md#zm-under-operations).

## Data interchange {#hard-boundaries}

Exchange geometry with dataframes and databases through Arrow, GeoArrow, or
WKB. gometry does not provide a storage or SQL engine.

The Arrow C Data Interface is an ABI boundary. Providers must conform to the
interface; gometry copies and validates their data before decoding it. See
[Arrow & storage](../ecosystem/arrow.md) and [Security & untrusted input](security.md)
for the trust and resource boundaries.

## Runtime concurrency

On standard CPython, bulk array operations and scalar predicates and nearest-point
queries can release the interpreter lock after reading their Python inputs. Do not
assume every call can run in parallel. On a
[free-threaded build](compatibility.md#runtime-and-platform-matrix), use the same APIs.

You can share immutable geometries, arrays, cells, CRS values, and grouped
containers between threads. [`SpatialIndex`][gometry.SpatialIndex] supports
concurrent queries. Serialize writes and any queries that must see the index
at a particular point in that write sequence.

Use processes when hard isolation, independent resource budgets, or standard
CPython process-level parallelism is the requirement. [`pickle`](https://docs.python.org/3/library/pickle.html) carries the durable
geometry values and containers, while derived index or prepared state is
reconstructed when loaded.

## See also

- [API conventions](../api/conventions.md) — naming and result conventions.
- [Compatibility](compatibility.md) — runtime and optional-integration matrix.
- [Arrow & storage](../ecosystem/arrow.md) — columnar interchange behavior.
- [Security & untrusted input](security.md) — ingress trust boundaries and limits.

---
description: "Task-oriented map of gometry's user guide: geometry, CRS, geographic topology, predicates, constructive ops, indexing, grids, validation, arrays, and features."
---

# User guide

For signatures and return types, see the [API reference](../api/index.md).

## Geometry and coordinate frames

- [Geometry & dimensions](geometry.md) — construct the seven
  [`Geometry`][gometry.Geometry] types, inspect [`Coordinates`][gometry.Coordinates],
  use linear referencing, and track XY/XYZ/XYM/XYZM layouts.
- [CRS, units & measurement](crs.md) — declare or transform a [`CRS`][gometry.CRS]
  with [`with_space`][gometry.Geometry.with_space] and [`to_space`][gometry.Geometry.to_space],
  control measurement units, manage coordinate epochs, and configure PROJ grids.
- [Curves & surfaces](curves.md) — read, measure and linearize PostGIS circular
  arcs, curve polygons, polyhedral surfaces and TINs.

- [Geographic topology & antimeridian](geographic.md) — periodic longitude
  aliases, polar rings, antimeridian splitting, geographic boxes, and polygon
  boundaries.

## Query and transform

- [Spatial predicates](predicates.md) — boundary semantics for
  [`contains`][gometry.contains], [`covers`][gometry.covers],
  [`within`][gometry.within], equality variants, and DE-9IM.
- [Constructive operations](constructive.md) — [`buffer`][gometry.Geometry.buffer],
  overlays, [`simplify`][gometry.Geometry.simplify], hulls, circles,
  tessellations, and polygonal `coverage_*` operations.
- [Spatial indexing & joins](indexing.md) — bbox
  [`candidates`][gometry.SpatialIndex.candidates] vs. exact
  [`query`][gometry.SpatialIndex.query], [`nearest`][gometry.SpatialIndex.nearest],
  and many-to-many [`join`][gometry.join].
- [Grids & geocodes](grids.md) — H3, S2, geohash, and XYZ tile
  [`CellArray`][gometry.CellArray] keys, `cell_rule`, cell-set algebra,
  space-filling curves, and point geocodes.

## Data pipelines and reliability

- [Arrays & performance](arrays.md) — packed [`GeometryArray`][gometry.GeometryArray]
  columns, broadcasting, missing rows, [`ListArray`][gometry.ListArray], and
  bulk ingest.
- [Features & attributes](features.md) — immutable [`Features`][gometry.Features]
  snapshots with aligned geometries, properties, and IDs.
- [Validation & repair](validation.md) — [`validate`][gometry.Geometry.validate],
  [`make_valid`][gometry.Geometry.make_valid], [`require`][gometry.require], and
  coordinate cleanup (`quantize`, `snap_to_grid`, `remove_repeated_points`).
- [Errors & exceptions](errors.md) — exception hierarchy, structured attributes,
  and troubleshooting.
- [Ecosystem & interoperability](../ecosystem/index.md) — NumPy, GeoArrow,
  GeoParquet, DataFrames, text/binary formats, MVT, and visualization.

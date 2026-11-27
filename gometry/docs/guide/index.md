---
description: "A task-oriented map of gometry's user guide: construct, measure, query, aggregate, repair, exchange, and choose operations."
---

# User guide

For signatures and return types, use the [API reference](../api/index.md).

## Create, inspect, and measure

<span id="construct-and-inspect"></span>
<span id="measure-and-transform"></span>

- [Geometry & dimensions](geometry.md) — construct the seven
  [`Geometry`][gometry.Geometry] families, inspect
  [`Coordinates`][gometry.Coordinates], and work with XY/XYZ/XYM/XYZM values.

- [CRS, units & measurement](crs.md) — declare or transform a
  [`CRS`][gometry.CRS] frame with [`with_crs`][gometry.Geometry.with_crs] and
  [`to_crs`][gometry.Geometry.to_crs], choose the metric, and handle
  antimeridian and epoch rules.

## Query and transform

<span id="test-relationships-and-build-outputs"></span>
<span id="index-join-or-aggregate-on-a-grid"></span>
<span id="choose-between-similar-operations"></span>

- [Spatial predicates](predicates.md) — choose boundary-aware relationships such
  as [`contains`][gometry.contains], [`covers`][gometry.covers], and
  [`within`][gometry.within].
- [Constructive operations](constructive.md) — [`buffer`][gometry.Geometry.buffer],
  overlay, [`simplify`][gometry.Geometry.simplify], [`split`][gometry.split],
  and derive new geometry.

- [Spatial indexing & joins](indexing.md) — retrieve bbox candidates with
  [`SpatialIndex`][gometry.SpatialIndex], refine with an exact predicate, find
  [`nearest`][gometry.nearest] features, or run many-to-many
  [`join`][gometry.join] queries.
- [Grids & geocodes](grids.md) — assign H3/S2/geohash/tile keys in a
  [`CellArray`][gometry.CellArray], select a `cell_rule`, aggregate by cell,
  then refine against source geometry.
- [Choosing the right tool](choosing.md) — compare predicates, prepare versus
  index versus join, clipping, vertex cleanup, and polygonal coverages.

## Work with datasets

<span id="validate-and-repair"></span>
<span id="process-batches-and-exchange-data"></span>

- [Validation & repair](validation.md) — inspect invalid geometry with
  [`validate`][gometry.Geometry.validate], repair it with
  [`make_valid`][gometry.Geometry.make_valid], and choose a precision or cleanup
  operation.

- [Arrays & performance](arrays.md) — use packed
  [`GeometryArray`][gometry.GeometryArray] columns, pairwise broadcasting,
  ragged [`ListArray`][gometry.ListArray] results, and bulk ingestion.
- [Features & attributes](features.md) — keep geometries, properties, and IDs
  aligned in [`Features`][gometry.Features] snapshots while selecting and
  updating rows.
- [Ecosystem & interoperability](../ecosystem/index.md) — choose
  [NumPy](https://numpy.org/), [GeoArrow](https://geoarrow.org/), dataframe, or
  text/binary interchange boundaries.

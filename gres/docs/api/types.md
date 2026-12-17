---
description: Reference for PostgreSQL value types, ranges, arrays, vectors, and decoding and adapter controls.
---

# Types and adapters

See [PostgreSQL to Python mappings](../guide/types.md) for the default types. In an adapter, `T` is the application type and `Native` is the type Gres would otherwise return.

## Decoding and adapters

::: gres.Decoding
    options:
      heading_level: 3

::: gres.TemporalMode
    options:
      heading_level: 3

::: gres.ArrowGeometryMode
    options:
      heading_level: 3

::: gres.WireFormat
    options:
      heading_level: 3

::: gres.TypeBinding
    options:
      heading_level: 3

::: gres.ColumnAdapters
    options:
      heading_level: 3

::: gres.Codec
    options:
      heading_level: 3

::: gres.Adapter
    options:
      heading_level: 3

::: gres.EnumBinding
    options:
      heading_level: 3

::: gres.CompositeBinding
    options:
      heading_level: 3

::: gres.PgValue
    options:
      heading_level: 3

## Temporal

::: gres.PgDate
    options:
      heading_level: 3

::: gres.PgTime
    options:
      heading_level: 3

::: gres.PgTimestamp
    options:
      heading_level: 3

::: gres.Infinity
    options:
      heading_level: 3

::: gres.Interval
    options:
      heading_level: 3

## Containers, text, and binary

::: gres.Range
    options:
      heading_level: 3

::: gres.RangeBounds
    options:
      heading_level: 3

::: gres.MultiRange
    options:
      heading_level: 3

::: gres.Array
    options:
      heading_level: 3

In `to_list()`, `Nested[T]` is an element of type `T` or a list of nested elements, depending on the array's dimensions.

::: gres.BitString
    options:
      heading_level: 3

::: gres.Json
    options:
      heading_level: 3

::: gres.JsonDocument
    options:
      heading_level: 3

## Geometric

::: gres.PgPoint
    options:
      heading_level: 3

::: gres.PgLine
    options:
      heading_level: 3

::: gres.PgLineSegment
    options:
      heading_level: 3

::: gres.PgBox
    options:
      heading_level: 3

::: gres.PgPath
    options:
      heading_level: 3

::: gres.PgPolygon
    options:
      heading_level: 3

::: gres.PgCircle
    options:
      heading_level: 3

## pgvector

::: gres.Vector
    options:
      heading_level: 3

::: gres.HalfVector
    options:
      heading_level: 3

::: gres.SparseVector
    options:
      heading_level: 3

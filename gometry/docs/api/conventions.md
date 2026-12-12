---
description: Naming rules, input/output shapes, Python protocols, equality, and exception hierarchy in gometry.
---

# API conventions

gometry follows a consistent set of naming, typing, and protocol rules across
every geometry, CRS, grid, and index operation.

## Naming and call shape

- **Properties, methods, and free functions** — facts are properties
  (`geom.area`, `geom.bounds`), unary operations are methods (`geom.buffer(1)`,
  `geom.to_space(target)`), and binary relationships are free functions
  (`gm.intersects(a, b)`, `gm.distance(a, b)`). Measurement overrides use free
  functions ([`gm.area`][gometry.area], [`gm.length`][gometry.length]) with `metric=` and `unit=`.
- **Immutable updates and conversions** — `with_<field>` returns a modified copy
  without moving coordinates ([`with_space`][gometry.Geometry.with_space]); `to_<format>` serializes or
  transforms ([`to_space`][gometry.Geometry.to_space], `to_wkb`); `from_<format>`
  parses. [`force_2d`][gometry.Geometry.force_2d] and
  [`force_3d`][gometry.Geometry.force_3d] change coordinate dimensions.
- **Whole-collection `_all` functions** — array methods run row by row
  (`arr.polygonize()`), while `_all` free functions pool an entire sequence
  ([`union_all`][gometry.union_all], [`polygonize_all`][gometry.polygonize_all]).
- **Constructors and grids** — classes construct scalars ([`Point`][gometry.Point],
  [`LineString`][gometry.LineString]); plural functions build packed arrays
  ([`points`][gometry.points], [`line_strings`][gometry.line_strings]). Grid
  functions use `h3_`, `s2_`, `geohash_`, and `tile_` prefixes with domain
  depth names (`resolution`, `level`, `precision`, `zoom`).
- **Typed output options** — keywords such as
  [`CRS.to_projjson(as_dict=True)`][gometry.CRS.to_projjson] select alternate
  representations under one name and narrow the static return type.

## Scalar, array, and ragged outputs

Operations accept one value or a sequence under one name (for example,
[`from_wkt`][gometry.from_wkt]). Binary operations broadcast a scalar against an
array or pair equal-length arrays row by row; unequal array lengths raise
[`GeometryError`][gometry.GeometryError].

- Fresh results are writable [NumPy](https://numpy.org/) `ndarray`s. Zero-copy
  views of gometry storage are read-only; use `.copy()` to edit them.
- Geometry batches are [`GeometryArray`][gometry.GeometryArray].
- Variable-length per-row results are [`ListArray`][gometry.ListArray] (a missing
  row is `None`; a present row with no matches is an empty group).
- Text and diagnostics return Python `list`s when no dense shape fits.

Type annotations preserve geometry kind, nullability, and scalar vs. array
outputs (for example, `Point.buffer` returns `Polygon`; buffering a nullable
array preserves `None` rows). See [Arrays & performance](../guide/arrays.md).

## Python protocols

Geometries and arrays implement standard Python protocols: `a & b` / `a | b` /
`a - b` / `a ^ b` overlays, `str(geom)` / `f"{geom:.2f}"` / `f"{geom:x}"`
formatting, `bool(geom)` (falsy when empty), structural `match`/`case` patterns,
hashing, and sequence indexing/slicing/iteration.

```python exec="on" source="block" result="text"
import gometry as gm

geom = gm.from_wkt("POINT (1.20517 5)")
print(str(geom), "|", f"{geom:.2f}", "|", bool(gm.from_wkt("POINT EMPTY")))

match geom:
    case gm.Point(x, y):
        print("matched point:", x, y)

arr = gm.GeometryArray([gm.Point(0, 0), gm.Point(3, 4)])
print(gm.Point(3, 4) in arr, arr.index(gm.Point(3, 4)))
```

## Equality and comparison

Choose the comparison that matches your intent:

- [`equals`][gometry.equals]: topologically identical point sets (ignores vertex
  order and Z/M).
- [`equals_exact`][gometry.equals_exact]: same coordinate sequence within a
  tolerance, in compatible frames.
- [`equals_identical`][gometry.equals_identical]: exact coordinates, Z/M, and complete
  `Space`. Scalar `==` and `hash()` use this value equality.

`GeometryArray == GeometryArray` compares whole arrays and returns one `bool`;
use `equals_identical(left, right)` for an elementwise boolean mask. For
[`CRS`][gometry.CRS], `==` compares stored definitions; use
[`CRS.same_as`][gometry.CRS.same_as] with `mode="equivalent"` to compare
meaning in declared axis order, `mode="ignore_axis_order"` for horizontal X/Y
compatibility, or `mode="exact"` for strict comparison including metadata.

## Error hierarchy

Invalid geometry, parameter, CRS, and parse errors inherit from
[`GeometryError`][gometry.GeometryError] (a `ValueError` subclass):
[`InvalidGeometryError`][gometry.InvalidGeometryError],
[`CRSError`][gometry.CRSError] (with
[`CRSMismatchError`][gometry.CRSMismatchError] and
[`TransformError`][gometry.TransformError]), and
[`ParseError`][gometry.ParseError].

Three domain exceptions inherit directly from standard built-ins instead of
`GeometryError`:

- [`GeometryTypeError`][gometry.GeometryTypeError] subclasses `TypeError` (wrong
  geometry kind for the operation).
- [`RepresentabilityError`][gometry.RepresentabilityError] subclasses
  `OverflowError` (exact geometric output cannot be represented in binary64).
- [`ResourceLimitError`][gometry.ResourceLimitError] subclasses `RuntimeError`
  (configured output or computation budget exhausted).

Ordinary Python protocol errors keep their built-in types (`TypeError`,
`IndexError`, `StopIteration`). See [Errors & exceptions](../guide/errors.md).

## Z/M, overlay linework, and interchange

- **Z and M layouts** — XY, XYZ, XYM, and XYZM are supported; per-operation
  propagation is summarized in
  [Geometry & dimensions](../guide/geometry.md#zm-under-operations).
- **Overlay linework** — overlays merge degree-two nodes and split only at true
  junctions (matching [`line_merge`][gometry.Geometry.line_merge]), so clipping
  a line with a covering polygon leaves one continuous line.
- **Interchange boundaries** — homogeneous arrays export native
  [GeoArrow](https://geoarrow.org/) coordinate buffers, while mixed types fall
  back to WKB. See [Arrow & storage](../ecosystem/arrow.md),
  [Text & binary formats](../ecosystem/text-formats.md), and
  [Security & untrusted input](../about/security.md).

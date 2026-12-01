---
description: Catch geometry errors, inspect structured exception attributes, and troubleshoot common failures in gometry.
---

# Errors & exceptions

gometry's exception classes are exported directly from `gometry` and integrate
with Python's built-in exception hierarchy so callers can catch by recovery
action:

```text
ValueError
└── GeometryError              invalid geometry, parameter value, or metadata
    ├── InvalidGeometryError   geometry violates a structural or numeric rule
    ├── CRSError               CRS could not be created, identified, exported, or used
    │   ├── CRSMismatchError   operands carry incompatible CRS or epoch metadata
    │   └── TransformError     coordinate transform could not be built or failed
    └── ParseError             malformed WKT, WKB, GeoJSON, Arrow, or cell id/token

TypeError
└── GeometryTypeError          wrong geometry kind for the operation

OverflowError
└── RepresentabilityError      exact geometric result cannot be represented in binary64

RuntimeError
└── ResourceLimitError         output or computation budget exhausted
```

Note that [`GeometryTypeError`][gometry.GeometryTypeError],
[`RepresentabilityError`][gometry.RepresentabilityError], and
[`ResourceLimitError`][gometry.ResourceLimitError] inherit from `TypeError`,
`OverflowError`, and `RuntimeError` respectively — they are **not** caught by
`except GeometryError` or `except ValueError`. Standard Python protocol errors
(`TypeError` for non-numeric arguments, `IndexError`, `StopIteration`, `OSError`,
`MemoryError`) retain their built-in types.

Grid surfaces follow the same split: out-of-range `resolution`/`level`/`precision`/`zoom`
raises `GeometryError`, while a malformed cell ID, token, or quadkey raises
[`ParseError`][gometry.ParseError] with `.format` set (`'h3'`, `'s2'`,
`'geohash'`, `'tile'`, `'quadkey'`).

## Catching errors and batch row notes

Batch parsers fail fast on the first malformed row and attach the failing row
index as a [PEP 678](https://peps.python.org/pep-0678/) `__notes__` entry
without changing the exception type. To skip bad rows explicitly, parse
individually and catch `ParseError`:

```python exec="on" source="block" result="text"
import gometry as gm

try:
    gm.from_wkt(["POINT (1 2)", "POINT (oops)"])
except gm.ParseError as e:
    print(type(e).__name__, "| format:", e.format, "| note:", e.__notes__[0])

try:
    gm.contains(gm.box(0, 0, 1, 1), gm.Point(1, 1, crs=4326))
except gm.CRSMismatchError as e:
    print("mismatch:", e.field, e.left, "vs", e.right)
```

## Structured attributes

Branch on exception classes and structured attributes rather than parsing error
messages. Unused attributes default to `None`:

| Exception | Attributes |
| --- | --- |
| [`GeometryError`][gometry.GeometryError] | `code`, `param`, `value` |
| [`InvalidGeometryError`][gometry.InvalidGeometryError] | `operation`, `row`, `path`, `code`, `detail`, `location` (canonical min-lat/lon witness for geographic topology issues) |
| [`CRSError`][gometry.CRSError] | `crs` |
| [`CRSMismatchError`][gometry.CRSMismatchError] | `field` (`'crs'` or `'epoch'`), `left`, `right`, `index` |
| [`TransformError`][gometry.TransformError] | `source`, `target` |
| [`ParseError`][gometry.ParseError] | `format` (lowercase codec key, incl. `'pickle'`), `position` (zero-based byte offset for WKT/EWKT/WKB) |
| [`GeometryTypeError`][gometry.GeometryTypeError] | `expected`, `got` |
| [`RepresentabilityError`][gometry.RepresentabilityError] | `code` (`'output_unrepresentable'`), `operation` |
| [`ResourceLimitError`][gometry.ResourceLimitError] | `code` (`'output_limit'` or `'work_limit'`), `operation`, `parameter`, `produced`, `limit` |

## Troubleshooting common errors

| Error | Cause & fix |
| --- | --- |
| `CRSMismatchError: ... CRS-free vs "EPSG:4326"` | Operands differ in CRS/epoch — tag with `with_crs(...)` or reproject with `to_crs(...)`. |
| `CRSError: with_crs would re-tag CRS ...` | Geometry already has a CRS — use `to_crs(...)` to reproject, or `with_crs(..., overwrite=True)` to fix a wrong tag. |
| `CRSError: ... epoch requires a CRS` | Set CRS and epoch together (`Point(..., crs=..., epoch=...)`). |
| `InvalidGeometryError: ... cannot carry Z/M` | Format (`to_geojson`, `to_polyline`) lacks Z/M slots — use WKB/WKT/GeoArrow or drop with `with_coordinates(m=None)` / `force_2d()`. |
| `GeometryError: values contains missing geometries` | Dense input required — call `drop_missing()` or `fill_missing(...)` first. |
| `InvalidGeometryError: invalid longitude/latitude` | Coordinates outside native angular domain — check `(x, y)` = `(lon, lat)` order (`swap_xy()` fixes lat/lon input). |
| `ambiguous_full_turn_ring` | Unmarked full-turn ring straddles the equator — add explicit pole closure or split the ring. |
| `RepresentabilityError` / `ResourceLimitError` (`work_limit`) | Binary64 rounding or bounded search could not certify exact output — simplify/snap near-coincident borders or split inputs. |

All exception classes pickle cleanly across `multiprocessing` and
`concurrent.futures` boundaries, preserving class and message. See the
[errors API reference](../api/errors.md) for full class signatures.

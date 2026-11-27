---
description: gometry's security posture for untrusted geometry input, parsing, pickle, and fail-fast validation.
---

# Security & untrusted input

Treat WKB, WKT, GeoJSON, and validated Arrow buffers as untrusted ingress; never
unpickle untrusted data.

## Accepted untrusted formats

Use these formats for untrusted data contents:

- WKB/EWKB via [`gm.from_wkb`][gometry.from_wkb];
- WKT/EWKT via [`gm.from_wkt`][gometry.from_wkt];
- GeoJSON via [`gm.from_geojson`][gometry.from_geojson], including feature metadata;
- Arrow/GeoArrow/GeoParquet after accepting the provider as a trusted ABI
  participant; the buffers and geometry values are still treated as untrusted
  contents.

The readers fail fast with structured [`ParseError`][gometry.ParseError], [`CRSError`][gometry.CRSError],
[`InvalidGeometryError`][gometry.InvalidGeometryError], or [`GeometryError`][gometry.GeometryError]. Parse untrusted bytes with these
readers, catch the structured exception, then validate or repair only the rows
your workflow accepts:

```python exec="on" source="block" result="text"
import gometry as gm

payloads = [
    b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@",
    b"not wkb",
]

for payload in payloads:
    try:
        geom = gm.from_wkb(payload, crs=4326)
    except gm.ParseError as err:
        print("rejected", err.format)
    else:
        print("accepted", geom.to_wkt())

```

Validate topology with [`geom.validate()`][gometry.Geometry.validate] / [`arr.is_valid`][gometry.GeometryArray.is_valid], and call [`make_valid()`][gometry.Geometry.make_valid]
where the workflow accepts repaired shapes.

## Ingress threat model

gometry is an ordinary native extension (like [PyArrow](https://arrow.apache.org/docs/python/),
[NumPy](https://numpy.org/), or [Polars](https://pola.rs/)), not a
sandbox. Its ingress boundaries validate the structures they consume: for
example, Arrow offsets and validity, buffer spans, and supported encoding
shapes are checked before decoding. These checks reject malformed structure;
they do not impose a general payload-size or CPU limit. Arrow providers must
also obey the exported structures, readable spans, capsule names, and release
callbacks; see [Arrow C capsule trust model](../ecosystem/arrow.md#arrow-c-capsule-trust-model).

## Collection and allocation

Construction consumes the supplied iterable and may reserve memory from its
reported length. There is no universal element limit; an unbounded iterable can
keep consuming memory and CPU.

Python-provider exceptions propagate. Native allocation failure can abort the
process rather than raise a catchable `MemoryError`. Limit untrusted payload
sizes and batch lengths before passing them to the extension.

## Generated-output and work limits

Coverage factories and H3 traversal methods default to `max_cells=1_000_000`;
passing `max_cells=None` removes that output-count limit. This limit does not
set a CPU deadline for classification or traversal. WKT, WKB, and GeoJSON
parsers reject excessive recursive nesting, but impose no general byte or
feature-count ceiling. [`CellArray.uncompact`][gometry.CellArray.uncompact]
has no result-count limit.

Other limits belong to specific operations. When an operation documents a
generated-output cap, [`ResourceLimitError.code`][gometry.ResourceLimitError.code] is
`'output_limit'` for that refusal. A bounded exact search may return
`code == 'work_limit'` when it stops before certification; that does not prove
no acceptable result exists.
A [`RepresentabilityError`][gometry.RepresentabilityError] (subclass of `OverflowError`) with `code == 'output_unrepresentable'` means the operation
could not represent its result while preserving the required topology. None of
these operation-specific errors is a general CPU deadline or a global resource
guarantee.

Syntactically valid geometry can still exhaust CPU or memory through enormous
payloads, vertex counts, feature collections, or expensive topology. Run hostile
or multi-tenant workloads in a process with OS memory/CPU limits and a timeout.
Treat [`make_valid`][gometry.Geometry.make_valid], overlay, validation, and exact spatial refinement as potentially
expensive work after a successful parse.
Python thread timeouts are not hard isolation.

<a id="no-panic-invariant"></a>

## Never unpickle untrusted data

[`pickle`](https://docs.python.org/3/library/pickle.html) is for trusted Python object persistence only. It can execute Python code
while loading. For untrusted or cross-service data, use WKB, WKT, GeoJSON,
GeoArrow, or GeoParquet.

## Reporting vulnerabilities

A suspected vulnerability goes to GitHub's
[private vulnerability reporting](https://github.com/Zaczero/pkgs/security/advisories/new)
instead of the public issue tracker.

If private reporting is unavailable, contact the maintainers listed in package
metadata. Security fixes ship in a normal release;
[Compatibility](compatibility.md) states the supported runtimes.

## See also

- [Errors & exceptions](../guide/errors.md) — [`ParseError`][gometry.ParseError], [`InvalidGeometryError`][gometry.InvalidGeometryError], structured attrs.
- [Validation & repair](../guide/validation.md) — [`validate`][gometry.Geometry.validate] / [`make_valid`][gometry.Geometry.make_valid] at the boundary.

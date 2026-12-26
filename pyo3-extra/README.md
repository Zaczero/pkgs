# pyo3-extra

Internal CPython primitives shared by the monorepo's PyO3 extensions. The crate
uses PyO3's objects, conversions, ownership and exception handling directly.

Object construction, borrowed views, reference ownership and interpreter API
selection belong to the PyO3 fork. This crate composes those primitives into
literal caching, macros and protocol helpers; it does not duplicate their C
declarations or object-layout rules.

## Dictionary construction

```rust
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3_extra::dict;

fn message<'py>(
    py: Python<'py>,
    body: &Bound<'py, PyAny>,
    more_body: bool,
) -> PyResult<Bound<'py, PyDict>> {
    Ok(dict!(py, {
        "type" => "http.response.body",
        "body" => body,
        if more_body => {
            "more_body" => true,
        },
    }))
}
```

`dict!` reuses literal keys and values and accepts ordinary `IntoPyObject`
expressions. Both unconditional and conditional forms pass entries to
`PyDict::from_borrowed_items`. On full CPython 3.13+ builds outside Windows,
PyO3 uses a presized bulk constructor that can select compact string-key storage
without intermediate table growth. On limited API builds, Windows, older
CPython versions, and other interpreters, PyO3 inserts entries individually.
Neither path constructs Python pair objects. Borrowed values stay borrowed
during construction. Expressions run once; omitted conditional fields do not
evaluate their values. Conversion errors release temporary construction state
and propagate through the caller's `PyResult`.

Use PyO3's `intern!` directly for individual key lookups. `cached_string!` and
`cached_bytes!` select from a fixed vocabulary with an uncached fallback. Their
caches contain only declared literals, never request values or dynamic schemas.
These static caches follow PyO3's single-interpreter extension model.

## Protocol helpers

- `iter::iter_with_len` acquires an iterator before querying the source length,
  preserving the order of provider errors. `iter::optional_len` distinguishes
  absent length from errors for callers that need separate steps. The reported
  `__len__` can guide a reservation without limiting consumption.
  `__length_hint__` and a Rust iterator's `size_hint` are not exact counts;
  neither licenses unchecked writes or rejection of an otherwise valid input.
- `protocol` admits and invokes Python's integer-index protocol
  (`has_index`, `has_non_bool_index`, `index`) without replacing provider
  exceptions with application-specific errors, and probes PEP 3118 buffer
  support (`supports_buffer`) without acquiring a view. `has_float_slot` checks
  for the type's `nb_float` slot without invoking conversion.
- `types` supplies exact-first downcasting (`cast_exact_first`), runtime GIL
  inspection (`runtime_gil_enabled`), contextvars capture
  (`copy_current_context`), sequence-pattern initialization
  (`initialize_sequence`), and concise module registration (`add_classes!`,
  `add_functions!`).
- `refcount::enable_deferred_refcount` requests CPython 3.14+ deferred
  reference counting (`PyUnstable_Object_EnableDeferredRefcount`) on
  free-threaded full-API builds and is a clean no-op elsewhere.
- `coro::step_coroutine` sends `None` via `PyIter_Send`, distinguishing
  yielded values from return values with `CoroStep`.

Domain-specific validation, error messages and conversion policies belong to
the consuming package.

## Text construction

Use PyO3's `PyString::new_with_writer` to append Rust text, Unicode characters
or existing Python strings directly into Python-owned Unicode storage with the
full CPython 3.14+ API. Native
Python-string appends preserve surrogates and do not request a second UTF-8
representation.

For formats guaranteed to produce ASCII, keep alphabets and output buffers
typed as `std::ascii::Char`. PyO3 converts character slices, arrays and vectors
to Python strings, not lists. `PyString::from_ascii` copies an existing typed
buffer once; `PyString::new_ascii_with` fills the final Python allocation when
the character count is known. Binary inputs remain byte buffers, and general
text remains Unicode.

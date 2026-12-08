# Pending Python exception left unconsumed

CPython stores exceptions in thread-local interpreter state. Calling a
`PyErr_Set*` API or receiving a negative failure status from a CPython protocol
API leaves an exception pending until it is fetched or cleared. Executing
another CPython API or returning a normal Rust value while an exception is
pending triggers `SystemError` or corrupts subsequent interpreter calls.

## Recommendation

Consume the pending exception with `PyErr::fetch(py)` (or `PyErr::take(py)` /
`PyErr_Clear`) on every failure path before calling another CPython API or
returning from Rust. For negative-on-error status APIs, check `< 0` (or use
`pyo3::err::error_on_negative`) and fetch the pending exception before returning
an error.

`extern "C"` callbacks that signal errors directly to CPython via raw return
values and `PyErr_Occurred` / `PyErr::occurred` inspection calls are excluded.

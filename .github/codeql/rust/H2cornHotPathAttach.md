# Tokio request path attaches directly to Python

H2Corn's architecture keeps request-serving Tokio worker threads detached from
CPython, batching all Python interactions through the loop-affine `Pump`.
Calling `Python::attach` directly on a Tokio worker thread creates and tears
down thread states (especially expensive on free-threaded CPython) and bypasses
pump batching and re-entrancy guarantees.

## Recommendation

Dispatch Python work from Tokio tasks through the shard's `PumpEvent` queue
(e.g. `call_awaitable` or `PumpEvent`) rather than calling `Python::attach`
directly. Cold-path startup/shutdown or fatal error formatting helpers that
legitimately attach once are excluded explicitly.

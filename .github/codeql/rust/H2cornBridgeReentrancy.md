# ASGI bridge calls pump-only event-loop operation

H2Corn's event-loop pump enforces CPython's `_enter_task` re-entrancy guard:
constructing eagerly-started `asyncio.Task`s and resolving `RustFuture` done
callbacks must happen exclusively inside `Pump::run`, never inline while an
application task is executing inside ASGI `send()` or `receive()`.

## Recommendation

Enqueue a `PumpEvent` on the shard queue and ring the pump doorbell instead of
constructing tasks or resolving `RustFuture` instances directly from an ASGI
bridge callable.

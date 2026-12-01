---
description: Run h2corn inside an existing asyncio event loop with Server — startup, readiness, ephemeral ports, shutdown, and reuse.
---

# Embedding

Use [`Server`][h2corn.Server] to run one in-process worker inside an existing `asyncio` event loop or test harness. For standalone multi-worker deployments, use the CLI or [`serve()`][h2corn.serve]. Full signatures are in the [API reference](../api/index.md#api-reference).

## Inside an asyncio app

This self-contained script binds an ephemeral loopback port (`127.0.0.1:0`), awaits readiness, reads `server.addresses`, issues a request, and shuts down cleanly:

```python title="embedded.py"
--8<-- "embedded.py"
```

Running `python embedded.py` prints `embedded request: 200`.

`Server.serve()` runs one worker in-process (`workers` must be `1`) and rejects combining [`pidfile`](../configuration.md#option-pidfile) with [`user`](../configuration.md#option-user) or [`group`](../configuration.md#option-group) (use the CLI or `serve()` so the privileged supervisor owns the pidfile).

## Readiness, ephemeral ports, and shutdown

- **[`wait_started()`][h2corn.Server.wait_started]** resolves after listeners are bound and lifespan startup completes. Startup errors and early shutdowns propagate to current waiters; only success is sticky. Waiters may run on any thread's event loop.
- **[`addresses`][h2corn.Server.addresses]** exposes the resolved listener strings once bound; multiple `port=0` TCP listeners share one kernel-assigned port.
- **[`shutdown()`][h2corn.Server.shutdown]** is thread-safe and returns immediately; `serve()` owns the drain wait. Cooperative requests get [`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown) seconds, followed by a second budget for cancellation cleanup. Blocking synchronous Python code cannot be preempted in-process; if a request outlives both budgets, `serve()` raises `RuntimeError`, [`is_draining`][h2corn.Server.is_draining] stays true, and lifespan shutdown waits for release. Use supervised workers when a hard kill bound is required.

## Lifecycle

- **Sequential reuse**: once `serve()` finishes and all requests and lifespan shutdown have released (`is_draining` is false), the same `Server` can `serve()` again.
- **Concurrent calls rejected**: a second `serve()` while active or draining raises `RuntimeError`.
- **Task cancellation**: cancelling the `serve()` task runs the same bounded graceful drain as `shutdown()` and re-raises `CancelledError` when it settles or times out (never the over-budget `RuntimeError`).

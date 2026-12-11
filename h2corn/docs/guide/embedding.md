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

- **[`wait_started()`][h2corn.Server.wait_started]** waits for the server to bind its listeners, finish lifespan startup, and begin accepting connections. It returns immediately while the server is ready. Startup errors and shutdown before readiness reach the calls already waiting. You can wait on another thread's event loop.
- **[`addresses`][h2corn.Server.addresses]** exposes the resolved listener strings once bound; multiple `port=0` TCP listeners share one kernel-assigned port.
- **[`shutdown()`][h2corn.Server.shutdown]** is thread-safe and returns immediately. Await `serve()` for the result of shutdown. Active requests have up to [`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown) seconds to finish, followed by the same amount of time for cancellation cleanup. h2corn cannot interrupt blocking synchronous Python code in an embedded worker. If requests outlive both deadlines, `serve()` raises `RuntimeError` and [`is_draining`][h2corn.Server.is_draining] stays true; lifespan shutdown waits for the requests to finish. Use supervised workers when you need the server to kill workers that miss the deadline.
- **[`wait_closed()`][h2corn.Server.wait_closed]** waits for the current generation to release its resources, or returns immediately when idle. Cancelling this wait does not cancel cleanup. Errors are reported by `serve()`, not by `wait_closed()`.

## Lifecycle

- **Sequential reuse**: after `serve()` finishes, await `server.wait_closed()` before starting the same server again.
- **Concurrent calls rejected**: a second `serve()` while active or draining raises `RuntimeError`.
- **Task cancellation**: canceling the `serve()` task runs the same bounded graceful drain as `shutdown()` and re-raises `CancelledError` when it settles or times out (never the over-budget `RuntimeError`).

---
description: Run h2corn inside an existing asyncio event loop with Server — startup, readiness, ephemeral ports, shutdown, and reuse.
---

# Embedding

Use [`Server`][h2corn.Server] to run one in-process worker inside an existing `asyncio` event loop or test harness. For standalone multi-worker deployments, use the CLI or [`run()`][h2corn.run]. Full signatures are in the [API reference](../api/index.md#api-reference).

## Inside an asyncio app

Bind to `127.0.0.1:0` to let the OS choose a free port. After startup, read the assigned address from `server.addresses`:

```python title="embedded.py"
--8<-- "embedded.py"
```

Running `python embedded.py` prints `embedded request: 200`.

Pass exactly one callable: `Server(app, config)` shares the app across request
loops, while `Server(factory=create_app, config=config)` calls a synchronous
[factory](operations.md#application-factories) on each loop every time the
server starts. Use [`run()`][h2corn.run] for `module:app` strings.

`Server.serve()` requires `workers=1`. To combine [`pidfile`](../configuration.md#option-pidfile) with [`user`](../configuration.md#option-user) or [`group`](../configuration.md#option-group), use the CLI or `run()` instead. The privileged supervisor owns the pidfile.

## Readiness, ephemeral ports, and shutdown

- **[`wait_started()`][h2corn.Server.wait_started]** waits until listeners are bound, lifespan startup has finished and the server is accepting connections. It returns immediately while ready and raises `RuntimeError` during shutdown. If startup fails, existing waiters receive the error. After cleanup, a new wait is for the **next** start; await the original `serve()` task to inspect its failure. You can wait from another thread's event loop.
- **[`addresses`][h2corn.Server.addresses]** exposes the resolved listener strings once bound. For a deployment with one TCP listener, `dataclasses.replace(Config.load(), workers=1).with_tcp(port=0)` keeps the host but selects one worker and an ephemeral port for tests. Multiple TCP listeners requesting port zero share one kernel-assigned port.
- **[`shutdown()`][h2corn.Server.shutdown]** is thread-safe and returns immediately. Await `serve()` for the result.
- **Shutdown deadlines**: active requests have up to [`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown) seconds to finish, followed by the same amount of time for cancellation cleanup. With `0`, h2corn checks each request just after the callbacks queued by `Task.cancel()`. A direct wait can end cleanly, but even propagating cancellation through a child task may take another loop turn and exceed the budget. h2corn cannot interrupt blocking synchronous Python code in an embedded worker. If requests outlive both deadlines, `serve()` raises `RuntimeError` and [`is_draining`][h2corn.Server.is_draining] stays true; lifespan shutdown waits for the requests to finish. Only a supervisor can enforce the deadline by killing the worker.
- **[`wait_closed()`][h2corn.Server.wait_closed]** waits for the current generation to release its resources, or returns immediately when idle. Cancelling this wait does not cancel cleanup. Errors are reported by `serve()`, not by `wait_closed()`. If the lifespan task raises during cleanup after a lifespan timeout, h2corn reports that exception to the task's event loop without replacing the timeout.

## Lifecycle

- **Sequential reuse**: after `serve()` finishes, await `server.wait_closed()` before starting the same server again.
- **Concurrent calls rejected**: a second `serve()` while active or draining raises `RuntimeError`.
- **Custom task factories**: h2corn uses the running loop's `create_task()` for request coroutines, so instrumentation and task factories installed on that loop apply. A factory can trace request and lifespan coroutines and read `server.addresses`. h2corn schedules its own lifecycle tasks separately. If the factory refuses the lifespan coroutine, startup fails even in `auto` mode.
- **Task cancellation**: canceling the `serve()` task runs the same bounded graceful drain as `shutdown()` and re-raises `CancelledError` when it settles or times out (never the over-budget `RuntimeError`).

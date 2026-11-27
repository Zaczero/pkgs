---
description: Run h2corn inside your own event loop with the Server class — startup, shutdown, readiness, and reuse.
---

# Embedding

<span id="which-entrypoint-to-use"></span>

The CLI (`h2corn module:app`) and the [`serve()`][h2corn.serve] function
start the server as a top-level process. Use the [`Server`][h2corn.Server]
class inside an existing [asyncio](https://docs.python.org/3/library/asyncio.html)
event loop or test harness. Full signatures are in
the [API reference](../api/index.md#api-reference).

## Inside an asyncio app

This self-contained example starts a loopback server on an available port,
makes one request, and shuts down:

```python title="embedded.py"
--8<-- "embedded.py"
```

Run it with `python embedded.py`; it prints `embedded request: 200`.

[`Server.serve()`][h2corn.Server.serve] is an async function that runs
until the server is asked to shut down. It runs one worker in the calling
process; `serve()` runs several through the same multi-process
supervisor as the CLI.

`Server.serve()` owns an in-process lifecycle, so it rejects a configuration
that combines [`pidfile`](../configuration.md#option-pidfile) with [`user`](../configuration.md#option-user) or [`group`](../configuration.md#option-group): the pidfile and privilege change
need one supervisor to own their ordering. On Unix, use
[`serve()`][h2corn.serve] or the CLI for that topology; their
supervisor owns the pidfile and manages worker privilege changes.

## Readiness, ephemeral ports, and shutdown

`serve()` runs until the server stops, so run it as a task when you need
readiness or programmatic control. Bind port `0` to let the kernel choose a free
port, await [`Server.wait_started()`][h2corn.Server.wait_started] to read
[`Server.addresses`][h2corn.Server.addresses], and call
[`Server.shutdown()`][h2corn.Server.shutdown] from any thread or coroutine to
stop gracefully:

```python title="embedded_lifecycle.py (requires hello.py)"
import asyncio
from h2corn import Config, Server
from hello import app


async def main() -> None:
    server = Server(app, Config(bind=('127.0.0.1:0',)))
    serving = asyncio.create_task(server.serve())
    await server.wait_started()
    print(server.addresses)  # runtime-assigned address; ready for requests
    server.shutdown()
    await serving


asyncio.run(main())
```

`wait_started()` waits for both listener binding and lifespan startup. A failed
bind, a failed lifespan startup, or a shutdown before readiness raises to
everyone waiting at the time; only success is remembered. Readiness is
process-wide, so a `Server` driven from another thread's loop can still be
awaited from yours. When several TCP listeners bind port `0` (for example
`0.0.0.0:0` plus `[::]:0`), they share one kernel-assigned port.

`shutdown()` returns immediately; `serve()` owns the wait. Cooperative requests
get up to
[`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown)
seconds to finish, then cancellation and cleanup get the same budget again. A
synchronous Python call that blocks the event-loop thread cannot be preempted by
an in-process deadline: if a request outlives both drain periods, `serve()`
raises `RuntimeError`, lifespan shutdown waits for it,
[`is_draining`][h2corn.Server.is_draining] stays true, and a concurrent
`serve()` call raises
`RuntimeError: this Server is still releasing a previous serve() call`. Use
supervised workers when a process-level hard-kill bound is required.

## Lifecycle

One `serve()` call at a time, and a `Server` can be reused once that call has
let go of everything it held.

- **Sequential reuse works.** After `shutdown()`, cancellation, or a startup
  failure — and after any straggling requests and lifespan shutdown have
  finished — the same `Server` can `serve()` again with fresh state.
- **Concurrent calls are rejected.** A second `serve()` while the first is
  still running, or still winding down, raises
  `RuntimeError: this Server already has an active serve() call` or
  `RuntimeError: this Server is still releasing a previous serve() call`.
  [`is_draining`][h2corn.Server.is_draining] distinguishes these states:
  it stays true after `serve()` returns until reuse is safe.
- **Cancellation drains gracefully.** Cancelling the task running `serve()`
  does not abort in-flight work — it starts the same bounded drain as
  `shutdown()`. The difference is what surfaces: cancellation always re-raises
  `CancelledError` once the drain finishes or its budget runs out, never the
  over-budget `RuntimeError`.

---
description: Multi-worker supervision, application factories, signals, rolling reload, shutdown budget, systemd, and structured logs.
---

# Operations

Run the server locally first, then choose how to expose it and how to keep it
running. These commands use `hello:app` from the [Quickstart](../quickstart.md#run-your-first-server).

## Start, check, and stop

```bash
uv run h2corn hello:app
```

In another terminal, check that the app answers at the default address:

```bash
curl --fail http://127.0.0.1:8000/
```

You should get `{"message":"hello from h2corn"}`. In a deployed app, check a
route that reports whether your app is ready. `--check-config` checks the
configuration but doesn't start the app.

Press Ctrl+C to stop the foreground server. For a service, send `SIGTERM`
to the main process or stop it through the service manager. Give it time to
[finish in-flight requests and shut down](#shutdown-budget).

## Choose how to deploy

- If another service terminates HTTPS, run [behind a reverse proxy](proxy.md).
  Define which proxies you trust before using forwarded addresses and schemes.
- If h2corn terminates HTTPS, use [direct TLS](tls.md).
- For more workers on Linux or macOS, see [Worker pool and event loop](#worker-pool-and-event-loop).
  Windows runs one worker in-process. To use an existing event loop, see [Embedding](embedding.md).
- To run under a service manager, start with [containers or systemd](#deployment-environments)
  and use the [configuration reference](../configuration.md#option-index) to set any limits you need.

## Configure the server

### TOML config files

Use a TOML file when you want to keep settings with the deployment. The
following [configuration](../configuration.md) is for a local reverse proxy
and four workers, with worker recycling enabled. For ordinary local runs,
no file is needed.

```toml title="h2corn.toml"
--8<-- "h2corn.toml:1:11"
```

```bash
h2corn hello:app --config h2corn.toml
```

### Worker pool and event loop

```bash
h2corn hello:app --workers 4
```

To choose a Python event loop, set [`--loop`](../configuration.md#option-loop).

### Application factories

A factory is a synchronous, zero-argument function that returns an ASGI app.
h2corn calls it once on each running request loop at startup, including in
replacement workers. Acquire async resources in the returned app's lifespan.

```python title="factory.py"
--8<-- "factory.py"
```

```bash
h2corn factory:create_app --factory
```

In the [Python launcher](../quickstart.md#start-from-python),
pass the constructor itself or its import string as `factory=`:
`run(factory='factory:create_app', config=Config.load())`.

### Free-threaded Python

On free-threaded CPython, `--loop-threads` sets the number of Python event loops running in parallel **per worker**. GIL builds ignore it:

```bash
h2corn hello:app --loop-threads 4
```

Each loop has its own ASGI lifespan and state. Use an [application factory](#application-factories) if loops also need separate app objects.

Secondary loops require the built-in `asyncio` or `uvloop` factory. Embedding in an unrecognized custom loop rules out secondary loops. [`--runtime-threads`](../configuration.md#option-runtime_threads) sets the size of the Rust I/O pool independently.

### Budget for uploads

h2corn can read body bytes before your first `receive()`. A small upload may
already be in the buffer that held the headers. An application memory limit
can't count these bytes, socket buffers or TLS overhead.

- **HTTP/1.1** handles one request at a time per connection. For streamed
  bodies, the queue holds 32 messages and the parser can wait with another.
  A run of 8 KiB reads can put about 264 KiB ahead of the app. That's an
  example, not a byte limit: buffer sizes and chunk batching vary.
- **HTTP/2** allows up to 8 MiB of outstanding upload data **in total per
  connection** by default. Each stream starts with 256 KiB, so an upload
  the app hasn't read yet leaves room for others. On the first body read
  or WebSocket acceptance, the stream can grow to 8 MiB. A large upload
  can take an extra round trip and can then use the whole connection.
  Set [`h2_initial_stream_window_size`](../configuration.md#option-h2_initial_stream_window_size)
  to an integer for a fixed window: `8388608` restores the previous behavior.
  Lower [`h2_initial_connection_window_size`](../configuration.md#option-h2_initial_connection_window_size)
  to reduce total buffering. Smaller windows can slow uploads on high-latency links.

Use [`limit_connections`](../configuration.md#option-limit_connections) and
[`limit_concurrency`](../configuration.md#option-limit_concurrency) to bound
connections and active requests per worker. Neither has a default cap.
[`limit_request_body_size`](../configuration.md#option-limit_request_body_size)
limits each upload, not the memory used by simultaneous requests. The body
idle timeout limits gaps in input, not the duration of a slow upload.

### Slow readers

`await send(...)` waits for h2corn to accept the bytes, not for the client to read them. A download can therefore advance several chunks before the application sees backpressure. If the client resets the stream, stop sending and [release the download resources](#cleanup-after-a-client-disconnect). Do not retry an interrupted write.

A slow download has no time limit as long as it keeps making progress.
The [response stall timeout](../configuration.md#option-timeout_response_stall)
(default 60 seconds) closes a blocked HTTP/1 connection or resets an HTTP/2
stream waiting for flow-control credit. It does not time the application
between writes. Use `RequestPolicy` to change this limit for a path.

HTTP/2 streams share a socket. If the socket stalls, the separate
[write timeout](../configuration.md#option-timeout_h2_write) closes the
whole connection after 60 seconds by default.

Socket writes renew these timers. On Linux and macOS, h2corn also checks
whether the socket's send queue is shrinking, including over TLS. Elsewhere,
a very slow reader may not free enough buffer space for another write in
time. If a client reads ahead and stops taking data from the socket for
longer than the timeout, raise the timeout to cover that gap.

A timeout after headers leaves the client with an incomplete response, not
a second status. Treat it like a disconnect: a pending `send()` may fail
or the application task may be cancelled. Close files in `finally` or with
a context manager. A `200` in the access log does not confirm delivery.

After the [WebSocket closing handshake](websockets.md#closing-handshake), the server ends the HTTP/2 stream, not the connection. A client can wait to see `END_STREAM` before sending its own. If its half is still open one second after the server flushes `END_STREAM` (or sooner with a shorter `timeout_graceful_shutdown`), h2corn cancels only that stream. Neither this timeout nor a client reset after the flush cancels application cleanup. The normal shutdown deadline still applies.

### Cleanup after a client disconnect

On HTTP/1.1 and HTTP/2, h2corn can cancel the request task **after** `receive()` returns [`http.disconnect`](../asgi.md#http-disconnects) or `send()` raises [`SendAfterCloseError`][h2corn.SendAfterCloseError]. That cancellation can interrupt an `await` even inside `finally`.

Release synchronous resources in `finally`. If a download source supports closing in a separate task, call `await close_stream(stream)` in `finally` instead of awaiting `stream.aclose()` directly:

```python
import asyncio


async def close_stream(stream):
    closing = asyncio.create_task(
        asyncio.wait_for(stream.aclose(), timeout=1)
    )
    try:
        await asyncio.wait({closing})
    finally:
        await closing
```

Cancelling `asyncio.wait()` leaves the close task running. The `finally` block waits for it to finish before propagating cancellation. If closing fails or times out, that exception propagates instead. A second cancellation can interrupt the wait.

Choose a timeout that fits your shutdown budget. The example gives `aclose()` one second before requesting cancellation.

## Reload and scale

### Signals

Send signals to the supervisor PID (set [`--pidfile`](../configuration.md#option-pidfile) for stable PID tracking):

| Signal | Effect |
| --- | --- |
| `SIGINT` / `SIGTERM` | Graceful shutdown: take [queued connections](#shared-ports-across-processes) within budget, drain requests, run lifespan shutdown, exit. |
| `SIGHUP` | Rolling application reload: spawn each replacement, wait for lifespan and listener readiness, then retire the predecessor. |
| `SIGTTIN` | Scale up by one worker. |
| `SIGTTOU` | Scale down by one worker (minimum one). |

#### What `SIGHUP` reloads

Watch for `worker_ready` after startup and `reload_complete` after all old workers exit; if `replacement_aborted` reports a partial reload, fix the failure and send `SIGHUP` again to replace the whole fleet.

For rolling code updates, pass an import string and keep the launcher separate.
The CLI puts [`--app-dir`](../configuration.md#command-app_dir) (default: the
working directory) first on `sys.path`. `run()` uses Python's existing search
path. In either case, workers inherit modules already imported by the
supervisor, so don't import the application in the launcher.

| State or input | `SIGHUP` behavior | Apply a change with |
| --- | --- | --- |
| CLI target or import string passed to `run()` as `app` or `factory` | Resolved in each replacement worker | `kill -HUP <supervisor-pid>` |
| Callable passed to `run()` as `app` or `factory` | Inherited from the supervisor; factories run again | Restart supervisor to load changed code |
| TOML file ([`--config`](../configuration.md#command-config)) | Not re-read | `--check-config`, then restart supervisor |
| `H2CORN_*` environment variables | Not re-read | Restart with new environment |
| [`--env-file`](../configuration.md#command-env_file) | Not re-read | Restart supervisor |
| Bind addresses, limits, worker count | Not re-read | Restart (or `SIGTTIN`/`SIGTTOU` for worker count) |
| TLS cert, key, CA bundle, ALPN | Unchanged | See [TLS rotation and restart](tls.md#rotation-and-restart) |

### Shared ports across processes

[`--reuse-port`](../configuration.md#option-reuse_port) sets `SO_REUSEPORT` on TCP listeners so independent server processes can bind the same port during blue/green deploys. Workers of one server already share the supervisor's inherited listener without it.

Start both generations with `--reuse-port`. Wait for the new supervisor's `READY=1` or a response identifying the new version before sending `SIGTERM` to the old supervisor. A successful connection alone can still be reaching the old version.

On shutdown, h2corn takes queued connections within the connection limit and shutdown budget, then closes its listeners before waiting for requests to finish. It waits briefly for a handshake and the first request byte, not the full shutdown budget for an unused connection. Without a replacement, new connections are refused. A shared `fd://` listener stays open in its owner (for example, systemd), which also retains its queue.

A TCP handshake or connection entering the queue at the last close can still reset. To avoid that race, switch traffic between separate ports at a load balancer; on Linux, `net.ipv4.tcp_migrate_req=1` can also reduce resets between compatible listeners, but affects the whole network namespace.

### Worker recycling

```bash
h2corn hello:app --workers 4 --max-requests 50000 --max-requests-jitter 5000
```

Each worker retires after `max_requests` plus up to [`--max-requests-jitter`](../configuration.md#option-max_requests_jitter) requests so restarts stagger across the pool.

## Health and shutdown

### Health checks and crash backoff

Each worker's primary event loop sends periodic heartbeats to the supervisor.
The supervisor replaces a worker after [`--timeout-worker-healthcheck`](../configuration.md#option-timeout_worker_healthcheck)
seconds of silence. Set `none` to disable the check. A heartbeat doesn't show whether a
secondary loop is stuck in a blocking call.

Crashed workers restart with exponential backoff, from 0.1 s up to 1 s. When three workers in a row exit without any worker becoming ready in between, and none is serving, the supervisor stops. The CLI exits 1; [`run()`][h2corn.run] raises `SystemExit(1)`.

If a running loop loses its ASGI lifespan, the worker stops accepting
connections. The supervisor replaces that worker, not the entire pool.
The [shutdown budget](#shutdown-budget) still applies to its cleanup:
continuing to send heartbeats does not extend the deadline. The server
does not replay any requests that were in progress.

### Startup failures

Readiness requires successful startup on every serving loop and native
listener readiness. With the default `lifespan="auto"`, an exception while
calling the app or awaiting its first lifespan response can mean the app
doesn't support lifespan. h2corn continues without it. If startup is essential
(for example, to open a database pool), use `lifespan="on"`. An explicit
`lifespan.startup.failed` stops startup in either mode.

A crash after `lifespan.startup.complete` but before readiness still counts
as a startup failure. Rolling replacements (`SIGHUP` or `--max-requests`)
wait until all initial workers are ready. After that, a replacement still waits for the worker it
will replace to start. Repeated signals for the same worker are coalesced.

A supervised worker logs the reason once and normally exits with status 3 if it cannot
import the application, the factory raises or returns a non-callable, or ASGI
lifespan startup fails or exceeds
[`--timeout-lifespan-startup`](../configuration.md#option-timeout_lifespan_startup).
Import and factory errors include `sys.exit()` and are fatal to that worker
even with lifespan disabled. The supervisor handles failures according to the worker's role:

| When startup fails | Result |
| --- | --- |
| Before every worker has become ready | The CLI exits 1; [`run()`][h2corn.run] raises `SystemExit(1)`. The supervisor does not retry startup. Other workers or loops may already have run their own startup code. |
| Replacement during a `SIGHUP` reload or [`--max-requests`](../configuration.md#option-max_requests) recycle | The running workers keep serving and queued replacements are canceled. Send `SIGHUP` to retry. |
| Worker added by `SIGTTIN` | The supervisor withdraws the increment unless a concurrent `SIGTTOU` already canceled it. Existing workers keep serving. Send `SIGTTIN` to retry. |
| Replacement for a worker that crashed | Retried with the crash backoff above. |

Once a worker reports an import, factory, or lifespan startup failure, the supervisor gives
the worker one `timeout_lifespan_shutdown` window to roll back on all loops.
If cleanup overruns, the supervisor kills the worker and records a startup
failure, not a crash. Heartbeats don't extend the window.
Setting `timeout_lifespan_startup` to `none` disables the startup timer, not
this cleanup deadline. Setting `timeout_lifespan_shutdown` to `none` allows
unlimited rollback. An embedded [`Server`][h2corn.Server] has no supervisor:
use [`wait_closed()`][h2corn.Server.wait_closed] to wait for retained cleanup.

### Shutdown budget

For a supervised POSIX service, set the service manager stop timeout to cover
request draining, cancellation cleanup, and ASGI lifespan shutdown.
Requests have up to [`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown)
to finish, and any still active are canceled and get the same amount of time
to clean up. Once all request tasks finish, the worker runs lifespan shutdown
concurrently on its serving loops. They share one window of up to
[`timeout_lifespan_shutdown`](../configuration.md#option-timeout_lifespan_shutdown).
Allow time for all three phases:

```text
2 * timeout_graceful_shutdown
+ timeout_lifespan_shutdown
+ margin for signal delivery and process reaping
```

At the defaults (`30s` and `30s`), the phase budgets total `90s`; `100s` leaves
`10s` for the margin. A graceful timeout of `0` skips the wait for in-flight
requests, not lifespan shutdown. Setting `timeout_lifespan_shutdown` to `none`
removes its deadline, so no finite service manager timeout can guarantee that
lifespan shutdown finishes. With `lifespan=off` there is no lifespan phase.

<figure class="shutdown-budget">
  <div role="img" aria-label="Request draining, cancellation-resistant cleanup, and lifespan shutdown each run for up to thirty seconds in sequence, totaling ninety seconds. Ten seconds of signal delivery and reaping margin bring the stop budget to one hundred seconds before the service manager sends SIGKILL.">
    <p class="worker" style="--start: 0; --end: 30"><strong>0–30 s</strong> Worker: request drain (<code>timeout_graceful_shutdown</code>)</p>
    <p class="worker" style="--start: 30; --end: 60"><strong>30–60 s</strong> Worker: cancellation cleanup (<code>timeout_graceful_shutdown</code>)</p>
    <p class="worker" style="--start: 60; --end: 90"><strong>60–90 s</strong> Worker: lifespan shutdown (<code>timeout_lifespan_shutdown</code>)</p>
    <p class="supervisor" style="--start: 90; --end: 100"><strong>90–100 s</strong> Supervisor: signal delivery and reaping margin</p>
    <p class="deadline" style="--start: 0; --end: 100"><strong>0–100 s</strong> Service manager: <code>TimeoutStopSec=100s</code>, then SIGKILL</p>
  </div>
  <figcaption>Phases run sequentially; a shorter service-manager timeout sends SIGKILL into whichever phase is still running.</figcaption>
</figure>

The supervisor kills any retiring worker that exceeds its phase deadline.
Connection closing shares the request drain budget. Even at zero grace, the
supervisor allows at least one second for signal delivery and confirmation
that requests have released. Include that second in the margin for short
timeouts. This doesn't delay request cancellation: a worker that never
confirms the drain can still be killed even with unlimited lifespan shutdown.

### Closing client connections

Closing connections still count toward [`limit_connections`](../configuration.md#option-limit_connections)
while h2corn drains input. This drain does not extend an in-progress worker shutdown.

## Deployment environments

### Containers and Kubernetes

`exec` h2corn as PID 1 so it receives `SIGTERM` and reaps workers:

```dockerfile title="Dockerfile"
ENTRYPOINT ["/srv/app/.venv/bin/h2corn", "myapp.asgi:application", "--config", "/etc/myapp/h2corn.toml"]
```

For [`docker stop -t`](https://docs.docker.com/reference/cli/docker/container/stop/#stop-container-with-timeout--t---timeout)
and Compose [`stop_grace_period`](https://docs.docker.com/reference/compose-file/services/#stop_grace_period),
allow the full [shutdown budget](#shutdown-budget).
For example, with 5 seconds for draining, another 5 for cancellation cleanup,
and 30 for lifespan shutdown, allow 50 seconds (including a 10-second margin).
Add these settings to the h2corn service in Compose:

```yaml title="compose.yaml"
environment:
  H2CORN_TIMEOUT_GRACEFUL_SHUTDOWN: "5"
  H2CORN_TIMEOUT_LIFESPAN_SHUTDOWN: "30"
stop_grace_period: 50s
```

For the same settings on a standalone running container named `myapp`, use
`docker stop -t 50 myapp`. Docker sends `SIGTERM` by default, then `SIGKILL`
if the stop timeout expires.

- **Probes**: Kubernetes does not consume systemd `READY=1` or internal worker heartbeats; expose an application route (e.g. `/healthz`). Kubernetes HTTP probes speak HTTP/1.1, so `--no-http1` listeners need a TCP probe, an HTTP/1.1 proxy endpoint, or a separate listener.
- **Termination**: set `terminationGracePeriodSeconds` to cover the [shutdown budget](#shutdown-budget) plus any `preStop` hook delay.

### systemd readiness

Under `Type=notify` (`NOTIFY_SOCKET`), h2corn sends `READY=1` once every worker is accepting connections and `STOPPING=1` when shutdown begins. Notifications do not extend `TimeoutStartSec` or `TimeoutStopSec`.

#### Full systemd unit

`ExecStartPre` validates TOML and TLS before startup; `ExecReload` sends `SIGHUP` (application code only). Set [`TimeoutStopSec`](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html#TimeoutStopSec=) to cover the [shutdown budget](#shutdown-budget) (`100s` here with default timeouts). If the TLS key is root-only (`0600`), run the supervisor as root and drop privileges with [`--user`](../configuration.md#option-user)/[`--group`](../configuration.md#option-group) instead of setting `User=` in the unit.

```ini title="myapp.service"
[Unit]
Description=myapp ASGI service
Wants=network-online.target
After=network-online.target

[Service]
Type=notify
NotifyAccess=main
User=myapp
Group=myapp
WorkingDirectory=/srv/myapp
EnvironmentFile=/etc/myapp/h2corn.env
ExecStartPre=/srv/myapp/.venv/bin/h2corn --check-config --config /etc/myapp/h2corn.toml
ExecStart=/srv/myapp/.venv/bin/h2corn myapp.asgi:application --config /etc/myapp/h2corn.toml
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=2s
KillSignal=SIGTERM
TimeoutStartSec=75s
TimeoutStopSec=100s
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/lib/myapp

[Install]
WantedBy=multi-user.target
```

### Process identity

```bash
sudo h2corn hello:app \
  --bind 0.0.0.0:443 \
  --certfile /etc/ssl/example/fullchain.pem \
  --keyfile /etc/ssl/example/privkey.pem \
  --user www-data \
  --group www-data
```

The supervisor binds listeners, reads TLS PEM files (so private keys may remain `root:root` mode `0600`), and sets Unix socket ownership and [`--unix-permissions`](../configuration.md#option-unix_permissions). Workers drop privileges before resolving import strings. Passing an already imported callable to `run()` does not defer its import.

If systemd already runs h2corn with the intended privileges, [unset inherited
`user` and `group` overrides](../configuration.md#command-unset) instead of
setting them to empty values.

## Logs and metrics

### Structured logs

[`--log-format`](../configuration.md#option-log_format) `json` writes one JSON object per line to stderr for lifecycle, error, and access records. Numeric fields remain numbers; timestamps are left to the log collector.

After logging a fatal worker failure, the supervisor exits with status 1
without adding a traceback to the log. Python launchers can catch `SystemExit`
from [`run()`][h2corn.run]. This does not change exceptions from the embedded
[`Server`][h2corn.Server].

Starting a worker and serving one request can produce records like these:

```json
{"level":"info","event":"listening","pid":1200,"url":"http://127.0.0.1:8000"}
{"level":"info","event":"worker_started","pid":1200,"worker_pid":1234}
{"level":"info","event":"request","pid":1234,"client":"203.0.113.7:54321","method":"GET","target":"/items?q=1","protocol":"HTTP/2","status":200,"duration_ms":0.420,"rx_bytes":0,"tx_bytes":218}
```

#### Reading records

Every record includes `level` (`info`, `warning`, or `error`), `event`, and `pid`; worker events add `worker_pid`. HTTP error statuses stay `info` access records, and ordinary client disconnects or malformed traffic do not emit `error` logs.

| Event | Key fields and meaning |
| --- | --- |
| `starting`, `listening` | Server version and bound `url`. |
| `worker_started`, `worker_ready`, `worker_stopped` | Worker spawned, ready to serve, or reaped (`worker_pid`). |
| `reload_complete` | Rolling reload finished (`replaced` workers). |
| `request` | `client`, `method`, `target` (includes query string; no headers or body), `protocol`, `status`, `duration_ms` (post-header handling), `rx_bytes` (request body bytes read), `tx_bytes` (response body bytes accepted for output). |
| `websocket_closed` | Same connection/payload fields with `close_code` instead of `status`; handshake itself logs an HTTP `request` record. |
| `failed` | `subject` and `detail` for server failures. |
| `worker_failed`, `cli_error` | Uncaught failure `detail` including Python traceback and exception chain. For [startup failures](#startup-failures), `worker_failed` identifies the `phase` (application import, application factory or lifespan startup) and `detail` gives the reason. |
| `supervisor_failed` | Fatal supervisor error. `detail` explains why the service stopped; check the worker records for the original failure. |
| `replacement_aborted`, `scale_up_withdrawn` | A [startup failure](#startup-failures) after readiness: queued replacements were canceled, or a `SIGTTIN` increment was withdrawn; `workers` is the count kept serving; for `SIGHUP`, `replaced` and `previous` give the split. |

Event names and existing field types/units remain stable within a major release; consumers should ignore newly added events or fields (see [Release policy](../about/compatibility.md#release-policy)). [`--no-access-log`](../configuration.md#option-access_log) with `--log-format json` suppresses per-request records while keeping JSON diagnostics.

In text and JSON access logs, h2corn replaces the values of common query
parameters such as `token`, `key` and `code` with `REDACTED`. It matches
literal names without regard to ASCII case, not percent-encoded spellings.
The application still receives the original query. Keep secrets out of URLs:
other parameters and the path can appear in logs.

#### Access logs under backpressure

Each worker writes access records to stderr in the order that worker queued them.
During a rolling reload or with multiple workers, records from different workers can
interleave; use the `pid` field to distinguish them. A worker does not wait for the
collector in the request path. It can hold up to 1 MiB of pending access records and
another 1 MiB of records being written. If a whole record does not fit, the worker
counts it as dropped and reports the count once the collector can read again. In
JSON this is a `failed` record with `subject` set to `access log sink` and a numeric
`dropped_lines` field.

On graceful shutdown or worker replacement, access logs get up to 500 ms to reach
stderr. A persistently blocked, disconnected, or rate-limiting collector can still
lose records. Access logs are not an audit trail. Worker lifecycle and application
error diagnostics are written separately and can still wait on a blocked stderr.

#### Application logging

h2corn does not install or replace Python `logging` handlers, warning filters, or `sys.unraisablehook`; configure application logging independently.

### Metrics and tracing

h2corn emits logs only; metrics (for example Prometheus `/metrics`), distributed tracing (OpenTelemetry ASGI instrumentation), correlation IDs, and health routes belong in ASGI middleware or application routes.

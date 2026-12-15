---
description: Multi-worker supervision, application factories, signals, rolling reload, shutdown budget, systemd, and structured logs.
---

# Operations

The CLI and [`serve()`][h2corn.serve] run a supervised worker pool on POSIX (single in-process worker on Windows). For running inside an existing event loop, see [Embedding](embedding.md). Examples use `hello:app` from [Quickstart](../quickstart.md#run-your-first-server); all options are in [Configuration](../configuration.md#option-index).

## Configure the server

### TOML config files

```toml title="h2corn.toml"
--8<-- "h2corn.toml"
```

```bash
h2corn hello:app --config h2corn.toml
# or: H2CORN_CONFIG=h2corn.toml h2corn hello:app
```

### Worker pool and event loop

```bash
h2corn hello:app --workers 4
```

Workers share the listeners opened by the supervisor and accept connections directly.

[`--loop`](../configuration.md#option-loop) selects the Python event loop used by the application, not the Rust runtime that handles protocol framing and socket I/O. To compare `asyncio` and `uvloop`, measure with your application. See [Installing `uvloop`](../installation.md#optional-uvloop-extra).

### Application factories

Pass [`--factory`](../configuration.md#command-factory), set `H2CORN_FACTORY=true`, or use `factory=True` with [`serve()`][h2corn.serve] / [`Server`][h2corn.Server] when the target is a synchronous zero-argument constructor. h2corn invokes it once per request loop on startup and reload; acquire async resources inside the returned app's lifespan.

```python title="factory.py"
--8<-- "factory.py"
```

```bash
h2corn factory:create_app --factory
```

### Free-threaded Python

On free-threaded (no-GIL) CPython, one worker can run multiple Python event loops in parallel (`--loop-threads` composes with `--workers`; ignored on GIL builds):

```bash
h2corn hello:app --loop-threads 4
```

Requests are distributed round-robin and stay on one loop. Each loop runs its own ASGI lifespan and state dictionary. Use an [application factory](#application-factories) for loop-bound state; without `--factory`, the app object is shared across loops and lifespan side effects run once per loop. Combine with [`--runtime-threads`](../configuration.md#option-runtime_threads) to scale the Rust I/O pool. Secondary loops require the built-in `asyncio` or `uvloop` factory (rejected when embedded in an unknown custom loop).

### Slow HTTP/2 readers

`await send(...)` waits for local admission, not for the client to read the bytes. A download can therefore advance several chunks before the application sees backpressure. If the client resets the stream, stop sending and [release the download resources](#cleanup-after-a-client-disconnect). Do not retry an interrupted write.

Each connection shares a 2 MiB response credit budget. Within that budget, h2corn keeps 32 KiB available for the first 16 KiB of individual HTTP responses. A short reply can still make progress while a download is waiting for stream credit, even if the reply arrives in several ASGI body events. The allowance is shared, not a buffer allocated for every stream.

HTTP/2 WebSockets use the same connection budget. A paused stream queues its frames in order without holding the writer slots that short HTTP replies need. Tiny frames have a minimum charge to bound queue overhead. A second WebSocket still competes for ordinary credit; the short-response allowance is for HTTP bodies.

This is not a memory cap or a latency guarantee. A single ASGI body larger than the budget takes all the credit until it finishes or is discarded. Use bounded chunks for large downloads. Other stalled replies, a depleted connection window or a blocked socket can still delay a short response. Use [the response stall timeout](../configuration.md#option-timeout_h2_response_stall) to bound a flow-control stall and [the write timeout](../configuration.md#option-timeout_h2_write) for a blocked connection.

After the [WebSocket closing handshake](websockets.md#closing-handshake), the server ends the HTTP/2 stream, not the connection. A client can wait to see `END_STREAM` before sending its own. If its half is still open one second after the server flushes `END_STREAM` (or sooner with a shorter `timeout_graceful_shutdown`), h2corn cancels only that stream. Neither this timeout nor a client reset after the flush cancels application cleanup. The normal shutdown deadline still applies.

### Cleanup after a client disconnect

On HTTP/1.1 and HTTP/2, h2corn can cancel the request task **after** `receive()` returns [`http.disconnect`](../asgi.md#http-disconnects) or `send()` raises [`SendAfterCloseError`][h2corn.SendAfterCloseError]. That cancellation can interrupt an `await` even inside `finally`.

Release synchronous resources in `finally`. If a download source supports closing in a separate task, call `await close_stream(stream)` in `finally` instead of awaiting `stream.aclose()` directly:

```python
import asyncio


async def close_stream(stream):
    closing = asyncio.create_task(asyncio.wait_for(stream.aclose(), timeout=1))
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
| `SIGINT` / `SIGTERM` | Graceful shutdown: stop accepting, drain in-flight requests, run lifespan shutdown, exit. |
| `SIGHUP` | Rolling application reload: spawn each replacement, wait for lifespan and listener readiness, then retire the predecessor. |
| `SIGTTIN` | Scale up by one worker. |
| `SIGTTOU` | Scale down by one worker (minimum one). |

#### What `SIGHUP` reloads

`SIGHUP` re-imports the CLI target in each replacement worker while keeping the supervisor's inherited listeners and resolved configuration:

| State or input | `SIGHUP` behavior | Apply a change with |
| --- | --- | --- |
| Python module and application state | Re-imported in each replacement worker | `kill -HUP <supervisor-pid>` |
| TOML file ([`--config`](../configuration.md#command-config)) | Not re-read | `--check-config`, then restart supervisor |
| `H2CORN_*` environment variables | Not re-read | Restart with new environment |
| [`--env-file`](../configuration.md#command-env_file) | Not re-read | Restart supervisor |
| Bind addresses, limits, worker count | Not re-read | Restart (or `SIGTTIN`/`SIGTTOU` for worker count) |
| TLS cert, key, CA bundle, ALPN | Unchanged | See [TLS rotation and restart](tls.md#rotation-and-restart) |

### Shared ports across processes

[`--reuse-port`](../configuration.md#option-reuse_port) sets `SO_REUSEPORT` on TCP listeners so independent server processes can bind the same port during blue/green deploys. Workers of one server already share the supervisor's inherited listener without it.

### Worker recycling

```bash
h2corn hello:app --workers 4 --max-requests 50000 --max-requests-jitter 5000
```

Each worker retires after `max_requests` plus up to [`--max-requests-jitter`](../configuration.md#option-max_requests_jitter) requests so restarts stagger across the pool.

## Health and shutdown

### Health checks and crash backoff

Workers emit periodic heartbeats to the supervisor; a worker silent past [`--timeout-worker-healthcheck`](../configuration.md#option-timeout_worker_healthcheck) seconds (wedged in a blocking call or busy loop) is replaced. Set `none` to disable.

Crashed workers restart with exponential backoff, from 0.1 s up to 1 s. When three workers in a row exit without any worker becoming ready in between, and none is serving, the supervisor stops and exits non-zero.

If a running loop loses its ASGI lifespan, the worker stops accepting
connections. The supervisor replaces that worker, not the entire pool.
The [shutdown budget](#shutdown-budget) still applies to its cleanup:
continuing to send heartbeats does not extend the deadline. The server
does not replay any requests that were in progress.

### Startup failures

Readiness requires successful startup on every serving loop and native
listener readiness. A lifespan crash before that point counts as a startup
failure, even if one loop already sent `lifespan.startup.complete`.

A worker whose ASGI lifespan startup fails or exceeds [`--timeout-lifespan-startup`](../configuration.md#option-timeout_lifespan_startup) logs the reason once and exits with status 3. What the supervisor does next depends on whether the server is already serving:

| When startup fails | Result |
| --- | --- |
| Before every worker has become ready | The server stops and exits 1. Startup is not repeated, so its side effects (migrations, connections) do not repeat either. |
| Replacement during a `SIGHUP` reload or [`--max-requests`](../configuration.md#option-max_requests) recycle | The running workers keep serving and queued replacements are canceled. Send `SIGHUP` to retry. |
| Worker added by `SIGTTIN` | The increment is withdrawn and the worker count stays where it was. Send `SIGTTIN` to retry. |
| Replacement for a worker that crashed | Retried with the crash backoff above. |

### Shutdown budget

For a supervised POSIX service, set the service manager stop timeout to cover
request draining, cancellation cleanup, and primary-loop ASGI lifespan shutdown.
Requests have up to [`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown)
to finish, and any still active are canceled and get the same amount of time
to clean up. The worker then runs primary lifespan shutdown for up to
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
Connection closing shares the request drain budget. Secondary-loop lifespan
shutdown on free-threaded Python happens before the supervisor switches to the
primary lifespan deadline, so it must fit within the request and cancellation
budget rather than adding another phase.

### Closing client connections

Closing connections still count toward [`limit_connections`](../configuration.md#option-limit_connections)
while h2corn drains input. This drain does not extend an in-progress worker shutdown.

## Deployment environments

### Containers and Kubernetes

`exec` h2corn as PID 1 so it receives `SIGTERM` and reaps workers:

```dockerfile title="configuration template"
ENTRYPOINT ["/srv/app/.venv/bin/h2corn", "myapp.asgi:application", "--config", "/etc/myapp/h2corn.toml"]
```

For [`docker stop -t`](https://docs.docker.com/reference/cli/docker/container/stop/#stop-container-with-timeout--t---timeout)
and Compose [`stop_grace_period`](https://docs.docker.com/reference/compose-file/services/#stop_grace_period),
allow `2 * timeout_graceful_shutdown + timeout_lifespan_shutdown` plus margin.
For example, with 5 seconds for draining, another 5 for cancellation cleanup,
and 30 for lifespan shutdown, allow 50 seconds (including a 10-second margin).
Add these settings to the h2corn service in Compose:

```yaml title="Compose service settings (configuration)"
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

`ExecStartPre` validates TOML and TLS before startup; `ExecReload` sends `SIGHUP` (application code only). Set [`TimeoutStopSec`](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html#TimeoutStopSec=) to at least `2 * timeout_graceful_shutdown + timeout_lifespan_shutdown` plus margin; the unit below uses `100s` for the [default shutdown budget](#shutdown-budget). If the TLS key is root-only (`0600`), run the supervisor as root and drop privileges with [`--user`](../configuration.md#option-user)/[`--group`](../configuration.md#option-group) instead of setting `User=` in the unit.

```ini title="myapp.service (configuration template)"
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

The supervisor binds listeners, reads TLS PEM files (so private keys may remain `root:root` mode `0600`), sets Unix socket ownership and [`--unix-permissions`](../configuration.md#option-unix_permissions), and drops worker privileges before importing the application.

If systemd already runs h2corn with the intended privileges, [unset inherited
`user` and `group` overrides](../configuration.md#command-unset) instead of
setting them to empty values.

## Logs and metrics

### Structured logs

[`--log-format`](../configuration.md#option-log_format) `json` writes one JSON object per line to stderr for lifecycle, error, and access records. Numeric fields remain numbers; timestamps are left to the log collector.

```json title="illustrative output (values vary)"
{"level":"info","event":"listening","pid":1200,"url":"http://127.0.0.1:8000"}
{"level":"info","event":"worker_started","pid":1200,"worker_pid":1234}
{"level":"info","event":"request","pid":1234,"client":"203.0.113.7:54321","method":"GET","target":"/items?q=1","protocol":"HTTP/2","status":200,"duration_ms":0.420,"rx_bytes":0,"tx_bytes":218}
```

#### Reading records

Every record includes `level` (`info`, `warning`, or `error`), `event`, and `pid`; worker events add `worker_pid`. HTTP error statuses stay `info` access records, and ordinary client disconnects or malformed traffic do not emit `error` logs.

| Event | Key fields and meaning |
| --- | --- |
| `starting`, `listening` | Server version and bound `url`. |
| `worker_started`, `worker_stopped` | Worker spawned or reaped (not application readiness; use [`Server.wait_started()`][h2corn.Server.wait_started] or [systemd readiness](#systemd-readiness)). |
| `request` | `client`, `method`, `target` (includes query string; no headers or body), `protocol`, `status`, `duration_ms` (post-header handling), `rx_bytes`/`tx_bytes` (body payload accepted for output). |
| `websocket_closed` | Same connection/payload fields with `close_code` instead of `status`; handshake itself logs an HTTP `request` record. |
| `failed` | `subject` and `detail` for server failures. |
| `worker_failed`, `cli_error` | Uncaught failure `detail` including Python traceback and exception chain; a failed lifespan startup is a `worker_failed` record whose `detail` gives the reason. |
| `replacement_aborted`, `scale_up_withdrawn` | A [startup failure](#startup-failures) after readiness: queued replacements were canceled, or a `SIGTTIN` increment was withdrawn; `workers` is the count kept serving. |

Event names and existing field types/units remain stable within a major release; consumers should ignore newly added events or fields (see [Release policy](../about/compatibility.md#release-policy)). [`--no-access-log`](../configuration.md#option-access_log) with `--log-format json` suppresses per-request records while keeping JSON diagnostics.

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

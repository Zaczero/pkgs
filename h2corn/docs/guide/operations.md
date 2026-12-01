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

[`--loop`](../configuration.md#option-loop) (`auto`, `asyncio`, `uvloop`) selects the Python event loop (`auto` uses `uvloop` when installed; see [Installation](../installation.md#optional-uvloop-extra)). Because h2corn runs accept, framing, and socket I/O in Rust, the Python loop only schedules application callbacks — choose based on application benchmarks.

### Application factories

Pass [`--factory`](../configuration.md#command-factory) (or `factory=True` with [`serve()`][h2corn.serve] / [`Server`][h2corn.Server]) when the target is a synchronous zero-argument constructor. h2corn invokes it once per request loop on startup and reload; acquire async resources inside the returned app's lifespan.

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
| [`--env-file`](../configuration.md#command-env_file) | Not re-read (loaded once before fork) | Restart supervisor |
| Bind addresses, limits, worker count | Not re-read | Restart (or `SIGTTIN`/`SIGTTOU` for worker count) |
| TLS cert, key, CA bundle, ALPN | Not re-read (acceptor prepared once) | Rotate atomically, then restart; see [Direct TLS](tls.md#rotation-and-restart) |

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

Crashed workers restart with exponential backoff; a sustained crash loop stops the supervisor and exits non-zero.

### Shutdown budget

Shutdown runs three sequential phases: native request drain ([`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown)), cancellation cleanup (up to `timeout_graceful_shutdown` again), and lifespan shutdown ([`timeout_lifespan_shutdown`](../configuration.md#option-timeout_lifespan_shutdown)):

```text
2 * timeout_graceful_shutdown
+ timeout_lifespan_shutdown
+ margin for signal delivery and process reaping
```

At the defaults (`30s` and `30s`), worker cleanup takes up to `90s`; set the service manager stop budget to at least `100s`.

<figure markdown>

```mermaid
gantt
  accTitle: h2corn shutdown budget at the default timeouts
  accDescr: Request draining, cancellation-resistant cleanup, and lifespan shutdown each run for up to thirty seconds in sequence, totalling ninety seconds. Ten seconds of signal delivery and reaping margin bring the worker total to one hundred seconds, which is what the service manager stop budget must cover before it sends SIGKILL.
  dateFormat X
  axisFormat %M:%S
  todayMarker off
  section worker
    request drain — timeout_graceful_shutdown        :a1, 0, 30
    cancellation cleanup — timeout_graceful_shutdown :a2, 30, 60
    lifespan shutdown — timeout_lifespan_shutdown    :a3, 60, 90
  section supervisor
    signal delivery + reaping margin                 :a4, 90, 100
  section service manager
    TimeoutStopSec=100s, then SIGKILL                :crit, b1, 0, 100
```

  <figcaption>Phases run sequentially; a shorter service-manager timeout sends SIGKILL into whichever phase is still running.</figcaption>
</figure>

The supervisor kills any retiring worker that exceeds its phase deadline.

## Deployment environments

### Containers and Kubernetes

`exec` h2corn as PID 1 so it receives `SIGTERM` and reaps workers:

```dockerfile title="configuration template"
ENTRYPOINT ["/srv/app/.venv/bin/h2corn", "myapp.asgi:application", "--config", "/etc/myapp/h2corn.toml"]
```

- **Probes**: Kubernetes does not consume systemd `READY=1` or internal worker heartbeats; expose an application route (e.g. `/healthz`). Kubernetes HTTP probes speak HTTP/1.1, so `--no-http1` listeners need a TCP probe, an HTTP/1.1 proxy endpoint, or a separate listener.
- **Termination**: set `terminationGracePeriodSeconds` to cover the [shutdown budget](#shutdown-budget) plus any `preStop` hook delay.

### systemd readiness

Under `Type=notify` (`NOTIFY_SOCKET`), h2corn sends `READY=1` once every worker is accepting connections and `STOPPING=1` when shutdown begins. Notifications do not extend `TimeoutStartSec` or `TimeoutStopSec`.

#### Full systemd unit

`ExecStartPre` validates TOML and TLS before startup; `ExecReload` sends `SIGHUP` (application code only); `TimeoutStopSec` covers the default [shutdown budget](#shutdown-budget). If the TLS key is root-only (`0600`), run the supervisor as root and drop privileges with [`--user`](../configuration.md#option-user)/[`--group`](../configuration.md#option-group) instead of setting `User=` in the unit.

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

## Logs and metrics

### Structured logs

[`--log-format`](../configuration.md#option-log_format) `json` writes one JSON object per line to stderr for lifecycle, error, and access records. Numeric fields remain numbers; timestamps are left to the log collector.

```json title="illustrative output (values vary)"
{"level":"info","event":"listening","pid":1200,"url":"http://127.0.0.1:8000"}
{"level":"info","event":"worker_started","pid":1200,"worker_pid":1234}
{"level":"info","event":"request","pid":1234,"client":"203.0.113.7:54321","method":"GET","target":"/items?q=1","protocol":"HTTP/2","status":200,"duration_ms":0.420,"rx_bytes":0,"tx_bytes":218}
```

#### Reading records

Every record includes `level` (`info` or `error`), `event`, and `pid`; worker events add `worker_pid`. HTTP error statuses stay `info` access records, and ordinary client disconnects or malformed traffic do not emit `error` logs.

| Event | Key fields and meaning |
| --- | --- |
| `starting`, `listening` | Server version and bound `url`. |
| `worker_started`, `worker_stopped` | Worker spawned or reaped (not application readiness; use [`Server.wait_started()`][h2corn.Server.wait_started] or [systemd readiness](#systemd-readiness)). |
| `request` | `client`, `method`, `target` (includes query string; no headers or body), `protocol`, `status`, `duration_ms` (post-header handling), `rx_bytes`/`tx_bytes` (body payload accepted for output). |
| `websocket_closed` | Same connection/payload fields with `close_code` instead of `status`; handshake itself logs an HTTP `request` record. |
| `failed` | `subject` and `detail` for server failures. |
| `worker_failed`, `cli_error` | Uncaught failure `detail` including Python traceback and exception chain. |

Event names and existing field types/units remain stable within a major release; consumers should ignore newly added events or fields (see [Upgrading](../about/compatibility.md#upgrading)). [`--no-access-log`](../configuration.md#option-access_log) with `--log-format json` suppresses per-request records while keeping JSON diagnostics.

#### Application logging

h2corn does not install or replace Python `logging` handlers, warning filters, or `sys.unraisablehook`; configure application logging independently.

### Metrics and tracing

h2corn emits logs only; metrics (for example Prometheus `/metrics`), distributed tracing (OpenTelemetry ASGI instrumentation), correlation IDs, and health routes belong in ASGI middleware or application routes.

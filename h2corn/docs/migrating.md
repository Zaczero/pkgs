---
description: Move an ASGI application from Uvicorn, Hypercorn, or Gunicorn to h2corn, including commands, proxy trust, and timeout differences.
---

# Migrating to h2corn

h2corn uses the same `module:app` import target as other ASGI servers.
The server options, proxy trust, timeouts, and worker lifecycle need their own
configuration.

## From [Uvicorn](https://uvicorn.dev/settings/)

```bash
uvicorn myapp:app --host 127.0.0.1 --port 8000 --workers 4

h2corn myapp:app --bind 127.0.0.1:8000 --workers 4
```

Use [`--loop`](configuration.md#option-loop) to choose `asyncio` or
[`uvloop`](https://github.com/MagicStack/uvloop).
[`--reload`](configuration.md#command-reload) is a development-only watcher
and is limited to one worker.

## From [Hypercorn](https://hypercorn.readthedocs.io/en/latest/how_to_guides/configuring.html)

```bash
hypercorn myapp:app --bind 127.0.0.1:8000 --workers 4

h2corn myapp:app --bind 127.0.0.1:8000 --workers 4
```

Both serve HTTP/1.1 and HTTP/2. Map the remaining settings through the
[configuration reference](configuration.md#option-index), including the
protocols used between your clients, proxy, and application.

## From [Gunicorn](https://gunicorn.org/reference/settings/)

```bash
gunicorn myapp:app --worker-class asgi --workers 4 \
  --bind 127.0.0.1:8000

h2corn myapp:app --bind 127.0.0.1:8000 --workers 4
```

h2corn does not load Gunicorn worker classes or configuration files.
[Operations](guide/operations.md) covers its worker lifecycle, signals,
and resource limits.

## Translate common options

| Existing option | h2corn |
| --- | --- |
| Uvicorn `--host` and `--port` | Keep both or combine them as [`--bind HOST:PORT`](configuration.md#option-bind). |
| Gunicorn or Hypercorn `--bind` | [`--bind`](configuration.md#option-bind) for TCP, Unix sockets, or inherited file descriptors. |
| `--workers` on all three servers | [`--workers`](configuration.md#option-workers); multiple workers require POSIX. |
| Uvicorn `--ssl-certfile` and `--ssl-keyfile`; Gunicorn or Hypercorn `--certfile` and `--keyfile` | [`--certfile`](configuration.md#option-certfile) and [`--keyfile`](configuration.md#option-keyfile) with an unencrypted PEM key. |
| Uvicorn `--forwarded-allow-ips` | Enable [`--proxy-headers`](configuration.md#option-proxy_headers) and set [`--trusted-peers`](configuration.md#option-trusted_peers) to your proxy peers. |
| Uvicorn `--limit-concurrency` | [`--limit-concurrency`](configuration.md#option-limit_concurrency) caps ASGI tasks, not connections. Use [`--limit-connections`](configuration.md#option-limit_connections) separately to cap live connections per worker. |
| Uvicorn or Hypercorn `--root-path` | [`--root-path`](configuration.md#option-root_path). |
| Uvicorn `--factory` | [`--factory`](configuration.md#command-factory) calls the target once per application event loop. |
| `--reload` on all three servers | [`--reload`](configuration.md#command-reload) for development with one worker. |

## Check production defaults {#defaults-that-affect-migration}

- **Forwarded identity is off by default.** If your proxy uses Gunicorn's
  `X-Forwarded-Ssl` or `X-Forwarded-Protocol` HTTPS marker, configure it to send
  `X-Forwarded-Proto` for h2corn's `X-Forwarded-*` mode.
- **Idle connections stay open for 120 seconds** unless you change
  [`--timeout-keep-alive`](configuration.md#option-timeout_keep_alive).
- **The default drain is 30 seconds.** Allow time for cancellation cleanup and
  lifespan shutdown as well; see the full [shutdown budget](guide/operations.md#shutdown-budget).

For production, configure the [proxy trust and WebSocket route](guide/proxy.md)
or [direct TLS](guide/tls.md).

## Framework compatibility

Any ASGI 3 callable works (including [Django](https://www.djangoproject.com/)
`asgi:application`, [Litestar](https://litestar.dev/), and
[Quart](https://quart.palletsprojects.com/)); see [ASGI surface](asgi.md) for
extensions and server-specific behavior.

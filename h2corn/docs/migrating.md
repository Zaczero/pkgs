---
description: Move an ASGI application from Uvicorn, Hypercorn, or Gunicorn to h2corn, including commands, proxy trust, and timeout differences.
---

# Migrating to h2corn

Keep your `module:app` import target. Translate the server options and check
how h2corn handles proxy trust, timeouts, and worker shutdown.

## From [Uvicorn](https://uvicorn.dev/settings/)

```bash
uvicorn myapp:app --host 127.0.0.1 --port 8000 --workers 4

h2corn myapp:app --bind 127.0.0.1:8000 --workers 4
```

Use [`--loop`](configuration.md#option-loop) to choose `asyncio` or
[`uvloop`](https://github.com/MagicStack/uvloop).
[`--reload`](configuration.md#command-reload) is a development-only watcher
and is limited to one worker.

In Python, keep the import string from `uvicorn.run("myapp:app", port=8080)`
and put the listener in [`Config`][h2corn.Config]:

```python
from h2corn import Config, run

if __name__ == "__main__":
    run("myapp:app", Config(bind="127.0.0.1:8080"))
```

For a constructor, use `run(factory="myapp:create_app", config=cfg)` with
your `Config` instance. Keep the launcher separate from `myapp` for
[rolling code reloads](guide/operations.md#what-sighup-reloads).
If you already own the event loop, [embed `Server`](guide/embedding.md) instead.

## From [Hypercorn](https://hypercorn.readthedocs.io/en/latest/how_to_guides/configuring.html)

```bash
hypercorn myapp:app --bind 127.0.0.1:8000 --workers 4

h2corn myapp:app --bind 127.0.0.1:8000 --workers 4
```

For cleartext HTTP/2, configure your client or [reverse proxy](guide/proxy.md)
to use prior knowledge rather than an HTTP/1.1 upgrade.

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
| Uvicorn or Hypercorn `--root-path` | Use `--root-path` for the mount still present upstream and `--stripped-prefix` for the part the proxy removed. See [Mount paths](guide/proxy.md#mount-paths). |
| Uvicorn `--factory` | [`--factory`](configuration.md#command-factory) calls the target once per application event loop. |
| `--reload` on all three servers | [`--reload`](configuration.md#command-reload) for development with one worker. |

## Check production defaults {#defaults-that-affect-migration}

- **Forwarded identity is off by default.** If your proxy uses Gunicorn's
  `X-Forwarded-Ssl` or `X-Forwarded-Protocol` HTTPS marker, configure it to send
  `X-Forwarded-Proto` for h2corn's `X-Forwarded-*` mode.
- **Idle connections stay open for 120 seconds** unless you change
  [`--timeout-keep-alive`](configuration.md#option-timeout_keep_alive).
- **For uploads, check the [1 GiB request body limit](configuration.md#option-limit_request_body_size)
  and [60-second body idle timeout](configuration.md#option-timeout_request_body_idle).**
  Override either by path with [request policies](configuration.md#option-request_policies).
  [Native gRPC](guide/grpc.md) is exempt by default when enabled.
- **The default drain is 30 seconds.** Allow time for cancellation cleanup and
  lifespan shutdown as well; see the full [shutdown budget](guide/operations.md#shutdown-budget).

For production, configure the [proxy trust and WebSocket route](guide/proxy.md)
or [direct TLS](guide/tls.md).

### Long-lived connections

If an event stream relies on Uvicorn's shutdown hooks to finish, switching the
launch command alone won't notify it. Enable `--lifespan on` and use the
[drain notification](asgi.md#graceful-drain-notification) to end the stream
before the shutdown deadline. Don't wait for `lifespan.shutdown`: that comes
after draining. Test with your actual client; it may stop reading on HTTP/2
`GOAWAY` before it receives a final event.

On worker shutdown, WebSocket clients may receive `1001` (going away) instead
of `1012` (service restart). Test reconnection and resubscription for both codes.

## Framework compatibility

h2corn serves ASGI 3 apps, including [Django](https://www.djangoproject.com/)
`asgi:application`, [Litestar](https://litestar.dev/), and
[Quart](https://quart.palletsprojects.com/). See [ASGI surface](asgi.md) for
extensions and server-specific behavior.

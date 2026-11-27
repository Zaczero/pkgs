---
description: Run an ASGI application with h2corn, enable reload, and try HTTP/2.
---

# Quickstart

Run an existing ASGI app with `h2corn module:app`, or start with the
[FastAPI](https://fastapi.tiangolo.com/) example below.

## Install

Requires **CPython 3.11 or newer**. See [Installation](installation.md) and
[Python compatibility and wheels](about/compatibility.md) for optional extras
such as `h2corn[uvloop]`, runtime support, and platform details. Multiple
workers require Unix; Windows runs one worker.

=== "uv"

    ```bash
    uv add h2corn fastapi
    ```

=== "pip"

    ```bash
    pip install h2corn fastapi
    ```

With uv, prefix the commands below with `uv run`.

## Run your first server

Save as `hello.py`:

```python title="hello.py"
--8<-- "hello.py"
```

Start the development server:

```bash
h2corn hello:app
```

By default h2corn binds [`127.0.0.1:8000`](configuration.md#option-bind).
Visiting <http://127.0.0.1:8000/> returns `{"message": "hello from h2corn"}`.

Browsers use HTTP/1.1 here: they require TLS for HTTP/2.

## Try HTTP/2 {#prove-h2c-with-prior-knowledge}

An HTTP/2 client must opt into cleartext prior knowledge. Use a curl build that
lists HTTP/2 in `curl --version`:

```bash
curl --http2-prior-knowledge --fail http://127.0.0.1:8000/
```

This uses the same listener as the HTTP/1.1 request above.

## Hot reload

While iterating locally, add [`--reload`](configuration.md#command-reload) so h2corn restarts whenever
your source files change:

```bash
h2corn hello:app --reload
```

The watcher follows `*.py` by default; tune it with
[`--reload-include`](configuration.md#command-reload_include) and
[`--reload-exclude`](configuration.md#command-reload_exclude). Reload is intended for development only and
cannot be combined with multiple workers.

## Application factories

Pass [`--factory`](configuration.md#command-factory) (or `factory=True` with
[`serve`](api/server.md) / [`Server`](api/server.md)) when the target is a
synchronous zero-argument factory. h2corn calls it once per request loop on
startup and reload; acquire asynchronous resources in the returned app's
lifespan. See [Free-threaded Python](guide/operations.md#free-threaded-python)
for multi-loop factory behavior.

```python title="factory.py"
--8<-- "factory.py"
```

```bash
h2corn factory:create_app --factory
```

<span id="deploy"></span>
<span id="migrate-from-another-asgi-server"></span>
<span id="from-uvicorn"></span>
<span id="from-hypercorn"></span>
<span id="from-gunicorn"></span>
<span id="framework-boundary"></span>

## Next steps

- [Behind a proxy](guide/proxy.md#behind-a-reverse-proxy) — nginx, Caddy,
  and HAProxy recipes with TLS at the edge and a private `h2c` upstream.
- [Direct TLS](guide/tls.md#direct-tls) — terminate TLS in `h2corn` itself
  for single-server deployments.
- [Operations](guide/operations.md) — multi-worker supervisor,
  signals, rolling reload, live scaling, and recycling.
- [Migrating](migrating.md) — Uvicorn, Hypercorn, and Gunicorn commands and
  behavior differences.
- [Configuration](configuration.md#option-index) — every option, in CLI, environment,
  and TOML form.

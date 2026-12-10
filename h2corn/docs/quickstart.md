---
description: Run an ASGI application with h2corn, test cleartext HTTP/2, and enable development reload.
---

# Quickstart

After [installing h2corn](installation.md), run any ASGI 3 app with `h2corn module:app`.

## Run your first server

Install [FastAPI](https://fastapi.tiangolo.com/) for the example application:

=== "uv"

    ```bash
    uv add fastapi
    ```

=== "pip"

    ```bash
    pip install fastapi
    ```

Save `hello.py`:

```python title="hello.py"
--8<-- "hello.py"
```

Start the development server:

```bash
h2corn hello:app
```

By default h2corn binds [`127.0.0.1:8000`](configuration.md#option-bind). Visiting <http://127.0.0.1:8000/> returns `{"message":"hello from h2corn"}`.

## Try HTTP/2

Cleartext HTTP/2 (`h2c`) uses prior knowledge on the same listener:

```bash
curl --http2-prior-knowledge --fail http://127.0.0.1:8000/
```

## Hot reload

Add [`--reload`](configuration.md#command-reload) for development auto-restart on file changes (single worker only):

```bash
h2corn hello:app --reload
```

Watches `*.py` by default. The first [`--reload-include`](configuration.md#command-reload_include) replaces `*.py`, so pass `--reload-include '*.py'` as well if you still want Python files to trigger reload. The first [`--reload-exclude`](configuration.md#command-reload_exclude) replaces the default exclusions listed in the reference.

## Next steps

- [Behind a reverse proxy](guide/proxy.md) — nginx, Caddy, and HAProxy templates with TLS at the edge and private `h2c` upstream.
- [Direct TLS](guide/tls.md) — terminate TLS and mTLS in h2corn.
- [Operations](guide/operations.md) — workers, application factories, signals, rolling reload, shutdown budget, and systemd.
- [Migrating](migrating.md) — moving from Uvicorn, Hypercorn, or Gunicorn.
- [Configuration](configuration.md#option-index) — all options in CLI, environment, and TOML form.

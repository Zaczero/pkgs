---
description: Run an ASGI application with h2corn, test cleartext HTTP/2, and enable development reload.
---

# Quickstart

After [installing h2corn](installation.md), run your ASGI 3 app with
`uv run h2corn module:app` or `h2corn module:app` in an active environment.

## Run your first server

Save this [FastAPI](https://fastapi.tiangolo.com/) app as `hello.py`:

```python title="hello.py"
--8<-- "hello.py"
```

Install FastAPI and start the server from the same directory:

=== "uv"

    ```bash
    uv add fastapi
    uv run h2corn hello:app
    ```

=== "pip"

    ```bash
    pip install fastapi
    h2corn hello:app
    ```

By default h2corn binds [`127.0.0.1:8000`](configuration.md#option-bind). Visiting <http://127.0.0.1:8000/> returns `{"message":"hello from h2corn"}`.

## Try HTTP/2

Test cleartext HTTP/2 (`h2c`) on the same listener from another terminal:

```bash
curl --http2-prior-knowledge --fail http://127.0.0.1:8000/
```

## Hot reload

Stop the server with Ctrl+C and restart it with [`--reload`](configuration.md#command-reload) to watch for file changes (development only, one worker):

=== "uv"

    ```bash
    uv run h2corn hello:app --reload
    ```

=== "pip"

    ```bash
    h2corn hello:app --reload
    ```

The first [`--reload-include`](configuration.md#command-reload_include) replaces the default `*.py` pattern. To watch Python files alongside other patterns, include `--reload-include '*.py'`. The first [`--reload-exclude`](configuration.md#command-reload_exclude) replaces the default exclusions.

## Start from Python

Stop the CLI server first. Save this launcher beside `hello.py` and run
`uv run python launch.py` or `python launch.py` in an active environment:

```python title="launch.py"
from h2corn import Config, run

if __name__ == '__main__':
    run('hello:app', Config.load())
```

[`run()`][h2corn.run] blocks the main thread. Each worker imports `hello:app`.
`Config.load()` reads the TOML file named by `H2CORN_CONFIG`, if set, then
applies `H2CORN_*` server overrides. Omit the config argument to use defaults.
If you already have an event loop, [embed `Server`](guide/embedding.md) instead.

## Next steps

- [Behind a reverse proxy](guide/proxy.md) — nginx, Caddy, and HAProxy templates with TLS at the edge and private `h2c` upstream.
- [Direct TLS](guide/tls.md) — terminate TLS and mTLS in h2corn.
- [Operations](guide/operations.md) — workers, application factories, signals, rolling reload, shutdown budget, and systemd.
- [Migrating](migrating.md) — moving from Uvicorn, Hypercorn, or Gunicorn.
- [Configuration](configuration.md#option-index) — all options in CLI, environment, and TOML form.

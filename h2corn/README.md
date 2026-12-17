<p align="center">
  <img src="docs/assets/logo.svg" alt="h2corn" width="180">
</p>

<h1 align="center">h2corn</h1>

<p align="center">
  <strong>The fastest ASGI server for Python.</strong>
</p>

<p align="center">
  HTTP/2, HTTP/1.1, WebSockets, direct TLS, and gRPC. Built in Rust.
</p>

<p align="center">
<!-- benchmark:hero -->
  Up to <strong>36× the throughput</strong> of Uvicorn, Hypercorn, and Gunicorn.
<!-- /benchmark:hero -->
  <a href="https://h2corn.monicz.dev/benchmarks/">Explore the benchmarks</a>.
</p>

<p align="center">
  <a href="https://pypi.org/p/h2corn"><img src="https://shields.monicz.dev/pypi/pyversions/h2corn" alt="PyPI - Python Version"></a>
  <a href="https://liberapay.com/Zaczero/"><img src="https://shields.monicz.dev/liberapay/patrons/Zaczero?logo=liberapay&amp;label=Patrons" alt="Liberapay Patrons"></a>
  <a href="https://github.com/sponsors/Zaczero"><img src="https://shields.monicz.dev/github/sponsors/Zaczero?logo=github&amp;label=Sponsors&amp;color=%23db61a2" alt="GitHub Sponsors"></a>
</p>

<p align="center">
  <a href="https://h2corn.monicz.dev/">Documentation</a> ·
  <a href="https://h2corn.monicz.dev/installation/">Installation</a> ·
  <a href="https://h2corn.monicz.dev/quickstart/">Quickstart</a> ·
  <a href="https://h2corn.monicz.dev/guide/grpc/">gRPC and Connect</a> ·
  <a href="https://h2corn.monicz.dev/configuration/">Configuration</a> ·
  <a href="https://h2corn.monicz.dev/benchmarks/">Benchmarks</a>
</p>

---

- **HTTP/2 end to end** — cleartext `h2c` (prior knowledge) and HTTP/1.1 on the same listener, avoiding proxy-to-app protocol downgrades.
- **WebSockets** — RFC 6455 over HTTP/1.1 and RFC 8441 extended `CONNECT` over HTTP/2.
- **Direct TLS** — Rustls TLS 1.2/1.3 with ALPN and mutual TLS exposed through the ASGI TLS extension.
- **gRPC and Connect** — hosts Connect, native gRPC (`--grpc`), and gRPC-Web ASGI applications with path-scoped request policies.
- **Supervisor** — multi-worker pool on Linux and macOS (single worker on Windows), rolling `SIGHUP` reload, live scaling, recycling, health checks, and bounded graceful shutdown.

## Install

Requires CPython 3.11+ (or 3.14t+ free-threaded). See [Installation](https://h2corn.monicz.dev/installation/) and [Compatibility](https://h2corn.monicz.dev/about/compatibility/) for extras (`h2corn[uvloop]`) and wheel coverage.

In a uv project:

```bash
uv add h2corn
```

Or in an active virtual environment:

```bash
pip install h2corn
```

## Quickstart

Run your ASGI 3 app with `uv run h2corn module:app` (or `h2corn module:app` with pip). To try [FastAPI](https://fastapi.tiangolo.com/), save this as `hello.py`:

```python
# hello.py
from fastapi import FastAPI

app = FastAPI()


@app.get('/')
async def index():
    return {'message': 'hello from h2corn'}
```

With uv:

```bash
uv run --with fastapi h2corn hello:app
```

Or with pip:

```bash
pip install fastapi
h2corn hello:app
```

Visit <http://127.0.0.1:8000/> to see `{"message":"hello from h2corn"}`. Add `--reload` for local development.

Terminate TLS at a [reverse proxy](https://h2corn.monicz.dev/guide/proxy/) with a private `h2c` upstream or [directly in h2corn](https://h2corn.monicz.dev/guide/tls/). The [migration guide](https://h2corn.monicz.dev/migrating/) maps Uvicorn, Hypercorn, and Gunicorn options to h2corn.

## Benchmarks

<!-- benchmark:comparison -->
Serving the same [Starlette](https://www.starlette.io/) application on one worker, h2corn delivered **116,913 req/s**: **10×** [Gunicorn](https://gunicorn.org/), **15×** [Uvicorn](https://www.uvicorn.org/), and **36×** [Hypercorn](https://hypercorn.readthedocs.io/).
<!-- /benchmark:comparison -->

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="bench/results/plots/benchmark_http_1_get_1_worker-loopback-narrow-dark.svg">
  <source media="(max-width: 600px)" srcset="bench/results/plots/benchmark_http_1_get_1_worker-loopback-narrow.svg">
  <source media="(prefers-color-scheme: dark)" srcset="bench/results/plots/benchmark_http_1_get_1_worker-loopback-dark.svg">
  <img src="bench/results/plots/benchmark_http_1_get_1_worker-loopback.svg" alt="One-worker HTTP/1.1 text-response comparison: request rate, latency percentiles, and sampled deployment memory for h2corn, Gunicorn, Uvicorn, and Hypercorn.">
</picture>

See [Benchmarks](https://h2corn.monicz.dev/benchmarks/) for the full environment, methodology, HTTP/2, streaming, WebSockets, and gRPC comparisons.

## Support

File bugs and feature requests in the [GitHub issue tracker](https://github.com/Zaczero/pkgs/issues). [Report security issues privately](https://github.com/Zaczero/pkgs/security/advisories/new). See [Support](https://h2corn.monicz.dev/about/support/) for what to include and commercial support options.

## License

Apache-2.0 OR MIT.

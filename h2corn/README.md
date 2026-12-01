<p align="center">
  <img src="docs/assets/logo.svg" alt="h2corn" width="180">
</p>

<h1 align="center">h2corn</h1>

<p align="center">
  <strong>Rust speed. Python ASGI. HTTP/2 end to end.</strong>
</p>

<p align="center">
  An ASGI server for Python built in Rust — HTTP/2, HTTP/1.1, WebSockets, direct TLS, and gRPC.
</p>

<p align="center">
  8.6–30× the throughput of Gunicorn, Uvicorn, and Hypercorn over Unix sockets (1 worker, Starlette).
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

```bash
uv add h2corn
```

```bash
pip install h2corn
```

## Quickstart

Run any ASGI 3 callable with `h2corn module:app`, or save this [FastAPI](https://fastapi.tiangolo.com/) app (`pip install fastapi`):

```python
# hello.py
from fastapi import FastAPI

app = FastAPI()


@app.get('/')
async def index():
    return {'message': 'hello from h2corn'}
```

```bash
h2corn hello:app
```

Listens on `127.0.0.1:8000` by default; add `--reload` for local development.

For production, place h2corn behind a TLS-terminating reverse proxy over a private `h2c` upstream ([proxy recipes](https://h2corn.monicz.dev/guide/proxy/)) or [terminate TLS directly](https://h2corn.monicz.dev/guide/tls/). Moving from Uvicorn, Hypercorn, or Gunicorn? See [Migrating](https://h2corn.monicz.dev/migrating/).

## Benchmarks

In the direction-resolved one-worker HTTP/1.1 GET over Unix socket benchmark, h2corn delivered **8.6–30× the throughput** of [Gunicorn](https://gunicorn.org/), [Uvicorn](https://www.uvicorn.org/), and [Hypercorn](https://hypercorn.readthedocs.io/) (98,347 req/s median) serving the same [Starlette](https://www.starlette.io/) application on standard asyncio.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="bench/results/plots/benchmark_http_1_get_over_uds_1_worker-loopback-narrow-dark.svg">
  <source media="(max-width: 600px)" srcset="bench/results/plots/benchmark_http_1_get_over_uds_1_worker-loopback-narrow.svg">
  <source media="(prefers-color-scheme: dark)" srcset="bench/results/plots/benchmark_http_1_get_over_uds_1_worker-loopback-dark.svg">
  <img src="bench/results/plots/benchmark_http_1_get_over_uds_1_worker-loopback.svg" alt="One-worker HTTP/1.1 over Unix socket text-response comparison: request rate, latency percentiles, and sampled deployment memory for h2corn, Gunicorn, Uvicorn, and Hypercorn.">
</picture>

See [Benchmarks](https://h2corn.monicz.dev/benchmarks/) for the full environment, methodology, HTTP/2, streaming, WebSockets, and gRPC comparisons.

## Support

Report bugs and feature requests in the [GitHub issue tracker](https://github.com/Zaczero/pkgs/issues); report security issues through [GitHub private vulnerability reporting](https://github.com/Zaczero/pkgs/security/advisories/new). See [Support](https://h2corn.monicz.dev/about/support/) for what to include and commercial support options.

## License

Apache-2.0 OR MIT.

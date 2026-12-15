---
description: ASGI server for Python built in Rust for HTTP/2, HTTP/1.1, WebSockets, direct TLS, and gRPC.
hide:
  - navigation
  - toc
---

<div class="hero hero-split" markdown>
<div class="hero-copy" markdown>

<a id="http2-asgi-server-for-python"></a>
<a id="the-fastest-python-asgi-server"></a>

# The fastest ASGI server for Python

Built in Rust. Ready for HTTP/2, HTTP/1.1, WebSockets, direct TLS, and gRPC.

[Get started](installation.md){ .md-button .md-button--primary }
[User guide](guide/index.md){ .md-button }

```bash
uv add h2corn
```

</div>
<div class="hero-panel" markdown>

```python title="hello.py"
--8<--
hello.py:1:4
hello.py:6:8
--8<--
```

```bash
h2corn hello:app
curl --http2-prior-knowledge http://127.0.0.1:8000/
```

Any ASGI 3 application runs unchanged; cleartext HTTP/2 and HTTP/1.1 share the listener.

</div>
</div>

<div class="grid cards" markdown>

-   :material-flash:{ .lg .middle } **Native protocol core**

    ---

    HTTP framing, TLS, and stream multiplexing run in Rust. Connect, native
    gRPC, and gRPC-Web applications use the same ASGI boundary.

    [:octicons-arrow-right-24: ASGI surface](asgi.md) ·
    [gRPC and Connect](guide/grpc.md)

-   :material-shield-lock:{ .lg .middle } **HTTP/2 end to end**

    ---

    Use a private `h2c` upstream behind a reverse proxy or terminate TLS
    directly in h2corn. HTTP/1.1 shares the same listener by default.

    [:octicons-arrow-right-24: Behind a reverse proxy](guide/proxy.md) ·
    [Direct TLS](guide/tls.md)

-   :material-cog-sync:{ .lg .middle } **Built-in supervisor**

    ---

    Multi-worker pool on Linux and macOS with rolling `SIGHUP` reload, live
    scaling, worker recycling, heartbeats, and bounded graceful shutdown.

    [:octicons-arrow-right-24: Operations](guide/operations.md) ·
    [Configuration](configuration.md)

</div>

<div class="proof" markdown>

<!-- benchmark:comparison -->
Serving the same [Starlette](https://www.starlette.io/) application on one worker, h2corn delivered **116,913 req/s**: **10×** [Gunicorn](https://gunicorn.org/), **15×** [Uvicorn](https://www.uvicorn.org/), and **36×** [Hypercorn](https://hypercorn.readthedocs.io/).
<!-- /benchmark:comparison -->

</div>

<div class="benchmark-highlight" markdown>

<!-- benchmark:figure -->
<picture>
  <source width="494" height="798" media="(max-width: 600px)" srcset="assets/benchmarks/benchmark_http_1_get_1_worker-loopback-narrow.svg">
  <img loading="lazy" width="1005" height="536" src="assets/benchmarks/benchmark_http_1_get_1_worker-loopback.svg#only-light" alt="One-worker HTTP/1.1 text-response comparison: request rate, latency percentiles, and sampled deployment memory for four servers. Exact data and paired comparisons are on the benchmark page.">
</picture>
<picture>
  <source width="494" height="798" media="(max-width: 600px)" srcset="assets/benchmarks/benchmark_http_1_get_1_worker-loopback-narrow-dark.svg">
  <img loading="lazy" width="1005" height="536" src="assets/benchmarks/benchmark_http_1_get_1_worker-loopback-dark.svg#only-dark" alt="One-worker HTTP/1.1 text-response comparison: request rate, latency percentiles, and sampled deployment memory for four servers. Exact data and paired comparisons are on the benchmark page.">
</picture>
<!-- /benchmark:figure -->

<p class="proof-action"><a class="md-button" href="benchmarks/">See all benchmarks →</a></p>

</div>

## Start with what you need

<nav class="docs-map" aria-label="Documentation starting points">
  <a href="quickstart/">
    <strong>Quickstart</strong>
    <span>Serve your first application.</span>
    <small>Run an app, try HTTP/2, and reload on change</small>
  </a>
  <a href="migrating/">
    <strong>Migrating</strong>
    <span>Coming from Uvicorn, Hypercorn, or Gunicorn?</span>
    <small>Equivalent commands, proxy trust, and timeouts</small>
  </a>
  <a href="configuration/">
    <strong>Configuration</strong>
    <span>Look up a flag or setting.</span>
    <small>Every option in CLI, environment, and TOML form</small>
  </a>
  <a href="guide/proxy/">
    <strong>Deployment</strong>
    <span>Put h2corn in production.</span>
    <small>Reverse proxies, direct TLS, and operations</small>
  </a>
</nav>

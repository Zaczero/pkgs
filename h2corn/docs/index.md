---
description: ASGI server for Python built in Rust for HTTP/2, HTTP/1.1, WebSockets, direct TLS, and gRPC.
hide:
  - navigation
  - toc
---

<div class="hero" markdown>

<img src="assets/logo.svg" alt="h2corn" class="hero-logo">

<a id="http2-asgi-server-for-python"></a>
<a id="the-fastest-python-asgi-server"></a>

# The fastest ASGI server for Python

h2corn serves Python ASGI applications over HTTP/2 and HTTP/1.1, with WebSockets, direct TLS, and gRPC support. See [installation requirements](installation.md#requirements) for supported Python runtimes.

[Install h2corn](installation.md){ .md-button .md-button--primary }
[Quickstart](quickstart.md){ .md-button }
[User guide](guide/index.md){ .md-button }

</div>

<div class="grid cards" markdown>

-   :material-flash:{ .lg .middle } **ASGI and gRPC**

    ---

    Run your Python web app or serve Connect, native gRPC, and gRPC-Web
    endpoints through ASGI. HTTP framing, TLS, and multiplexing run in Rust.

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
    [Configuration](configuration.md) · [Support](about/support.md)

</div>

<div class="benchmark-highlight" markdown>

## Benchmarks

For an HTTP/1.1 text response from the same [Starlette](https://www.starlette.io/)
app over loopback TCP, h2corn served a median of **116,913 requests/s** with one
worker on standard `asyncio`: **10×** [Gunicorn](https://gunicorn.org/), **15×**
[Uvicorn](https://www.uvicorn.org/), and **36×** [Hypercorn](https://hypercorn.readthedocs.io/).

<picture>
  <source media="(max-width: 600px)" srcset="assets/benchmarks/benchmark_http_1_get_1_worker-loopback-narrow.svg">
  <img src="assets/benchmarks/benchmark_http_1_get_1_worker-loopback.svg#only-light" alt="One-worker HTTP/1.1 text-response comparison: request rate, latency percentiles, and sampled deployment memory for four servers. Exact data and paired comparisons are on the benchmark page.">
</picture>
<picture>
  <source media="(max-width: 600px)" srcset="assets/benchmarks/benchmark_http_1_get_1_worker-loopback-narrow-dark.svg">
  <img src="assets/benchmarks/benchmark_http_1_get_1_worker-loopback-dark.svg#only-dark" alt="One-worker HTTP/1.1 text-response comparison: request rate, latency percentiles, and sampled deployment memory for four servers. Exact data and paired comparisons are on the benchmark page.">
</picture>

[Measured environment, exact data, HTTP/2, WebSockets, and gRPC workloads](benchmarks.md).

</div>

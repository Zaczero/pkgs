---
description: ASGI server for Python built in Rust for HTTP/2, HTTP/1.1, WebSockets, direct TLS, and gRPC.
hide:
  - navigation
  - toc
---

<div class="hero" markdown>

<img src="assets/logo.svg" alt="h2corn" class="hero-logo">

# Rust speed. Python ASGI. HTTP/2 end to end.

An ASGI server for Python built in Rust — HTTP/2, HTTP/1.1, WebSockets, direct TLS, and gRPC.

**8.6–30× the throughput** of [Gunicorn](https://gunicorn.org/), [Uvicorn](https://www.uvicorn.org/), and [Hypercorn](https://hypercorn.readthedocs.io/) over Unix sockets. [Explore the benchmarks](benchmarks.md).

[Get started](installation.md){ .md-button .md-button--primary }
[User guide](guide/index.md){ .md-button }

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

<div class="benchmark-highlight" markdown>

## Benchmarks

In the direction-resolved one-worker HTTP/1.1 GET over Unix socket benchmark,
h2corn delivered **8.6–30× the throughput** of [Gunicorn](https://gunicorn.org/),
[Uvicorn](https://www.uvicorn.org/), and [Hypercorn](https://hypercorn.readthedocs.io/)
(98,347 req/s median) serving the same [Starlette](https://www.starlette.io/)
application on standard asyncio.

<picture>
  <source media="(max-width: 600px)" srcset="assets/benchmarks/benchmark_http_1_get_over_uds_1_worker-loopback-narrow.svg">
  <img src="assets/benchmarks/benchmark_http_1_get_over_uds_1_worker-loopback.svg#only-light" alt="One-worker HTTP/1.1 over Unix socket text-response comparison: request rate, latency percentiles, and sampled deployment memory for four servers. Exact data and paired comparisons are on the benchmark page.">
</picture>
<picture>
  <source media="(max-width: 600px)" srcset="assets/benchmarks/benchmark_http_1_get_over_uds_1_worker-loopback-narrow-dark.svg">
  <img src="assets/benchmarks/benchmark_http_1_get_over_uds_1_worker-loopback-dark.svg#only-dark" alt="One-worker HTTP/1.1 over Unix socket text-response comparison: request rate, latency percentiles, and sampled deployment memory for four servers. Exact data and paired comparisons are on the benchmark page.">
</picture>

[Measured environment, exact data, HTTP/2, WebSockets, and gRPC workloads](benchmarks.md).

</div>

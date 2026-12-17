---
description: Deploy an ASGI application, manage workers and shutdown, use WebSockets, or embed h2corn in an existing event loop.
---

# User guide

Reference:
[Configuration](../configuration.md), [ASGI surface](../asgi.md), and the [Python API](../api/index.md).

## Deploy an application

- [Behind a reverse proxy](proxy.md) — nginx, Caddy, and HAProxy
  recipes, forwarded identity, and WebSocket routing.
- [Direct TLS](tls.md) — certificates, client authentication, and
  HTTPS without a separate proxy.

## Run and monitor

- [Operations](operations.md) — worker pools, configuration,
  readiness, rolling reload, shutdown, and logs.
- [Troubleshooting](troubleshooting.md) — connection errors, startup failures,
  proxy identity, TLS, and reload.

## Integrate with Python

- [Embedding](embedding.md) — run a server in your event loop, await readiness,
  and control shutdown.
- [WebSockets](websockets.md) — disconnects, message limits, keep-alives, and
  HTTP/1.1 or HTTP/2 transport requirements.
- [gRPC and Connect](grpc.md) — host generated RPC applications and configure
  native gRPC admission.

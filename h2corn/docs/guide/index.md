---
description: Deploy an ASGI application, manage workers and shutdown, use WebSockets, or embed h2corn in an existing event loop.
---

# User guide

## Deploy an application

- [Behind a reverse proxy](proxy.md) — nginx, Caddy, and HAProxy
  recipes, forwarded identity, and WebSocket routing.
- [Direct TLS](tls.md) — certificates, client authentication, and
  HTTPS without a separate proxy.
- [Migrating to h2corn](../migrating.md) — commands and behavior changes from
  Uvicorn, Hypercorn, and Gunicorn.

## Run and monitor

- [Operations](operations.md) — worker pools, configuration,
  readiness, rolling reload, shutdown, and logs.
- [Troubleshooting](troubleshooting.md) — connection errors, startup failures,
  proxy identity, TLS, and reload.
- [Configuration reference](../configuration.md) — CLI flags, environment
  variables, TOML settings, and defaults.

## Integrate with Python

- [Embedding](embedding.md) — run a server in your event loop, await readiness,
  and control shutdown.
- [WebSockets](websockets.md) — application code and HTTP/1.1 or HTTP/2
  transport requirements.
- [ASGI surface](../asgi.md) — file sending, lifespan state, extensions, HTTP rules, and
  errors from `send()`.
- [gRPC and Connect](grpc.md) — host generated RPC applications and configure
  native gRPC admission.
- [Python API](../api/index.md) — [`Config`][h2corn.Config],
  [`RequestPolicy`][h2corn.RequestPolicy], [`Server`][h2corn.Server],
  [`serve()`][h2corn.serve], [`SendAfterCloseError`][h2corn.SendAfterCloseError],
  and typed ASGI messages in `h2corn.types`.

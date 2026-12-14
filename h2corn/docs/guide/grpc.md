---
description: Host Connect, native gRPC, and gRPC-Web ASGI applications on h2corn with path-scoped request policies.
---

# gRPC and Connect

h2corn serves the HTTP/2 and HTTP/1.1 transport for ASGI RPC frameworks such as [Connect Python](https://pypi.org/project/connectrpc/) (Connect, native gRPC, and gRPC-Web); the ASGI application owns service routing, codecs, and RPC status handling.

## Setup

Install `connectrpc` alongside h2corn:

=== "uv"

    ```bash
    uv add h2corn connectrpc
    ```

=== "pip"

    ```bash
    pip install h2corn connectrpc
    ```

Generate a Connect ASGI app with the [Connect Python guide](https://connectrpc.com/docs/python/getting-started/),
then serve it directly or mount it inside Starlette or FastAPI.

## Native gRPC admission

Native gRPC (`application/grpc` and `application/grpc+<subtype>`) is opt-in via [`--grpc`](../configuration.md#option-grpc) (or `Config(grpc=True)`):

```bash title="template"
h2corn myservice.asgi:app --grpc
```

When disabled, native gRPC requests receive `415 Unsupported Media Type` before ASGI dispatch even if a `RequestPolicy` matches. Connect and gRPC-Web use ordinary HTTP media types and work without `--grpc`.

`--grpc` controls protocol admission, not authentication; isolate internal RPC endpoints with a dedicated listener and network policy.

## Example service

The repository's [Notebook service](https://github.com/Zaczero/pkgs/blob/main/h2corn/examples/grpc/app.py) mounts a Connect service alongside `/healthz`, and [roundtrip.py](https://github.com/Zaczero/pkgs/blob/main/h2corn/examples/grpc/roundtrip.py) runs a native gRPC client call against an embedded server.

## HTTP/2, TLS, and proxies

Native gRPC requires HTTP/2 (`h2` over ALPN for [Direct TLS](tls.md), or cleartext `h2c` prior knowledge on a private upstream hop behind a [reverse proxy](proxy.md)).

For [Connect WebSocket streaming](https://connectrpc.com/docs/protocol/#websocket-request), the application must receive an HTTP/1.1 `Upgrade`. With direct TLS, use [`--no-h2-extended-connect`](websockets.md#keep-websockets-on-http11) and leave HTTP/1.1 enabled. This keeps HTTP/2 available for ordinary RPCs. Behind a proxy, check the browser-facing connection too: suppress the HTTP/2 advertisement there or translate extended `CONNECT` into HTTP/1.1 `Upgrade`.

## Request policies and deadlines

With `grpc=True`, unmatched native gRPC requests are exempt from global request-body size and body-idle limits, while [`timeout_h2_response_stall`](../configuration.md#option-timeout_h2_response_stall) and [`timeout_h2_write`](../configuration.md#option-timeout_h2_write) stay active.

Add [`RequestPolicy`](../api/config.md#h2corn.RequestPolicy) rules via [`request_policies`](../configuration.md#option-request_policies) to override `limit_request_body_size`, `timeout_request_body_idle`, or `timeout_h2_response_stall` per exact path or `/*` subtree (omit a limit or use `None` in Python to inherit the global `Config` value; `"none"` or `0` disables the limit or timer). Connect and gRPC-Web use global limits unless a rule matches. Note that [`timeout_request_body_idle`](../configuration.md#option-timeout_request_body_idle) bounds gaps between body frames, not total RPC duration; see [`limit_request_body_size`](../configuration.md#option-limit_request_body_size) for the global cap.

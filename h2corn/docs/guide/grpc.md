---
description: Host Connect, native gRPC, and gRPC-Web ASGI applications on h2corn with path-scoped request policies.
---

# gRPC and Connect

[Connect Python](https://pypi.org/project/connectrpc/) supports Connect, native gRPC, and gRPC-Web. h2corn handles HTTP/2 and HTTP/1.1; the ASGI application handles routing, codecs, and RPC status.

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

Enable native gRPC (`application/grpc` and `application/grpc+<subtype>`) with [`--grpc`](../configuration.md#option-grpc) or `Config(grpc=True)`:

```bash title="template"
h2corn myservice.asgi:app --grpc
```

Without `--grpc`, h2corn rejects native gRPC with `415 Unsupported Media Type` before ASGI dispatch. A matching `RequestPolicy` cannot override this. Connect and gRPC-Web work without the flag.

`--grpc` does not authenticate clients. Isolate internal RPC endpoints with a dedicated listener and network policy.

## Example service

The repository's [Notebook service](https://github.com/Zaczero/pkgs/blob/main/h2corn/examples/grpc/app.py) mounts a Connect service alongside `/healthz`, and [roundtrip.py](https://github.com/Zaczero/pkgs/blob/main/h2corn/examples/grpc/roundtrip.py) runs a native gRPC client call against an embedded server.

## HTTP/2, TLS, and proxies

Native gRPC requires HTTP/2 (`h2` over ALPN for [Direct TLS](tls.md), or cleartext `h2c` prior knowledge on a private upstream hop behind a [reverse proxy](proxy.md)).

For [Connect WebSocket streaming](https://connectrpc.com/docs/protocol/#websocket-request), the application must receive an HTTP/1.1 `Upgrade`. With direct TLS, use [`--no-h2-extended-connect`](websockets.md#keep-websockets-on-http11) and leave HTTP/1.1 enabled. This keeps HTTP/2 available for ordinary RPCs. Behind a proxy, check the browser-facing connection too: suppress the HTTP/2 advertisement there or translate extended `CONNECT` into HTTP/1.1 `Upgrade`.

## Request policies and deadlines

With `grpc=True` and no matching policy, native gRPC streams have no request body size or body idle limit. The HTTP/2 timers for [`timeout_h2_response_stall`](../configuration.md#option-timeout_h2_response_stall) and [`timeout_h2_write`](../configuration.md#option-timeout_h2_write) still apply. Connect and gRPC-Web use the global limits.

To override these defaults, add a [`RequestPolicy`](../api/config.md#h2corn.RequestPolicy) to [`request_policies`](../configuration.md#option-request_policies) for an exact path or a `/*` subtree. A rule can set [`limit_request_body_size`](../configuration.md#option-limit_request_body_size), [`timeout_request_body_idle`](../configuration.md#option-timeout_request_body_idle), and `timeout_h2_response_stall`.

**A matching rule inherits global `Config` values for omitted fields**, including fields set to `None` in Python. For native gRPC, setting only the stall timeout can therefore reintroduce both request body limits. Use `"none"` or `0` to disable a limit or timer. The body idle timeout bounds gaps between frames, not total RPC duration.

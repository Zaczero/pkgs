---
description: WebSockets over HTTP/1.1 (RFC 6455) and HTTP/2 (RFC 8441), limits, keep-alives, and proxy requirements.
---

# WebSockets

HTTP/1.1 `Upgrade` ([RFC 6455](https://datatracker.ietf.org/doc/html/rfc6455)) and HTTP/2 extended `CONNECT` ([RFC 8441](https://datatracker.ietf.org/doc/html/rfc8441)) use the same ASGI [WebSocket scope and messages](../api/websockets.md).

## Behind a TLS-terminating proxy

Configure [proxy headers and trusted peers](proxy.md#proxy-headers-and-proxy-protocol) to preserve the public scheme across a cleartext upstream hop. For either handshake, h2corn maps trusted `X-Forwarded-Proto` or `Forwarded` `proto` values as follows:

- `https` or `wss` sets `scheme="wss"` for WebSockets and `scheme="https"` for HTTP.
- `http` or `ws` sets `scheme="ws"` for WebSockets and `scheme="http"` for HTTP.

## Disconnects and `send()`

After acceptance, releasing `send` leaves `receive()` active. Releasing `receive` leaves the socket open and preserves queued replies. Once no reader or pending receive remains, h2corn discards incoming application data but still processes Ping, Pong, and Close. A slow reader instead applies backpressure.

Once the peer closes or the session ends, `send()` raises [`SendAfterCloseError`][h2corn.SendAfterCloseError] (subclass of `OSError`; see [What `send()` raises](../asgi.md#what-send-raises)). Frameworks such as [Starlette](https://www.starlette.io/) and [FastAPI](https://fastapi.tiangolo.com/) translate this into `WebSocketDisconnect`.

A pending `receive()` reports `websocket.disconnect`:

- **Local close:** after queued messages, the reader gets the application's close code and reason without waiting for a peer reply.
- **Application return:** h2corn stops accepting sends and drains queued replies. Without an explicit Close, the reader sees `1000` (normal closure). A second accept ends the session with `1011` instead.
- **HTTP denial:** a completed denial yields `1005` (no WebSocket close status). A client disconnect before the decision or between denial chunks can yield `1006` (abnormal closure). Neither code goes on the wire.

## Closing handshake

After initiating a normal close, h2corn waits briefly for the peer's Close before ending the transport. It still answers Ping, but skips in-flight data without inflating it or sending it to the application. This gives a proxy a chance to forward the final messages. Neither `await send(...)` nor a local `websocket.disconnect` proves that the client received them.

The wait is bounded by 256 KiB of input and one second, shortened by [`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown). A value of `0` skips the wait. On HTTP/1.1 the final TCP drain shares that budget. On HTTP/2 only the [WebSocket stream](operations.md#slow-http2-readers) ends. When the peer initiates Close, h2corn can reply and finish immediately.

## Limits and keep-alives

Defaults and flags live in [WebSocket configuration](../configuration.md#websocket):

- [`websocket_max_message_size`](../configuration.md#option-websocket_max_message_size) caps the reassembled message after decompression (not individual frames); set `None` / `none` to disable.
- [`websocket_per_message_deflate`](../configuration.md#option-websocket_per_message_deflate) negotiates [RFC 7692](https://datatracker.ietf.org/doc/html/rfc7692) `permessage-deflate` when offered by the client.
- [`websocket_ping_interval`](../configuration.md#option-websocket_ping_interval) and [`timeout_websocket_ping`](../configuration.md#option-timeout_websocket_ping) detect dead peers; setting `websocket_ping_interval` to `None` / `none` disables both pings and the pong timeout.

If the Pong deadline expires, h2corn aborts the WebSocket. On HTTP/2 it sends `RST_STREAM(CANCEL)` for that stream only. The local status `1006` indicates abnormal closure and is never sent in a Close frame.

On HTTP/1.1, a blocked frame write can delay the next ping. After acceptance, h2corn drops the connection if a write or flush stalls for the ping interval plus the pong timeout. Each partial write restarts the timer, so it limits stalls, not total message time. A partially written frame leaves no safe way to append a Close frame.

Setting either option to `None` disables this write limit. Timing out `send()` alone does not release the connection: queued bytes may outlive the application. HTTP/2 has separate [output and flow-control limits](operations.md#slow-http2-readers).

## Keep WebSockets on HTTP/1.1

If the application requires HTTP/1.1 `Upgrade`, keep HTTP/1.1 enabled and disable only HTTP/2 extended `CONNECT`:

```bash title="development command"
h2corn ws:app --no-h2-extended-connect
```

By default, h2corn advertises `SETTINGS_ENABLE_CONNECT_PROTOCOL` on HTTP/2. Browsers can reuse that connection for WebSockets and may not retry over HTTP/1.1 if the application rejects the handshake.

[`--no-h2-extended-connect`](../configuration.md#option-h2_extended_connect) (`Config(h2_extended_connect=False)`) omits the setting and refuses extended `CONNECT` before ASGI dispatch. Ordinary HTTP/2 requests still work. This choice applies to every route, not one WebSocket subprotocol. If a proxy terminates HTTP/2, configure that hop to omit the setting or translate the handshake to HTTP/1.1.

## HTTP/2-only deployment

```bash title="development command"
h2corn ws:app --no-http1
```

With [`--no-http1`](../configuration.md#option-http1), WebSockets require [RFC 8441](https://datatracker.ietf.org/doc/html/rfc8441) extended `CONNECT` end to end (or a proxy that translates HTTP/1.1 `Upgrade` to RFC 8441). Disabling both transports leaves an HTTP/2 server without WebSockets. Proxies that forward `Upgrade` over HTTP/1.1 (such as nginx and the split Caddy recipe) require HTTP/1 to remain enabled on h2corn; see [Behind a reverse proxy](proxy.md#behind-a-reverse-proxy).

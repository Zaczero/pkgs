---
description: WebSockets over HTTP/1.1 (RFC 6455) and HTTP/2 (RFC 8441), limits, keep-alives, and proxy requirements.
---

# WebSockets

h2corn serves WebSockets over both [RFC 6455](https://datatracker.ietf.org/doc/html/rfc6455) (HTTP/1.1 `Upgrade`) and [RFC 8441](https://datatracker.ietf.org/doc/html/rfc8441) (HTTP/2 extended `CONNECT`). Applications receive the same ASGI `websocket` scope, `receive`, and `send` interface regardless of transport; see [WebSocket scope and messages](../api/websockets.md).

## Disconnects and `send()`

After accepting, an application can use just one direction. Releasing `send` does not stop `receive()`, and releasing `receive` does not close the socket or discard replies. If no reader or pending receive remains, h2corn discards incoming application data but still processes Ping, Pong, and Close. Keeping a reader and falling behind instead applies backpressure.

Once the peer closes or the session ends, `send()` raises [`SendAfterCloseError`][h2corn.SendAfterCloseError] (subclass of `OSError`; see [What `send()` raises](../asgi.md#what-send-raises)). Frameworks such as [Starlette](https://www.starlette.io/) and [FastAPI](https://fastapi.tiangolo.com/) translate this into `WebSocketDisconnect`.

When your application closes an accepted socket, a reader waiting in `receive()` gets `websocket.disconnect` with the local close code and reason after any messages already queued. This lets a sender stop a quiet reader without waiting for a peer reply. It does not confirm delivery.

When the application returns, h2corn stops accepting new sends and drains queued replies. If there was no explicit Close, the server closes normally (`1000`). A second accept instead ends the session with `1011`. An independent pending reader observes the same code.

A completed HTTP denial ends the exchange. A waiting reader gets `websocket.disconnect` with code `1005` (no WebSocket close status). If the client disconnects while the app is deciding or waiting to send the next denial chunk, a pending `receive()` can instead report `1006` (abnormal closure). Neither code goes on the wire.

## Closing handshake

After initiating a normal close, h2corn waits briefly for the peer's Close before ending the transport. It still answers Ping, but skips in-flight data without inflating it or sending it to the application. This gives a proxy a chance to forward the final messages. Neither `await send(...)` nor a local `websocket.disconnect` proves that the client received them.

The wait is bounded by 256 KiB of input and one second, shortened by [`timeout_graceful_shutdown`](../configuration.md#option-timeout_graceful_shutdown). A value of `0` skips the wait. On HTTP/1.1 the final TCP drain shares that budget. On HTTP/2 only the [WebSocket stream](operations.md#slow-http2-readers) ends. When the peer initiates Close, h2corn can reply and finish immediately.

## Limits and keep-alives

Defaults and flags live in [WebSocket configuration](../configuration.md#websocket):

- [`websocket_max_message_size`](../configuration.md#option-websocket_max_message_size) caps the reassembled message after decompression (not individual frames); set `None` / `none` to disable.
- [`websocket_per_message_deflate`](../configuration.md#option-websocket_per_message_deflate) negotiates [RFC 7692](https://datatracker.ietf.org/doc/html/rfc7692) `permessage-deflate` when offered by the client.
- [`websocket_ping_interval`](../configuration.md#option-websocket_ping_interval) and [`timeout_websocket_ping`](../configuration.md#option-timeout_websocket_ping) detect dead peers; setting `websocket_ping_interval` to `None` / `none` disables both pings and the pong timeout.

If the Pong deadline expires, h2corn aborts the WebSocket. On HTTP/2 it sends `RST_STREAM(CANCEL)` for that stream only. The local status `1006` indicates abnormal closure and is never sent in a Close frame.

On an accepted HTTP/1.1 WebSocket, writing a frame can block the next ping. With both keep-alive settings enabled, h2corn drops the connection if a write or flush stays blocked for the ping interval plus the pong timeout. Each successful partial write starts a fresh window. A large message can take longer than one window as long as it keeps moving. If a frame is already partially written, the server cannot append a Close frame safely.

Setting either option to `None` disables this write limit. An application timeout on `send()` alone does not release the connection: the server may still have queued bytes to send after the application exits. HTTP/2 has separate [output and flow-control limits](operations.md#slow-http2-readers).

## Keep WebSockets on HTTP/1.1

If the application requires HTTP/1.1 `Upgrade`, keep HTTP/1.1 enabled and disable only HTTP/2 extended `CONNECT`:

```bash title="development command"
h2corn ws:app --no-h2-extended-connect
```

By default, h2corn advertises `SETTINGS_ENABLE_CONNECT_PROTOCOL` on HTTP/2. A browser that already loaded a page over HTTP/2 can then try a WebSocket on that connection instead of opening an HTTP/1.1 connection. Rejecting that handshake in the application need not make the browser retry.

[`--no-h2-extended-connect`](../configuration.md#option-h2_extended_connect) (`Config(h2_extended_connect=False)`) omits the setting and refuses extended `CONNECT` before ASGI dispatch. Ordinary HTTP/2 requests still work. This choice applies to every route, not one WebSocket subprotocol. If a proxy terminates HTTP/2, configure that hop to omit the setting or translate the handshake to HTTP/1.1.

## HTTP/2-only deployment

```bash title="development command"
h2corn ws:app --no-http1
```

With [`--no-http1`](../configuration.md#option-http1), WebSockets require [RFC 8441](https://datatracker.ietf.org/doc/html/rfc8441) extended `CONNECT` end to end (or a proxy that translates HTTP/1.1 `Upgrade` to RFC 8441). Disabling both transports leaves an HTTP/2 server without WebSockets. Proxies that forward `Upgrade` over HTTP/1.1 (such as nginx and the split Caddy recipe) require HTTP/1 to remain enabled on h2corn; see [Behind a reverse proxy](proxy.md#behind-a-reverse-proxy).

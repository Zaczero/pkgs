---
description: WebSocket scopes and connection, data, close, and HTTP-response messages exported by h2corn.types.
---

# WebSocket scope and messages

Use these mappings in `h2corn.types` for a WebSocket scope and the events
exchanged during its connection, data transfer, close, or HTTP response phase.
Standard [`Receive`][h2corn.types.Receive] callbacks still return only
standard ASGI events. For text represented as UTF-8 bytes, see the
[opt-in extension](../asgi.md#websocket-text-as-utf-8-bytes).

::: h2corn.types.WebSocketScope
    options:
      show_signature: false

::: h2corn.types.WebSocketConnect
    options:
      show_signature: false

::: h2corn.types.WebSocketReceiveBytes
    options:
      show_signature: false

::: h2corn.types.WebSocketReceiveText
    options:
      show_signature: false

::: h2corn.types.WebSocketUTF8
    options:
      show_signature: false

::: h2corn.types.WebSocketReceiveWithUTF8

::: h2corn.types.WebSocketDisconnect
    options:
      show_signature: false

::: h2corn.types.WebSocketAccept
    options:
      show_signature: false

::: h2corn.types.WebSocketSendBytes
    options:
      show_signature: false

::: h2corn.types.WebSocketSendText
    options:
      show_signature: false

::: h2corn.types.WebSocketClose
    options:
      show_signature: false

::: h2corn.types.WebSocketHTTPResponseStart
    options:
      show_signature: false

::: h2corn.types.WebSocketHTTPResponseBody
    options:
      show_signature: false

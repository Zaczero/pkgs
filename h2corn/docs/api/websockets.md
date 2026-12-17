---
description: WebSocket scopes and connection, data, close, and HTTP-response messages exported by h2corn.types.
---

# WebSocket scope and messages

[`Receive`][h2corn.types.Receive] returns text as `str`. To receive text as
UTF-8 bytes without switching to binary messages, use the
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

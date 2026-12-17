---
description: ASGI version, header, state, and extension types shared by h2corn scopes.
---

# Scopes and extensions

Treat each extension's parameters as read-only server metadata. Add custom
extensions under a namespaced key in the outer `scope["extensions"]` mapping,
which is local to each scope.

::: h2corn.types.ASGIVersions
    options:
      show_signature: false

::: h2corn.types.ConnectionASGIVersions
    options:
      show_signature: false

::: h2corn.types.LifespanASGIVersions
    options:
      show_signature: false

::: h2corn.types.HeaderPair
    options:
      show_signature: false

::: h2corn.types.Headers
    options:
      show_signature: false

::: h2corn.types.ScopeHeaders
    options:
      show_signature: false

::: h2corn.types.State
    options:
      show_signature: false

::: h2corn.types.Extensions
    options:
      show_signature: false

::: h2corn.types.HTTPExtensions
    options:
      show_signature: false

::: h2corn.types.WebSocketExtensions
    options:
      show_signature: false

::: h2corn.types.WebSocketUTF8Extension
    options:
      show_signature: false

::: h2corn.types.LifespanExtensions
    options:
      show_signature: false

::: h2corn.types.DrainExtension
    options:
      show_signature: false

::: h2corn.types.StaticExtension
    options:
      show_signature: false

::: h2corn.types.ExtensionParameters
    options:
      show_signature: false

::: h2corn.types.TLSExtension
    options:
      show_signature: false

## Extension mapping fields

### `HTTPExtensions["h2corn.http.bytespan"]` { #h2corn.types.HTTPExtensions.h2corn.http.bytespan }

A read-only mapping with one field: `version: Literal[1]`.
See [Sending part of a bytes object](../asgi.md#sending-part-of-a-bytes-object).

### `HTTPExtensions["http.response.pathsend"]` { #h2corn.types.HTTPExtensions.http.response.pathsend }

An [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping; see [Sending a file](../asgi.md#sending-a-file).

### `HTTPExtensions["http.response.zerocopysend"]` { #h2corn.types.HTTPExtensions.http.response.zerocopysend }

An [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping; see [Sending a file](../asgi.md#sending-a-file).

### `HTTPExtensions["http.response.trailers"]` { #h2corn.types.HTTPExtensions.http.response.trailers }

An [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping; see [ASGI extensions](../asgi.md#extensions).

### `HTTPExtensions["http.response.early_hint"]` { #h2corn.types.HTTPExtensions.http.response.early_hint }

Only on HTTP/2. When advertised, you may send one or more [`HTTPResponseEarlyHint`][h2corn.types.HTTPResponseEarlyHint]
events before `http.response.start`. Each sends a separate `103 Early Hints`;
a final response is still required. After `http.response.start`, h2corn
accepts hints until it commits the final headers, then ignores later hints.

### `HTTPExtensions["tls"]` { #h2corn.types.HTTPExtensions.tls }

A [`TLSExtension`][h2corn.types.TLSExtension] mapping for ASGI TLS 0.2
(`spec_version` omitted). Present only for direct TLS. Each scope gets its
own dict copied from the connection's template; immutable values are shared.
See [Direct TLS](../guide/tls.md#reading-the-connection-from-an-application).

### `WebSocketExtensions["websocket.http.response"]` { #h2corn.types.WebSocketExtensions.websocket.http.response }

An [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping; see [ASGI extensions](../asgi.md#extensions).

### `WebSocketExtensions["h2corn.websocket.utf8"]` { #h2corn.types.WebSocketExtensions.h2corn.websocket.utf8 }

A [`WebSocketUTF8Extension`][h2corn.types.WebSocketUTF8Extension] mapping.
Check for integer version `1` and compare the exact callback type separately
for receive and send. See [WebSocket text as UTF-8 bytes](../asgi.md#websocket-text-as-utf-8-bytes).

### `WebSocketExtensions["tls"]` { #h2corn.types.WebSocketExtensions.tls }

The same scope-local [ASGI TLS 0.2 mapping](#h2corn.types.HTTPExtensions.tls)
as for HTTP, present only for direct TLS.

### `LifespanExtensions["h2corn.drain"]` { #h2corn.types.LifespanExtensions.h2corn.drain }

A [`DrainExtension`][h2corn.types.DrainExtension] mapping; see [Graceful drain notification](../asgi.md#graceful-drain-notification).

### `LifespanExtensions["h2corn.http.static"]` { #h2corn.types.LifespanExtensions.h2corn.http.static }

A [`StaticExtension`][h2corn.types.StaticExtension] mapping; see [Constant GET responses](../asgi.md#constant-get-responses).

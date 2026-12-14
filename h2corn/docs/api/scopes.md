---
description: ASGI version, header, state, and extension types shared by h2corn scopes.
---

# Scopes and extensions

These types in `h2corn.types` describe values shared by the HTTP, WebSocket,
and lifespan scope contracts. Extension mappings are server metadata and should
be treated as read-only; the outer `scope["extensions"]` mapping remains the
per-scope place for an application's namespaced key.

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

ASGI extension keys use dotted names and map to their parameter types.

### `HTTPExtensions["h2corn.http.bytespan"]` { #h2corn.types.HTTPExtensions.h2corn.http.bytespan }

A read-only [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping with `version: 1`.
See [Sending part of a bytes object](../asgi.md#sending-part-of-a-bytes-object).

### `HTTPExtensions["http.response.pathsend"]` { #h2corn.types.HTTPExtensions.http.response.pathsend }

An [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping; see [Sending a file](../asgi.md#sending-a-file).

### `HTTPExtensions["http.response.zerocopysend"]` { #h2corn.types.HTTPExtensions.http.response.zerocopysend }

An [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping; see [Sending a file](../asgi.md#sending-a-file).

### `HTTPExtensions["http.response.trailers"]` { #h2corn.types.HTTPExtensions.http.response.trailers }

An [`ExtensionParameters`][h2corn.types.ExtensionParameters] mapping; see [ASGI extensions](../asgi.md#extensions).

### `HTTPExtensions["http.response.early_hint"]` { #h2corn.types.HTTPExtensions.http.response.early_hint }

Advertised only on HTTP/2. If this key is present, the application may send one
or more [`HTTPResponseEarlyHint`][h2corn.types.HTTPResponseEarlyHint] events
before `http.response.start`. Each sends a separate `103 Early Hints` response;
the application must still send a final response. h2corn also accepts hints
after `http.response.start` until the final headers are committed, and drops
later hints without interrupting the response.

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

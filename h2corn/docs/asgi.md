---
description: ASGI extensions, file transfers, lifespan state, disconnects, and send() errors in h2corn.
---

# ASGI surface

This [ASGI 3](https://asgi.readthedocs.io/en/latest/specs/main.html) reference
is for framework and middleware authors. If you're deploying an app, see
[Operations](guide/operations.md), [WebSockets](guide/websockets.md), or
[gRPC and Connect](guide/grpc.md).

Check `scope.get("extensions", {})` before using an extension.
For lifespan, check **after** receiving `lifespan.startup`. In the default
`auto` mode, h2corn leaves the initial probe unchanged and adds `extensions`
to the original scope as it delivers that message. A copy made earlier won't
see the addition. With [`lifespan="on"`](configuration.md#option-lifespan),
extensions are present from the start and startup must succeed.

For long-lived responses, see
[graceful drain](#graceful-drain-notification) and
[HTTP disconnects](#http-disconnects).

## Response header values

When sending ASGI events, h2corn removes leading and trailing spaces and tabs
from response header and trailer values, including WebSocket handshake headers
and early hint links. Interior spaces and tabs are preserved. Other control
bytes, such as carriage returns and line feeds, still raise `ValueError`.

If your header iterable or a pair raises an exception during iteration, it
propagates through `send()`. This includes the check for
a third item in a pair. A pair with the wrong number of items is a malformed
header, not an iteration failure.

## Extensions

| Extension | Scope | Offered when |
| --------- | ----- | ------------ |
| [`h2corn.http.bytespan`](api/scopes.md#h2corn.types.HTTPExtensions.h2corn.http.bytespan) | HTTP | Always |
| [`http.response.pathsend`](api/scopes.md#h2corn.types.HTTPExtensions.http.response.pathsend) | HTTP | Always |
| [`http.response.zerocopysend`](api/scopes.md#h2corn.types.HTTPExtensions.http.response.zerocopysend) | HTTP | Unix only |
| [`http.response.trailers`](api/scopes.md#h2corn.types.HTTPExtensions.http.response.trailers) | HTTP | The client sent `TE: trailers` |
| [`http.response.early_hint`](api/scopes.md#h2corn.types.HTTPExtensions.http.response.early_hint) | HTTP | The request is HTTP/2 |
| [`websocket.http.response`](api/scopes.md#h2corn.types.WebSocketExtensions.websocket.http.response) | WebSocket | Always |
| [`h2corn.websocket.utf8`](#websocket-text-as-utf-8-bytes) | WebSocket | Always on h2corn; check each callback before use |
| [`h2corn.drain`](api/scopes.md#h2corn.types.LifespanExtensions.h2corn.drain) | Lifespan | `auto` at startup, `on` immediately |
| [`h2corn.http.static`](#constant-get-responses) | Lifespan | `auto` at startup, `on` immediately |
| [`tls`](api/scopes.md#h2corn.types.HTTPExtensions.tls) | HTTP and WebSocket | `h2corn` terminated the TLS itself |

For `tls` connection parameters and client certificates, see
[Direct TLS](guide/tls.md#reading-the-connection-from-an-application).

## WebSocket text as UTF-8 bytes

Use `h2corn.websocket.utf8` when your application works with UTF-8 bytes but
the peer expects WebSocket **text** messages. It avoids converting the text
to or from a Python `str` at the ASGI boundary. Only WebSocket scopes
advertise it, on both HTTP/1.1 and HTTP/2.

Middleware can wrap `receive` or `send` without removing the extension.
The scope advertises dedicated native callback **types**, not replacement
callbacks. Require integer version `1` and check each callback's exact type
independently. On a mismatch, use standard ASGI for that direction. Never
unwrap middleware.

This echo app preserves text and binary messages with either callback
wrapped or the extension absent:

```python title="websocket_echo.py"
async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        raise NotImplementedError("lifespan is not supported")
    if scope["type"] == "http":
        await send({"type": "http.response.start", "status": 404})
        await send({"type": "http.response.body"})
        return

    name = "h2corn.websocket.utf8"
    cap = scope.get("extensions", {}).get(name, {})
    version = cap.get("version")
    version_ok = type(version) is int and version == 1
    read = (
        receive.utf8
        if version_ok and cap.get("receive_type") is type(receive)
        else receive
    )
    send_utf8 = version_ok and cap.get("send_type") is type(send)

    if (await read())["type"] != "websocket.connect":
        return
    await send({"type": "websocket.accept"})
    while True:
        event = await read()
        if event["type"] == "websocket.disconnect":
            return
        if event["type"] == name:
            if send_utf8:
                await send(event)
            else:
                text = event["bytes"].decode("utf-8")
                await send({"type": "websocket.send", "text": text})
        elif event["type"] == "websocket.receive":
            text = event.get("text")
            if text is None:
                await send({
                    "type": "websocket.send",
                    "bytes": event["bytes"],
                })
            else:
                await send({"type": "websocket.send", "text": text})
```

`receive.utf8()` and `receive()` read from the same stream and can be mixed.
Only text changes: `receive.utf8()` returns `{"type": "h2corn.websocket.utf8",
"bytes": ...}` instead of `websocket.receive` with `text`. Binary still arrives
as `websocket.receive` with `bytes`, and connect and disconnect are unchanged.
After `websocket.accept`, send a `h2corn.websocket.utf8` event with exact
`bytes` (not a subclass, mutable buffer, or view). Invalid UTF-8 raises
`ValueError`. This sends a text message even though the payload is `bytes`;
for binary, keep using `websocket.send` with `bytes`.

See [WebSocket scope and messages](api/websockets.md) for the public types.

## Sending part of a bytes object

After `http.response.start`, send a span instead of allocating a Python slice:

```{.python .partial}
async def send_part(scope, send, data: bytes, start: int, count: int):
    name = "h2corn.http.bytespan"
    version = scope.get("extensions", {}).get(name, {}).get("version")
    if type(version) is int and version == 1:
        await send({
            "type": name,
            "body": data,
            "offset": start,
            "count": count,
        })
    else:
        await send({
            "type": "http.response.body",
            "body": data[start:start + count],
        })
```

`body` must be immutable `bytes`, not a mutable buffer or view. `offset`
and `count` must be nonnegative integers. Unlike a Python slice, the span
must fit entirely within `body`. Set `more_body=True` to continue. For
multipart ranges, interleave spans with ordinary body events carrying
boundaries and headers.

Content length and flow control count only the selected bytes. The queue
budget counts the **entire object for each nonempty span**. Each span pins
the object until written or discarded, possibly beyond `await send()`.
Disconnect releases it; canceling a send does not retract accepted data.
For a short piece of an otherwise disposable large object, a slice may
use less memory. Spans avoid a Python copy, not necessarily a TLS or
transport copy.

Use this only when all middleware passes byte spans through. Middleware
that handles only standard body events should remove the extension from
the downstream scope. If in doubt, send ordinary body events.

## Sending a file

Both extensions bypass Python for file data. Check that the event is advertised
and your middleware supports it before sending the headers:

- `pathsend` opens a path and sends the entire file as the response body.
  Mixing it with `http.response.body` raises an error.
- `zerocopysend` sends all or part of an open file. You can repeat it and
  interleave it with `http.response.body`.

You can send a large file in one call. The worker gives other requests a
turn even if the socket stays writable.

`await send()` waits for the socket to accept the file bytes, not for the
client to read them, so you can hold a download slot around the call.
For up to 128 KiB, `zerocopysend` can return once the range is queued and
`pathsend` once the file has been read into memory. After `await send()`
returns for `pathsend`, you can delete, rename or replace the file without
changing the response.

For example, after checking `http.response.zerocopysend`:

```{.python .partial}
async def send_clip(send):
    await send({
        "type": "http.response.start",
        "status": 200,
        "headers": [],
    })
    with open("/srv/media/clip.mp4", "rb") as handle:
        await send({
            "type": "http.response.zerocopysend",
            "file": handle,
            "offset": 1024,
            "count": 4096,
        })
```

h2corn duplicates the descriptor, closes only its copy, and never moves your
file offset. If `fileno()` raises, `send()` propagates that exception.
Close your file in a `with` block or `finally` so cancellation during
`await send()` also closes it. Disconnect releases the duplicate. Keep the underlying contents stable: if a file
ends early after headers were sent, the transfer aborts rather than completing
with a shorter body.

For `zerocopysend`, `count` is an upper bound. Without `Content-Length`,
h2corn sends only the bytes available at `send()` time (none if `offset`
is past EOF). If you declare `Content-Length`, the whole body must match it,
even for a single file segment. A mismatch closes the HTTP/1.1 connection or
resets the HTTP/2 stream rather than silently changing the length. Declare
the range length when sending a `206` with `Content-Range`.

h2corn sizes ranges from the descriptor's reported size. It rejects files
whose reported size is unreliable, such as those under `/proc` and `/sys`.
Read those files in Python and send `http.response.body` instead.

On HTTP/2, a large file counts against the connection's response budget
by its rolling buffer, not its size on disk. This leaves room for short
replies on other streams. Await each send before starting the next: pending
`zerocopysend` calls already hold duplicate descriptors.

Zero-copy is best effort. TLS, Unix sockets, non-Linux platforms, and small
ranges use buffered reads with identical output. On HTTP/1.1, h2corn also
streams segments in buffered reads when mixed with other body events or followed by trailers
rather than using `sendfile`.

## Lifespan state

Store shared resources in `scope["state"]` during startup:

```{.python .partial}
async def lifespan(scope, receive, send):
    message = await receive()          # lifespan.startup
    scope["state"]["pool"] = await open_pool()
    await send({"type": "lifespan.startup.complete"})
```

Each request receives a shallow copy of `scope["state"]`: startup values are
shared, while keys added during a request stay local to that request.
If an `auto` probe abandons startup, neither its state nor its registrations
reach requests. In `auto`, read `extensions` from the original lifespan scope
**after** receiving startup. A middleware copy made before `receive()` can
miss the offers. Set `lifespan="on"` if the initial scope must include them.

After `lifespan.startup.complete`, an exception, cancellation or explicit
`lifespan.shutdown.failed` from the lifespan task stops the entire worker,
even in `auto` mode. This prevents new requests from using resources the
failed task may have closed. The worker drains active requests and shuts
down the remaining loops' lifespans. Startup-only applications can still
return cleanly without a shutdown handler.

When embedding, `Server.serve()` raises `RuntimeError` with the application
exception as its cause when one was raised. As with ordinary shutdown,
await `server.wait_closed()` before reusing the server.

## Graceful drain notification

`lifespan.shutdown` arrives **after** requests drain. To end long-running
requests when draining starts, share `h2corn.drain`'s `wait` callback via
lifespan state.
Each HTTP request ends on drain or after 20 seconds, whichever comes first.

```python title="app.py"
import asyncio


async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        await receive()  # lifespan.startup
        scope["state"]["wait_for_drain"] = (
            scope["extensions"]["h2corn.drain"]["wait"]
        )
        await send({"type": "lifespan.startup.complete"})
        await receive()  # lifespan.shutdown
        await send({"type": "lifespan.shutdown.complete"})
    elif scope["type"] == "http":
        try:
            async with asyncio.timeout(20):
                await scope["state"]["wait_for_drain"]()
        except TimeoutError:
            pass
        await send({"type": "http.response.start", "status": 204})
        await send({"type": "http.response.body"})
    else:
        await send({"type": "websocket.close"})
```

Only the lifespan scope advertises `h2corn.drain`. With `off` there is
no lifespan scope. Each event loop gets a fresh notification for each
lifespan. Call `wait()` separately for each waiter on that loop. Canceling
one wait doesn't affect others. Once notified, even later waits return
`None` immediately.

h2corn schedules notification when graceful drain starts, not when a
reload is requested. Delivery isn't guaranteed: cancellation or connection closure may come
first. Notification doesn't extend the [shutdown budget](guide/operations.md#shutdown-budget).
If you start a background listener, cancel and join it when lifespan ends.
Startup rollback, for example, can run cleanup without any drain notice.

## Constant GET responses

With `h2corn.http.static`, the **top-level** ASGI callable can offer constant
`200` responses. Registration takes effect only after successful startup.
Only offer in-memory representations that are the same for every host
and client making a matching request. A hit skips the HTTP application
entirely, including authentication, middleware, request IDs, metrics and
other hooks. Server admission limits, access logging and HTTP/2 flow
control still apply.

After receiving `lifespan.startup`, before sending `lifespan.startup.complete`:

```python
cap = scope.get("extensions", {}).get("h2corn.http.static", {})
version = cap.get("version")
if type(version) is int and version == 1 and cap.get("app_id") == id(app):
    entries = [(b"/hello", ((b"content-type", b"text/plain"),), b"hello")]
    fields = (
        (b"content-type", b"text/plain"),
        (b"vary", b"Accept-Encoding"),
    )
    advertised = cap.get("accept_encoding", ())
    if cap.get("accept_encoding_absent") is True:
        advertised = (*advertised, None)
    # Match the /data handler: prefer Brotli over gzip and serve
    # uncompressed bytes when Accept-Encoding is absent.
    for coding, body, selected in (
        (b"gzip", gzip_data, (b"gzip",)),
        (b"br", brotli_data, (b"br", b"gzip, br")),
        (None, plain_data, (b"identity", b"", None)),
    ):
        values = tuple(value for value in selected if value in advertised)
        if values:
            headers = (
                fields if coding is None
                else (*fields, (b"content-encoding", coding))
            )
            entries.append((b"/data", headers, body, values))
    await send({
        "type": "h2corn.http.static",
        "app": app,
        "entries": entries,
    })
```

**Keep the ordinary HTTP handler.** The server may stop consuming entries
early or decline any hit. For `/data`, use the same selector and response
bytes for misses, including weighted lists and entries the server skipped.

**Registration.** Send once per lifespan. Pass the top-level callable as
`app`, not its factory or an inner application. The server checks identity,
consumes the iterable during `send`, retains immutable `bytes` bodies and
snapshots paths and fields. Each loop installs its own table only after
successful startup. Restart to replace it.

**Entry format.** Each entry contains an unescaped ASCII path starting with `/`, a tuple
of up to 64 ASGI header pairs with lowercase names, and the complete `bytes`
body. Omit hop-by-hop fields, `Trailer`, `Set-Cookie`, and `Content-Range`.
For triples, the path must be unique and `Content-Encoding` must be absent.
If present, one `Content-Length` must equal the byte count in decimal.
Invalid entries raise `TypeError` or `ValueError`. The table
stops at 16,384 entries or before exceeding 128 MiB of paths, field names,
values and bodies combined.

**Encoding variants.** If the extension advertises `accept_encoding`,
you can offer preselected responses for **exact** `Accept-Encoding` field values.
Run the application's usual selector at startup for the advertised `bytes`
values. `b""` represents one present but empty field and can only select an
identity response. If `accept_encoding_absent` is `True`, also run the
selector for no field at all and use `None` for that case. `None` may select
a compressed response, including when a resource has no identity variant.
Group values selecting the same response into the fourth tuple member.

Send all entries together. Each four-item entry counts once toward the
limits, including its path, and must include `Accept-Encoding` in `Vary`.
Omit `Content-Encoding` for identity; otherwise send one coding explicitly
listed in **every** selected `bytes` value. The coding must be a nonempty
single token other than `*` or `identity`.
For each path, use either a single triple or one or more four-item entries
with nonempty, disjoint tuples of supported values. With four-item entries,
a single field must match a retained value byte for byte. An absent field
matches only a retained `None`. Repeated fields and all other misses go to
the application. An identity entry is not a default.

**Request matching.** Only exact, bodyless GETs with no query or configured
root path qualify. `Accept` can be absent, `*/*`, or a single list matching the unparameterized
`Content-Type` (including wildcards). All weights must be positive. Complex
parameters or quoted strings fall through to the app. For triples,
`Accept-Encoding` must be absent or one field exactly matching an advertised
value.

The application must return the same response regardless of browser metadata
(including `Sec-Fetch-*`, `Sec-CH-*`, priority and language), client and
proxy addresses (`Forwarded`, `Via`, `X-Forwarded-For`, `CDN-Loop`), host,
port or scheme. Conditions, ranges, HEAD, forwarded prefixes, `Origin`,
`Cookie`, `Authorization`, cache directives and unknown fields go to the
app. This includes vendor-specific forwarding and tracing fields: the
server cannot infer which of them an application uses. It does not infer
cache policy or negotiate variants.

## HTTP disconnects

HTTP/1.1 wire chunks are not ASGI message boundaries. h2corn can combine
buffered chunks, but delivers available body bytes before waiting for
the next network read. Check `more_body` rather than the size of `body`
to tell when the request ends.

After the last `http.request` event, `receive()` waits until the response
finishes or h2corn detects that the client has gone away. If the client leaves before the whole response has been written to the socket,
h2corn cancels the application task by default. If `receive()` is pending, h2corn
delivers `http.disconnect` first.

Once the final `send()` succeeds, `receive()` returns `http.disconnect`
even if the application has not read the entire request. This ends the
ASGI exchange, not necessarily the connection. It does not confirm that
the client received the bytes. Read any input you still need before
sending the final body or promised trailers.

Once h2corn has written the entire response to the socket, a disconnect
no longer cancels the application. Cleanup still counts against concurrency
and is subject to the shutdown deadline. A final `send()` may return before
the write finishes, so use `finally` for cleanup on an interrupted transfer.

On HTTP/1.1, a client that closes its sending half after the request, such as a
piped `ncat` or `nc` invocation that shuts down on input EOF, is treated as
disconnected; use `ncat --no-shutdown` for scripted probes. Pipelined bytes
belong to the next request, not to the current one. On HTTP/2, a stream reset
disconnects only that request; closing the connection disconnects all its
streams.

## Bodyless responses

On `HEAD` or `304`, `Content-Length` describes the selected representation,
not the number of bytes sent. If your application suppresses the body,
send the actual length when known or omit the field. An empty ASGI body
alone does not imply a length of zero. For `pathsend`, h2corn uses the
measured file size. If the application promised trailers on a bodyless
response, send the trailer event as usual; h2corn consumes it without
writing a trailer section.

## What `send()` raises

h2corn checks outbound fields when you call `await send(message)`. A later
failure can end the response or WebSocket session even if that `send()` succeeded.

| Exception | Raised for |
| --------- | ---------- |
| `TypeError` | A field of the wrong Python type. |
| `ValueError` | A malformed value: an unsupported message type, a missing required field, an invalid response header or trailer field, a non-final or non-three-digit status, an invalid WebSocket close value, an empty accepted subprotocol, or a `websocket.send` setting neither or both payload fields. |
| `RuntimeError` | An invalid message sequence — a body before `http.response.start`, `http.response.pathsend` mixed with a body, or trailers at the wrong point. The response driver may detect it after the message was queued, so it is not necessarily catchable around that message's `send()`. |
| [`SendAfterCloseError`][h2corn.SendAfterCloseError] (`OSError`) | `send()` called after the stream has closed, even if the message is malformed. |

An exception raised by the application itself propagates unchanged. If the
response headers are still pending, h2corn replaces the response with an
empty `500`. This includes a failure after `http.response.start` but before
the first body event, or while measuring a suppressed `HEAD` body. Once
headers are committed, a failure partway through a stream closes the HTTP/1.1
connection or resets the HTTP/2 stream instead of sending a second response.

Later failures include a WebSocket handshake timeout, compression failure, an unexpected session
event, or the application returning before completing an HTTP response. A failed handshake ends
with an HTTP error response. A failure after acceptance closes the WebSocket and may abort the
application. For example, a second `websocket.accept` causes a `1011` Close if the
transport is still writable. A peer close is delivered as `websocket.disconnect`.
`http.response.pathsend` maps a missing file to `404` and a permission failure or non-regular file
to `403`.

An unoffered subprotocol or a handshake-controlled header in `websocket.accept`
raises `ValueError` directly from that `send()`. Catch it there to retry with
a valid message, such as a subprotocol the client offered. When porting from
Uvicorn, check handlers for `RuntimeError`: h2corn uses `ValueError` for
several malformed messages that Uvicorn reports as `RuntimeError`.

## HTTP protocol rules

- **`Expect: 100-continue`**: on HTTP/1.1 and HTTP/2, h2corn sends a known rejection (for example, `413` or `503`) without first inviting an upload. For an admitted request awaiting content, it sends `100 Continue` without waiting for the application to call `receive()`. This means the server is ready for the body, **not** that the application has authorized it. A request that has already sent content may skip the interim response.
- **HTTP/1.0**: unsupported; an `HTTP/1.0` request line receives `400 Bad Request`. Translate HTTP/1.0 clients at a reverse proxy.
- **HTTP/1.1 `Host` and `CONNECT`**: every HTTP/1.1 request must carry exactly one `Host` header, including absolute-form requests and `CONNECT`. An absolute-form authority that disagrees with `Host` receives `400 Bad Request`. Valid `CONNECT` requests receive `501 Not Implemented` (HTTP/1.1 tunneling is not supported).
- **HTTP/3**: out of scope. Terminate HTTP/3 at an edge proxy and speak `h2c` over the internal upstream hop.

"""Public ASGI and configuration type definitions for `h2corn`."""

from collections.abc import (
    Awaitable,
    Callable,
    Coroutine,
    Iterable,
    Mapping,
    MutableMapping,
)
from typing import Any, Literal, NotRequired, Protocol, TypedDict

#: Client certificate verification mode for direct TLS.
ClientCertMode = Literal['none', 'optional', 'required']
#: Forwarded header field selector for `Config.forwarded_fields`.
ForwardedField = Literal[
    'for', 'proto', 'host', 'port', 'prefix', 'stripped-prefix', 'forwarded'
]
#: ASGI lifespan handling mode for `Config.lifespan`.
LifespanMode = Literal['auto', 'on', 'off']
#: Diagnostic and access-log encoding for `Config.log_format`.
LogFormat = Literal['text', 'json']
#: Python event-loop implementation selector for `Config.loop`.
LoopImpl = Literal['auto', 'asyncio', 'uvloop']
#: HAProxy PROXY protocol mode for `Config.proxy_protocol`.
ProxyProtocolMode = Literal['off', 'v1', 'v2']
#: Default `Server` response header policy for `Config.server_header`.
ServerHeaderMode = Literal['off', 'on', 'full']

#: One `(name, value)` wire header pair of lowercase ASCII name and raw value bytes.
HeaderPair = tuple[bytes, bytes]
#: Outbound header iterable accepted in `send()` messages.
Headers = Iterable[HeaderPair]
#: Inbound header list delivered in HTTP and WebSocket scopes.
ScopeHeaders = list[HeaderPair]
#: Mutable lifespan namespace shallow-copied into each request scope.
State = dict[str, Any]
# Runtime value for parameterless extensions is a shared read-only mappingproxy,
# matching the static `Mapping` contract.
#: Read-only server metadata mapping for an advertised ASGI extension.
ExtensionParameters = Mapping[str, Any]


class TLSExtension(TypedDict):
    """
    ASGI TLS extension 0.2 (`spec_version` is omitted), under
    `scope["extensions"]["tls"]`.

    Present only when h2corn terminates TLS. Each scope has its own dict,
    so edits are local even though immutable values share storage.

    `client_cert_chain` lists the peer's PEM certificates, leaf first.
    It is empty unless `client_cert_mode` requests a certificate. For a
    nonempty chain, `client_cert_name` is the RFC 4514 leaf subject.
    `client_cert_error` is always `None`: a certificate that fails verification
    fails the handshake and never reaches an application.
    """

    server_cert: str | None
    client_cert_chain: tuple[str, ...]
    client_cert_name: str | None
    client_cert_error: str | None
    tls_version: int | None
    cipher_suite: int | None


class DrainExtension(TypedDict):
    """Graceful drain notification for this event loop and lifespan.

    Await `wait()` on the owning loop. Once draining starts and the loop
    receives notice, current and future waits return `None`. Canceling one
    wait leaves others intact. Awaiting on another loop raises `RuntimeError`.
    Notification is best effort, not a shutdown barrier.
    """

    wait: Callable[[], Coroutine[Any, Any, None]]


class WebSocketUTF8Extension(TypedDict):
    """Version 1 of `h2corn.websocket.utf8`, advertised only on WebSocket scopes.

    Require `type(version) is int` and `version == 1`. Check each callback
    independently: `type(receive) is cap['receive_type']` for `receive.utf8()`
    and `type(send) is cap['send_type']` for sending UTF-8 events. If middleware
    wraps either callback, use standard ASGI for that direction.
    """

    version: Literal[1]
    receive_type: type['WebSocketReceiveWithUTF8']
    send_type: type


class StaticExtension(TypedDict):
    """Register constant GET responses only if `app_id` matches `id(app)`."""

    version: Literal[1]
    app_id: int
    accept_encoding: NotRequired[tuple[bytes, ...]]
    """Exact single Accept-Encoding field values; `b''` is a present, empty field."""
    accept_encoding_absent: NotRequired[Literal[True]]
    """A four-item entry may include `None` for requests with no Accept-Encoding field."""


#: One static GET: raw path, headers and body, optionally scoped to exact Accept-Encoding values.
StaticResponseEntry = (
    tuple[bytes, tuple[HeaderPair, ...], bytes]
    | tuple[bytes, tuple[HeaderPair, ...], bytes, tuple[bytes | None, ...]]
)


class LifespanHTTPStatic(TypedDict):
    """Register `(raw_path, headers, body)` triples for constant identity GET responses.

    A fourth item restricts the response to a nonempty tuple of advertised
    `accept_encoding` values, or `None` for absence if `accept_encoding_absent`
    is advertised. Four-item entries must vary on Accept-Encoding, and their
    tuples for the same path must be disjoint.

    Send once before startup completion, with the top-level callable as `app`.
    The application must also serve every offered response normally.
    """

    type: Literal['h2corn.http.static']
    app: object
    entries: Iterable[StaticResponseEntry]


# Functional syntax preserves the ASGI extension names verbatim; dotted keys
# cannot be declared with class-syntax TypedDict fields.
#: Extensions mapping advertised on HTTP scopes.
HTTPExtensions = TypedDict(
    'HTTPExtensions',
    {
        # A shared mappingproxy, not a mutable TypedDict.
        'h2corn.http.bytespan': NotRequired[Mapping[Literal['version'], Literal[1]]],
        'http.response.pathsend': ExtensionParameters,
        # Unix only: the descriptor handling it needs has no Windows
        # equivalent, so the key is absent there rather than advertising a
        # capability the server was not built with.
        'http.response.zerocopysend': NotRequired[ExtensionParameters],
        'http.response.trailers': NotRequired[ExtensionParameters],
        # Advertised on HTTP/2 only by h2corn policy (RFC 8297 permits
        # refraining from sending 103 over HTTP/1.1 for compatibility).
        'http.response.early_hint': NotRequired[ExtensionParameters],
        'tls': NotRequired[TLSExtension],
    },
)
#: Extensions mapping advertised on WebSocket scopes.
WebSocketExtensions = TypedDict(
    'WebSocketExtensions',
    {
        'websocket.http.response': ExtensionParameters,
        'h2corn.websocket.utf8': NotRequired[WebSocketUTF8Extension],
        'tls': NotRequired[TLSExtension],
    },
)
#: Check the lifespan scope after receiving `lifespan.startup` in `auto` mode.
LifespanExtensions = TypedDict(
    'LifespanExtensions',
    {
        'h2corn.drain': DrainExtension,
        'h2corn.http.static': NotRequired[StaticExtension],
    },
)
#: Union of [`HTTPExtensions`][h2corn.types.HTTPExtensions] and [`WebSocketExtensions`][h2corn.types.WebSocketExtensions].
Extensions = HTTPExtensions | WebSocketExtensions


class ConnectionASGIVersions(TypedDict):
    """ASGI version metadata advertised on HTTP and WebSocket scopes."""

    version: Literal['3.0']
    spec_version: Literal['2.5']


class LifespanASGIVersions(TypedDict):
    """ASGI version metadata advertised on lifespan scopes."""

    version: Literal['3.0']
    spec_version: Literal['2.0']


#: Union of [`ConnectionASGIVersions`][h2corn.types.ConnectionASGIVersions] and [`LifespanASGIVersions`][h2corn.types.LifespanASGIVersions].
ASGIVersions = ConnectionASGIVersions | LifespanASGIVersions


class HTTPScope(TypedDict):
    """[`Scope`][h2corn.types.Scope]: One HTTP request, not the entire connection."""

    type: Literal['http']
    asgi: ConnectionASGIVersions
    http_version: Literal['1.1', '2']
    method: str
    scheme: Literal['http', 'https']
    path: str
    raw_path: bytes
    query_string: bytes
    root_path: NotRequired[str]
    headers: ScopeHeaders
    client: NotRequired[tuple[str, int]]
    server: tuple[str, int | None]
    state: NotRequired[State]
    extensions: HTTPExtensions


class WebSocketScope(TypedDict):
    """[`Scope`][h2corn.types.Scope]: One WebSocket session, from handshake through disconnect."""

    type: Literal['websocket']
    asgi: ConnectionASGIVersions
    http_version: Literal['1.1', '2']
    scheme: Literal['ws', 'wss']
    path: str
    raw_path: bytes
    query_string: bytes
    root_path: NotRequired[str]
    headers: ScopeHeaders
    client: NotRequired[tuple[str, int]]
    server: tuple[str, int | None]
    subprotocols: list[str]
    state: NotRequired[State]
    extensions: WebSocketExtensions


class LifespanScope(TypedDict):
    """[`Scope`][h2corn.types.Scope]: Startup, shared state, and shutdown for one event loop."""

    type: Literal['lifespan']
    asgi: LifespanASGIVersions
    state: State
    extensions: NotRequired[LifespanExtensions]


#: A request scope, one of [`HTTPScope`][h2corn.types.HTTPScope],
#: [`WebSocketScope`][h2corn.types.WebSocketScope], or
#: [`LifespanScope`][h2corn.types.LifespanScope].
Scope = HTTPScope | WebSocketScope | LifespanScope


class HTTPRequest(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: One request body chunk. A missing or false `more_body` marks the last chunk."""

    type: Literal['http.request']
    body: NotRequired[bytes]
    more_body: NotRequired[bool]


class HTTPDisconnect(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: The client disconnected or the response ended. This does not confirm delivery."""

    type: Literal['http.disconnect']


class WebSocketConnect(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: Handshake request. Accept, close, or send an HTTP denial."""

    type: Literal['websocket.connect']


class WebSocketReceiveBytes(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: Incoming binary message with `text` absent or `None`."""

    type: Literal['websocket.receive']
    bytes: bytes
    text: NotRequired[None]


class WebSocketReceiveText(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: Incoming text message with `bytes` absent or `None`."""

    type: Literal['websocket.receive']
    text: str
    bytes: NotRequired[None]


class WebSocketDisconnect(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: End of the session, with a close code and optional reason."""

    type: Literal['websocket.disconnect']
    code: int
    reason: NotRequired[str]


class WebSocketUTF8(TypedDict):
    """A WebSocket text message as validated UTF-8 bytes, not a binary message.

    Returned by `receive.utf8()` for incoming text. Pass it to a compatible
    v1 `send` callback after acceptance to send the same text message.
    Sending requires exact `bytes`: subclasses and other buffers raise
    `TypeError`, and invalid UTF-8 raises `ValueError`.
    """

    type: Literal['h2corn.websocket.utf8']
    bytes: bytes


class WebSocketReceiveWithUTF8(Protocol):
    """Receive callback supporting both standard ASGI and UTF-8 text as bytes.

    Both calls consume the same event stream. Only `utf8()` changes the
    representation of text; binary, connect, and disconnect are unchanged.
    """

    def __call__(
        self,
    ) -> Awaitable[
        WebSocketConnect
        | WebSocketReceiveBytes
        | WebSocketReceiveText
        | WebSocketDisconnect
    ]: ...

    def utf8(
        self,
    ) -> Awaitable[
        WebSocketConnect | WebSocketReceiveBytes | WebSocketUTF8 | WebSocketDisconnect
    ]:
        """Receive the next event, returning text as a UTF-8 bytes event."""
        ...


class LifespanStartup(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: Initialize resources for this event loop before accepting requests."""

    type: Literal['lifespan.startup']


class LifespanShutdown(TypedDict):
    """[`ReceiveMessage`][h2corn.types.ReceiveMessage]: Release resources after request draining."""

    type: Literal['lifespan.shutdown']


#: Incoming HTTP, WebSocket, or lifespan ASGI message; see [`Message`][h2corn.types.Message].
ReceiveMessage = (
    HTTPRequest
    | HTTPDisconnect
    | WebSocketConnect
    | WebSocketReceiveBytes
    | WebSocketReceiveText
    | WebSocketDisconnect
    | LifespanStartup
    | LifespanShutdown
)


class HTTPResponseStart(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Status and headers. Set `trailers=True` to send trailers after the body."""

    type: Literal['http.response.start']
    status: int
    headers: NotRequired[Headers]
    trailers: NotRequired[bool]


class HTTPResponseBody(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Send a body chunk. Set `more_body=True` unless this is the last chunk."""

    type: Literal['http.response.body']
    body: NotRequired[bytes]
    more_body: NotRequired[bool]


class HTTPResponseByteSpan(TypedDict):
    """One body segment backed by immutable bytes (`h2corn.http.bytespan` v1).

    Send exactly `count` bytes starting at `offset`. Each nonempty span
    retains the entire `bytes` object and counts its full size against the
    queue budget.
    Set `more_body` for another segment, file or ordinary body event.
    """

    type: Literal['h2corn.http.bytespan']
    body: bytes
    offset: int
    count: int
    more_body: NotRequired[bool]


class HTTPResponseTrailers(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Send the promised trailers after the final body chunk."""

    type: Literal['http.response.trailers']
    headers: Headers
    more_trailers: NotRequired[bool]


class SupportsFileno(Protocol):
    """An object whose `fileno()` must refer to a readable regular file at runtime."""

    def fileno(self) -> int: ...


class HTTPResponsePathsend(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Send the entire file as the response body. Do not mix with body chunks."""

    type: Literal['http.response.pathsend']
    path: str


class HTTPResponseZeroCopySend(TypedDict):
    """A response body segment in [`SendMessage`][h2corn.types.SendMessage], read straight from an open file.

    After `http.response.start`, interleave file segments with ordinary
    `http.response.body` chunks. Set `more_body=True` to continue. By default,
    `offset` is the descriptor's current position and `count` covers the rest
    of the file.

    h2corn duplicates the descriptor and closes only its copy. You can close
    yours as soon as `send()` returns.
    """

    type: Literal['http.response.zerocopysend']
    file: SupportsFileno
    offset: NotRequired[int]
    count: NotRequired[int]
    more_body: NotRequired[bool]


class HTTPResponseEarlyHint(TypedDict):
    """An RFC 8297 `103 Early Hints` interim response in [`SendMessage`][h2corn.types.SendMessage].

    Send one or more before `http.response.start`. h2corn also accepts hints
    after start while the final headers are not yet committed; later hints are
    ignored. Each value becomes one `link` field, preserving order and
    duplicates. Offered only on HTTP/2 — check `scope["extensions"]`.
    """

    type: Literal['http.response.early_hint']
    links: Iterable[bytes]


class WebSocketAccept(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Complete the handshake. Any selected subprotocol must come from the client's offer."""

    type: Literal['websocket.accept']
    subprotocol: NotRequired[str | None]
    headers: NotRequired[Headers]


class WebSocketSendBytes(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Outgoing binary message with `text` absent or `None`."""

    type: Literal['websocket.send']
    bytes: bytes
    text: NotRequired[None]


class WebSocketSendText(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Outgoing text message with `bytes` absent or `None`."""

    type: Literal['websocket.send']
    text: str
    bytes: NotRequired[None]


class WebSocketClose(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Reject a pending handshake or close an accepted session."""

    type: Literal['websocket.close']
    code: NotRequired[int]
    reason: NotRequired[str | None]


class WebSocketHTTPResponseStart(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Start an HTTP denial instead of accepting the WebSocket."""

    type: Literal['websocket.http.response.start']
    status: int
    headers: NotRequired[Headers]


class WebSocketHTTPResponseBody(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Send an HTTP denial body chunk. Set `more_body=True` if more follow."""

    type: Literal['websocket.http.response.body']
    body: NotRequired[bytes]
    more_body: NotRequired[bool]


class LifespanStartupComplete(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Signal that this event loop is ready for requests."""

    type: Literal['lifespan.startup.complete']


class LifespanStartupFailed(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Abort startup with an optional diagnostic."""

    type: Literal['lifespan.startup.failed']
    message: NotRequired[str]


class LifespanShutdownComplete(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Signal that cleanup on this event loop has finished."""

    type: Literal['lifespan.shutdown.complete']


class LifespanShutdownFailed(TypedDict):
    """[`SendMessage`][h2corn.types.SendMessage]: Report a shutdown failure with an optional diagnostic."""

    type: Literal['lifespan.shutdown.failed']
    message: NotRequired[str]


#: Outgoing HTTP, WebSocket, or lifespan ASGI message; see [`Message`][h2corn.types.Message].
SendMessage = (
    HTTPResponseStart
    | HTTPResponseBody
    | HTTPResponseByteSpan
    | HTTPResponseTrailers
    | HTTPResponsePathsend
    | HTTPResponseZeroCopySend
    | HTTPResponseEarlyHint
    | WebSocketAccept
    | WebSocketSendBytes
    | WebSocketSendText
    | WebSocketUTF8
    | WebSocketClose
    | WebSocketHTTPResponseStart
    | WebSocketHTTPResponseBody
    | LifespanStartupComplete
    | LifespanHTTPStatic
    | LifespanStartupFailed
    | LifespanShutdownComplete
    | LifespanShutdownFailed
)
#: Any incoming or outgoing ASGI message:
#: [`ReceiveMessage`][h2corn.types.ReceiveMessage] or
#: [`SendMessage`][h2corn.types.SendMessage].
Message = ReceiveMessage | SendMessage
#: Asynchronous callable returning the next [`ReceiveMessage`][h2corn.types.ReceiveMessage].
Receive = Callable[[], Awaitable[ReceiveMessage]]
#: Asynchronous callable delivering a [`SendMessage`][h2corn.types.SendMessage].
Send = Callable[[SendMessage], Awaitable[None]]
#: Strictly typed ASGI 3 application callable.
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]

# Third-party frameworks intentionally annotate their ASGI boundary more
# broadly than the wire contract. Keep this compatibility alias alongside the
# precise `ASGIApp` so both framework instances and fully typed applications
# remain first-class inputs to h2corn.
#: Broadly typed ASGI 3 callable matching third-party framework signatures.
FrameworkASGIApp = Callable[
    [
        MutableMapping[str, Any],
        Callable[[], Awaitable[MutableMapping[str, Any]]],
        Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ],
    Awaitable[None],
]
#: Any ASGI 3 application accepted by [`run`][h2corn.run] and [`Server`][h2corn.Server].
Application = ASGIApp | FrameworkASGIApp
#: Synchronous zero-argument constructor passed as `factory=`. Called once
#: on each running request loop per generation; async resources belong in lifespan.
ApplicationFactory = Callable[[], Application]

__all__ = (
    'ASGIApp',
    'ASGIVersions',
    'Application',
    'ApplicationFactory',
    'ClientCertMode',
    'ConnectionASGIVersions',
    'DrainExtension',
    'ExtensionParameters',
    'Extensions',
    'ForwardedField',
    'FrameworkASGIApp',
    'HTTPDisconnect',
    'HTTPExtensions',
    'HTTPRequest',
    'HTTPResponseBody',
    'HTTPResponseByteSpan',
    'HTTPResponseEarlyHint',
    'HTTPResponsePathsend',
    'HTTPResponseStart',
    'HTTPResponseTrailers',
    'HTTPResponseZeroCopySend',
    'HTTPScope',
    'HeaderPair',
    'Headers',
    'LifespanASGIVersions',
    'LifespanExtensions',
    'LifespanHTTPStatic',
    'LifespanMode',
    'LifespanScope',
    'LifespanShutdown',
    'LifespanShutdownComplete',
    'LifespanShutdownFailed',
    'LifespanStartup',
    'LifespanStartupComplete',
    'LifespanStartupFailed',
    'LogFormat',
    'LoopImpl',
    'Message',
    'ProxyProtocolMode',
    'Receive',
    'ReceiveMessage',
    'Scope',
    'ScopeHeaders',
    'Send',
    'SendMessage',
    'ServerHeaderMode',
    'State',
    'StaticExtension',
    'StaticResponseEntry',
    'SupportsFileno',
    'TLSExtension',
    'WebSocketAccept',
    'WebSocketClose',
    'WebSocketConnect',
    'WebSocketDisconnect',
    'WebSocketExtensions',
    'WebSocketHTTPResponseBody',
    'WebSocketHTTPResponseStart',
    'WebSocketReceiveBytes',
    'WebSocketReceiveText',
    'WebSocketReceiveWithUTF8',
    'WebSocketScope',
    'WebSocketSendBytes',
    'WebSocketSendText',
    'WebSocketUTF8',
    'WebSocketUTF8Extension',
)

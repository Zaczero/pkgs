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
ForwardedField = Literal['for', 'proto', 'host', 'port', 'prefix', 'forwarded']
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

    Present only on connections h2corn terminated itself; a connection
    arriving through a TLS-terminating proxy has no `tls` key at all.
    Each scope has its own dict; its immutable values are shared on the
    connection. Edits to the dict do not affect other scopes.

    `client_cert_chain` holds the certificates the peer presented, in PEM,
    leaf first — empty unless `client_cert_mode` asked for one. When the chain is
    nonempty, `client_cert_name` is the leaf subject as an RFC 4514 string.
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

    Call `wait()` on the owning loop and await the result. It returns `None`
    once notified, including for later calls. Canceling one wait leaves the
    others intact. Awaiting on a different loop raises `RuntimeError`.
    Notification is best effort, not a shutdown barrier.
    """

    wait: Callable[[], Coroutine[Any, Any, None]]


class WebSocketUTF8Extension(TypedDict):
    """Version 1 of `h2corn.websocket.utf8`, advertised only on WebSocket scopes.

    Check that `version` is an int with value 1, then compare the exact type
    of the callback you received to the dedicated type for that direction.
    For example, use `type(receive) is cap['receive_type']` before calling
    `receive.utf8()`. If middleware replaced that callback, use it normally
    instead; this metadata does not expose a way around middleware.
    """

    version: Literal[1]
    receive_type: type['WebSocketReceiveWithUTF8']
    send_type: type


class StaticExtension(TypedDict):
    """Registration capability. Compare `app_id` to `id(app)` before sending."""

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
    """Offer (raw path, header tuple, body) triples for constant identity GETs.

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
        'h2corn.http.bytespan': NotRequired[ExtensionParameters],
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
#: Extensions advertised on the lifespan scope with `lifespan="on"`.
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
    """An HTTP request scope in [`Scope`][h2corn.types.Scope]."""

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
    """A WebSocket scope in [`Scope`][h2corn.types.Scope]."""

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
    """A lifespan scope in [`Scope`][h2corn.types.Scope]."""

    type: Literal['lifespan']
    asgi: LifespanASGIVersions
    state: State
    extensions: NotRequired[LifespanExtensions]


#: A request scope, one of [`HTTPScope`][h2corn.types.HTTPScope],
#: [`WebSocketScope`][h2corn.types.WebSocketScope], or
#: [`LifespanScope`][h2corn.types.LifespanScope].
Scope = HTTPScope | WebSocketScope | LifespanScope


class HTTPRequest(TypedDict):
    """An HTTP request event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

    type: Literal['http.request']
    body: NotRequired[bytes]
    more_body: NotRequired[bool]


class HTTPDisconnect(TypedDict):
    """An HTTP disconnect event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

    type: Literal['http.disconnect']


class WebSocketConnect(TypedDict):
    """A WebSocket connect event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

    type: Literal['websocket.connect']


class WebSocketReceiveBytes(TypedDict):
    """A binary WebSocket event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

    type: Literal['websocket.receive']
    bytes: bytes
    text: NotRequired[None]


class WebSocketReceiveText(TypedDict):
    """A text WebSocket event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

    type: Literal['websocket.receive']
    text: str
    bytes: NotRequired[None]


class WebSocketDisconnect(TypedDict):
    """A WebSocket disconnect event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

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
    """A lifespan startup event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

    type: Literal['lifespan.startup']


class LifespanShutdown(TypedDict):
    """A lifespan shutdown event in [`ReceiveMessage`][h2corn.types.ReceiveMessage]."""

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
    """An HTTP response-start event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['http.response.start']
    status: int
    headers: NotRequired[Headers]
    trailers: NotRequired[bool]


class HTTPResponseBody(TypedDict):
    """An HTTP response-body event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['http.response.body']
    body: NotRequired[bytes]
    more_body: NotRequired[bool]


class HTTPResponseByteSpan(TypedDict):
    """One body segment backed by immutable bytes (`h2corn.http.bytespan` v1).

    Send exactly `count` bytes starting at `offset`. The whole owner is
    retained and charged against the queue budget, even for a short segment.
    Set `more_body` for another segment, file or ordinary body event.
    """

    type: Literal['h2corn.http.bytespan']
    body: bytes
    offset: int
    count: int
    more_body: NotRequired[bool]


class HTTPResponseTrailers(TypedDict):
    """An HTTP response-trailers event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['http.response.trailers']
    headers: Headers
    more_trailers: NotRequired[bool]


class SupportsFileno(Protocol):
    """Structural protocol for file-descriptor objects.

    At runtime, the descriptor must name a readable regular file.
    """

    def fileno(self) -> int: ...


class HTTPResponsePathsend(TypedDict):
    """An HTTP path-send event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['http.response.pathsend']
    path: str


class HTTPResponseZeroCopySend(TypedDict):
    """A response body segment in [`SendMessage`][h2corn.types.SendMessage], read straight from an open file.

    Sent after `http.response.start`, as many times as wanted, and freely
    interleaved with `http.response.body`. `offset` defaults to the
    descriptor's current position and `count` to the rest of the file.

    The descriptor stays yours: this server duplicates it and closes only the
    duplicate, so closing it as soon as `send()` returns is safe.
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
    """A WebSocket accept event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['websocket.accept']
    subprotocol: NotRequired[str | None]
    headers: NotRequired[Headers]


class WebSocketSendBytes(TypedDict):
    """A binary WebSocket event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['websocket.send']
    bytes: bytes
    text: NotRequired[None]


class WebSocketSendText(TypedDict):
    """A text WebSocket event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['websocket.send']
    text: str
    bytes: NotRequired[None]


class WebSocketClose(TypedDict):
    """A WebSocket close event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['websocket.close']
    code: NotRequired[int]
    reason: NotRequired[str | None]


class WebSocketHTTPResponseStart(TypedDict):
    """A WebSocket HTTP response-start event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['websocket.http.response.start']
    status: int
    headers: NotRequired[Headers]


class WebSocketHTTPResponseBody(TypedDict):
    """A WebSocket HTTP response-body event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['websocket.http.response.body']
    body: NotRequired[bytes]
    more_body: NotRequired[bool]


class LifespanStartupComplete(TypedDict):
    """A lifespan startup-complete event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['lifespan.startup.complete']


class LifespanStartupFailed(TypedDict):
    """A lifespan startup-failed event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['lifespan.startup.failed']
    message: NotRequired[str]


class LifespanShutdownComplete(TypedDict):
    """A lifespan shutdown-complete event in [`SendMessage`][h2corn.types.SendMessage]."""

    type: Literal['lifespan.shutdown.complete']


class LifespanShutdownFailed(TypedDict):
    """A lifespan shutdown-failed event in [`SendMessage`][h2corn.types.SendMessage]."""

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
#: Any ASGI 3 application accepted by [`serve`][h2corn.serve] and [`Server`][h2corn.Server].
Application = ASGIApp | FrameworkASGIApp
#: Synchronous zero-argument constructor used with `factory=True`. Called once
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

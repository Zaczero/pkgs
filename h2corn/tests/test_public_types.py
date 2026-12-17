import asyncio
import subprocess
import sys
from collections.abc import Coroutine, Iterable
from typing import Literal, assert_type, cast, get_args, get_origin, get_type_hints

import h2corn
import pytest
from fastapi import FastAPI
from h2corn import Config, RequestPolicy, SendAfterCloseError, Server, run
from h2corn.types import (
    Application,
    ApplicationFactory,
    ASGIApp,
    ClientCertMode,
    DrainExtension,
    ExtensionParameters,
    ForwardedField,
    FrameworkASGIApp,
    HeaderPair,
    Headers,
    HTTPExtensions,
    HTTPRequest,
    HTTPResponseBody,
    HTTPResponseStart,
    HTTPScope,
    LifespanExtensions,
    LifespanMode,
    LifespanScope,
    Receive,
    ReceiveMessage,
    Scope,
    ScopeHeaders,
    Send,
    SendMessage,
    StaticResponseEntry,
    SupportsFileno,
    TLSExtension,
    WebSocketClose,
    WebSocketConnect,
    WebSocketDisconnect,
    WebSocketExtensions,
    WebSocketReceiveBytes,
    WebSocketReceiveText,
    WebSocketReceiveWithUTF8,
    WebSocketScope,
    WebSocketUTF8,
    WebSocketUTF8Extension,
)

from tests._support import (
    h2_request,
    http1_request,
    running_server,
    server_port,
)


def test_public_types_live_in_submodule_and_root_is_clean() -> None:
    subprocess.run(
        [
            sys.executable,
            '-c',
            """
import sys

import h2corn

assert h2corn.__all__ == (
    'Config',
    'RequestPolicy',
    'SendAfterCloseError',
    'Server',
    'run',
)
assert 'h2corn._server' not in sys.modules
assert 'h2corn._lib' not in sys.modules
assert not hasattr(h2corn, 'HTTPRequest')

import h2corn.types as types_module

assert 'HTTPRequest' in types_module.__all__
assert 'HeaderPair' in types_module.__all__
assert 'SupportsFileno' in types_module.__all__
assert 'ForwardedField' in types_module.__all__
assert 'ClientCertMode' in types_module.__all__
assert issubclass(h2corn.SendAfterCloseError, OSError)
""",
        ],
        check=True,
    )


async def _typed_app(scope: Scope, receive: Receive, send: Send) -> None:
    _ = scope, receive, send


def _factory_entrypoint_types(
    precise: ApplicationFactory,
    framework: type[FastAPI],
    config: Config,
) -> None:
    assert_type(Server(_typed_app, config), Server)
    assert_type(Server(factory=precise), Server)
    assert_type(Server(factory=framework, config=config), Server)
    assert_type(run(_typed_app, config), None)
    assert_type(run('shop:app', config), None)
    assert_type(run(factory=precise), None)
    assert_type(run(factory=framework, config=config), None)
    assert_type(run(factory='shop:build', config=config), None)
    h2corn.rnu(_typed_app, config)  # pyright: ignore[reportAttributeAccessIssue] - lazy exports must not admit unknown names.


def test_public_launch_hints_resolve_at_runtime() -> None:
    assert get_type_hints(Server.wait_closed)['return'] == Coroutine[None, None, None]
    for fn in (run, Server.__init__):
        annotations = get_type_hints(fn)
        assert annotations['config'] == Config | None
        assert annotations['return'] is type(None)


def _config_converter_input_types() -> None:
    cfg = Config(
        bind='127.0.0.1:8000',
        certfile='server.pem',
        keyfile='server.key',
        cafile='ca.pem',
        client_cert_mode='optional',
        pidfile='h2corn.pid',
        trusted_peers='127.0.0.1',
        forwarded_fields=('for', 'proto'),
        response_headers='x-demo: 1',
        timeout_keep_alive=10,
        limit_request_body_size=None,
    )
    assert_type(cfg.forwarded_fields, tuple[ForwardedField, ...])
    assert_type(cfg.client_cert_mode, ClientCertMode)
    _ = (HeaderPair, SupportsFileno, SendAfterCloseError)


def _scope_type_is_discriminated(scope: Scope) -> None:
    match scope['type']:
        case 'http':
            assert_type(scope, HTTPScope)
        case 'websocket':
            assert_type(scope, WebSocketScope)
        case 'lifespan':
            assert_type(scope, LifespanScope)


async def _wait_for_drain(scope: LifespanScope) -> None:
    if 'extensions' in scope:
        drain = scope['extensions']['h2corn.drain']
        assert_type(drain, DrainExtension)
        task = asyncio.create_task(drain['wait']())
        assert_type(task, asyncio.Task[None])
        await task


def _receive_type_is_discriminated(message: ReceiveMessage) -> None:
    if message['type'] == 'http.request':
        assert_type(message, HTTPRequest)
    elif message['type'] == 'websocket.receive':
        assert_type(message, WebSocketReceiveBytes | WebSocketReceiveText)


def _send_type_is_discriminated(message: SendMessage) -> None:
    if message['type'] == 'http.response.body':
        assert_type(message, HTTPResponseBody)
    elif message['type'] == 'h2corn.websocket.utf8':
        assert_type(message, WebSocketUTF8)
    elif message['type'] == 'h2corn.http.static':
        assert_type(message['entries'], Iterable[StaticResponseEntry])


async def _typed_websocket_utf8(scope: Scope, receive: Receive, send: Send) -> None:
    # Compile a handler using the ordinary ASGI types; only the capability
    # boundary needs a cast (exact-type identity doesn't narrow for Pyright).
    if scope['type'] != 'websocket':
        return
    cap = scope['extensions'].get('h2corn.websocket.utf8')
    assert_type(cap, WebSocketUTF8Extension | None)
    if cap is None:
        return
    assert_type(cap['version'], Literal[1])
    assert_type(cap['receive_type'], type[WebSocketReceiveWithUTF8])
    assert_type(cap['send_type'], type)
    if cap['version'] != 1 or type(receive) is not cap['receive_type']:
        assert_type(await receive(), ReceiveMessage)
        return
    reader = cast('WebSocketReceiveWithUTF8', receive)
    standard: Receive = reader
    if (await standard())['type'] != 'websocket.connect':
        return
    await send({'type': 'websocket.accept'})
    event = await reader.utf8()
    assert_type(
        event,
        WebSocketConnect | WebSocketReceiveBytes | WebSocketUTF8 | WebSocketDisconnect,
    )
    if event['type'] == 'h2corn.websocket.utf8':
        assert_type(event, WebSocketUTF8)
        if type(send) is cap['send_type']:
            await send(event)
        else:
            await send({'type': 'websocket.send', 'text': event['bytes'].decode()})


def _extension_types_expose_supported_capabilities() -> None:
    parameters: ExtensionParameters = {}
    http: HTTPExtensions = {
        'h2corn.http.bytespan': {'version': 1},
        'http.response.pathsend': parameters,
        'http.response.zerocopysend': parameters,
    }
    websocket: WebSocketExtensions = {'websocket.http.response': parameters}
    span = http.get('h2corn.http.bytespan')
    if span is not None:
        assert_type(span['version'], Literal[1])
        assert_type(span.get('version'), Literal[1] | None)
    assert_type(http['http.response.pathsend'], ExtensionParameters)
    assert_type(websocket['websocket.http.response'], ExtensionParameters)


def _header_types_follow_the_direction_of_data_flow(
    scope_headers: ScopeHeaders,
    outbound_headers: Headers,
) -> None:
    # Taken as parameters rather than locals: an assignment narrows the
    # declared type to whatever was assigned, so a local would assert on the
    # literal's own type instead of the published alias.
    assert_type(scope_headers, ScopeHeaders)
    assert_type(outbound_headers, Headers)


def _request_policy_types_are_precise(
    policy: RequestPolicy,
    config: Config,
) -> None:
    assert_type(policy.path, str)
    assert_type(policy.limit_request_body_size, int | None)
    assert_type(policy.timeout_request_body_idle, float | None)
    assert_type(policy.timeout_h2_response_stall, float | None)
    assert_type(config.request_policies, tuple[RequestPolicy, ...])


def test_request_policy_is_available_from_the_public_package() -> None:
    policy = RequestPolicy(
        path='/example.Chat/*',
        limit_request_body_size=0,
        timeout_request_body_idle=0,
        timeout_h2_response_stall=60,
    )
    partial = RequestPolicy(path='/upload/*', limit_request_body_size=0)

    assert h2corn.RequestPolicy is RequestPolicy
    assert policy.timeout_request_body_idle == 0.0
    assert partial.timeout_request_body_idle is None
    assert partial.timeout_h2_response_stall is None
    assert 'RequestPolicy' in dir(h2corn)


def test_scope_types_are_reusable_and_framework_boundary_is_compatible() -> None:
    http_scope: HTTPScope = {
        'type': 'http',
        'asgi': {'version': '3.0', 'spec_version': '2.5'},
        'http_version': '2',
        'method': 'GET',
        'scheme': 'https',
        'path': '/',
        'raw_path': b'/',
        'query_string': b'',
        'headers': [(b'host', b'example.test')],
        'server': ('127.0.0.1', 8000),
        'extensions': {
            'http.response.pathsend': {},
            'http.response.zerocopysend': {},
        },
    }
    websocket_scope: WebSocketScope = {
        'type': 'websocket',
        'asgi': {'version': '3.0', 'spec_version': '2.5'},
        'http_version': '1.1',
        'scheme': 'ws',
        'path': '/ws',
        'raw_path': b'/ws',
        'query_string': b'',
        'headers': [(b'host', b'example.test')],
        'server': ('127.0.0.1', 8000),
        'subprotocols': [],
        'extensions': {'websocket.http.response': {}},
    }
    lifespan_scope: LifespanScope = {
        'type': 'lifespan',
        'asgi': {'version': '3.0', 'spec_version': '2.0'},
        'state': {},
    }

    _scope_type_is_discriminated(http_scope)
    _scope_type_is_discriminated(websocket_scope)
    _scope_type_is_discriminated(lifespan_scope)
    _receive_type_is_discriminated({'type': 'http.request'})
    _receive_type_is_discriminated({
        'type': 'websocket.receive',
        'text': 'hello',
    })
    _send_type_is_discriminated({
        'type': 'http.response.body',
        'body': b'ok',
    })
    close: WebSocketClose = {'type': 'websocket.close', 'reason': None}
    disconnect: WebSocketDisconnect = {'type': 'websocket.disconnect', 'code': 1005}
    response: HTTPResponseStart = {
        'type': 'http.response.start',
        'status': 200,
        'headers': ((name, value) for name, value in [(b'x-demo', b'1')]),
    }
    assert response['status'] == 200
    assert close['reason'] is None
    assert 'reason' not in disconnect
    typed_app: ASGIApp = _typed_app
    application: Application = _typed_app
    framework_app: FrameworkASGIApp = FastAPI()
    typed_server = Server(typed_app)
    framework_server = Server(framework_app)
    assert callable(typed_app)
    assert callable(application)
    assert callable(framework_app)
    assert typed_server.app is typed_app
    assert framework_server.app is framework_app


@pytest.mark.asyncio
@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize('root_path', ['', '/mounted'])
@pytest.mark.parametrize('lifespan', ['on', 'off'])
async def test_http_scope_matches_its_published_contract(
    protocol: str, root_path: str, lifespan: LifespanMode
) -> None:
    """
    The scope the Rust side builds must stay inside `HTTPScope`.

    Reading `__required_keys__` back off the declaration and asserting on it
    proves nothing -- both sides of that comparison come from the same
    `NotRequired` annotations. What is worth checking is the FFI boundary:
    `root_path` is emitted only when non-empty, `client` only when present and
    `state` only when lifespan ran, and those three conditionals are exactly
    what makes the optional keys correct.
    """
    seen: dict[str, object] = {}

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            while True:
                message = await receive()
                if message['type'] == 'lifespan.startup':
                    await send({'type': 'lifespan.startup.complete'})
                elif message['type'] == 'lifespan.shutdown':
                    await send({'type': 'lifespan.shutdown.complete'})
                    return
        seen.update(scope)
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    config = Config(bind='127.0.0.1:0', root_path=root_path, lifespan=lifespan)
    async with running_server(app, config) as server:
        if protocol == 'h1':
            await http1_request(
                port=server_port(server),
                request=b'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n',
            )
        else:
            await h2_request(port=server_port(server))

    keys = set(seen)
    required = set(HTTPScope.__required_keys__)
    optional = set(HTTPScope.__optional_keys__)
    assert required <= keys, f'scope is missing required keys: {required - keys}'
    assert keys <= required | optional, (
        f'scope carries keys the published contract does not declare: '
        f'{keys - required - optional}'
    )
    assert ('root_path' in keys) == bool(root_path)
    assert ('state' in keys) == (lifespan == 'on')


def test_published_typeddicts_have_the_declared_shape() -> None:
    # Hand-written expectations, deliberately: these are an oracle independent
    # of the declarations, so a `NotRequired` added or removed by accident is
    # caught here even though the live scope test above cannot see it (a key
    # moving between required and optional stays inside the same union).
    assert HTTPRequest.__required_keys__ == frozenset({'type'})
    assert HTTPRequest.__optional_keys__ == frozenset({'body', 'more_body'})
    # Exact, not a subset: `>=` would let a key be deleted outright and still
    # pass, which is precisely what an oracle is here to prevent.
    assert WebSocketScope.__required_keys__ == {
        'type',
        'asgi',
        'http_version',
        'scheme',
        'path',
        'raw_path',
        'query_string',
        'headers',
        'server',
        'subprotocols',
        'extensions',
    }
    assert WebSocketScope.__optional_keys__ == {'root_path', 'client', 'state'}
    assert LifespanScope.__required_keys__ == {'type', 'asgi', 'state'}
    assert LifespanScope.__optional_keys__ == {'extensions'}
    assert LifespanExtensions.__required_keys__ == {'h2corn.drain'}
    assert DrainExtension.__required_keys__ == {'wait'}
    assert HTTPExtensions.__required_keys__ == {'http.response.pathsend'}
    assert HTTPExtensions.__optional_keys__ == {
        'h2corn.http.bytespan',
        # Unix only, so the key is absent on Windows -- see `_types.py`.
        'http.response.zerocopysend',
        'http.response.trailers',
        'http.response.early_hint',
        'tls',
    }
    assert WebSocketDisconnect.__required_keys__ == {'type', 'code'}
    assert WebSocketDisconnect.__optional_keys__ == {'reason'}
    assert WebSocketExtensions.__required_keys__ == {'websocket.http.response'}
    assert WebSocketExtensions.__optional_keys__ == {'h2corn.websocket.utf8', 'tls'}
    assert WebSocketUTF8Extension.__required_keys__ == {
        'version',
        'receive_type',
        'send_type',
    }
    assert WebSocketUTF8.__required_keys__ == {'type', 'bytes'}
    assert WebSocketUTF8 not in get_args(ReceiveMessage)
    assert WebSocketUTF8 in get_args(SendMessage)
    assert get_type_hints(WebSocketDisconnect)['reason'] is str
    assert get_origin(ScopeHeaders) is list
    assert get_origin(Headers) is Iterable
    # `tls` is optional on both because the extension requires it to be absent
    # from a connection that is not TLS -- h2corn sets every one of its keys.
    assert TLSExtension.__required_keys__ == {
        'server_cert',
        'client_cert_chain',
        'client_cert_name',
        'client_cert_error',
        'tls_version',
        'cipher_suite',
    }
    assert TLSExtension.__optional_keys__ == frozenset()


def test_top_level_does_not_expose_typing_bootstrap_state() -> None:
    assert not hasattr(h2corn, 'TYPE_CHECKING')
    assert not hasattr(h2corn, 'Any')

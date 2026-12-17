import asyncio
import importlib.metadata
import os
import socket
import struct
import sys
from contextlib import suppress
from pathlib import Path

import pytest
from h2corn import Config, RequestPolicy

from tests._support import (
    h2_request,
    http1_request,
    read_http1_response,
    read_http_request_body,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio


async def test_http1_request_round_trip() -> None:
    http_version = None

    async def app(scope, receive, send):
        nonlocal http_version
        assert scope['type'] == 'http'
        http_version = scope['http_version']
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'text/plain')],
        })
        await send({'type': 'http.response.body', 'body': b'hello over http1'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert http_version == '1.1'
    assert status == 200
    assert headers[b'content-type'] == b'text/plain'
    assert body == b'hello over http1'
    assert trailers == []


async def test_http1_connection_close_delivers_response_before_eof() -> None:
    request_entered = asyncio.Event()
    pipeline_sent = asyncio.Event()
    response_queued = asyncio.Event()
    payload = b'f' * 65_536
    seen = []

    async def app(scope, receive, send):
        seen.append(scope['path'])
        request_entered.set()
        await pipeline_sent.wait()
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-length', str(len(payload)).encode())],
        })
        await send({'type': 'http.response.body', 'body': payload})
        response_queued.set()

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        loop = asyncio.get_running_loop()
        with socket.socket() as sock:
            # Keep some of the final response in the sender's kernel buffer.
            # A StreamReader would prefetch it before the test starts reading.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            sock.setblocking(False)
            async with asyncio.timeout(5):
                await loop.sock_connect(sock, ('127.0.0.1', server_port(server)))
                await loop.sock_sendall(
                    sock,
                    b'GET /first HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n',
                )
                await request_entered.wait()
                await loop.sock_sendall(
                    sock, b'GET /ignored HTTP/1.1\r\nHost: localhost\r\n\r\n' * 2048
                )
                pipeline_sent.set()
                await response_queued.wait()
                response = bytearray()
                while chunk := await loop.sock_recv(sock, 4096):
                    response.extend(chunk)

    head, body = response.split(b'\r\n\r\n', 1)
    assert head.startswith(b'HTTP/1.1 200 ')
    assert body == payload
    assert seen == ['/first']


async def test_http1_absolute_form_preserves_cleartext_scheme() -> None:
    async def app(scope, receive, send):
        assert scope['type'] == 'http'
        body = (
            f'{scope["scheme"]}|{scope["path"]}|{scope["query_string"].decode()}'
        ).encode()
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': body})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    b'GET https://example.com/absolute?x=1 HTTP/1.1\r\n'
                    b'Host: example.com\r\n\r\n'
                ),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == b'18'
    assert body == b'http|/absolute|x=1'
    assert trailers == []


async def test_http1_absolute_form_fragment_is_rejected_before_uri_normalizes() -> None:
    """A fragment on the wire must not disappear before request validation."""
    seen = []

    async def app(scope, receive, send):
        seen.append(scope)
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'unreachable'})

    config = Config(bind='127.0.0.1:0', lifespan='off')
    async with running_server(app, config) as server:
        status, _, _, _ = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    b'GET http://example/p#frag HTTP/1.1\r\nConnection: close\r\n\r\n'
                ),
            ),
            timeout=5,
        )

    assert status == 400
    assert seen == [], 'the normalized /p target must never reach the application'


@pytest.mark.parametrize(
    ('target', 'raw_path', 'query_string'),
    [
        (b'/', b'/', b''),
        (b'/items%2Fall?q=1', b'/items%2Fall', b'q=1'),
    ],
)
async def test_http1_scope_raw_path_preserves_target_bytes(
    target: bytes,
    raw_path: bytes,
    query_string: bytes,
) -> None:
    state = {}

    async def app(scope, receive, send):
        state['raw_path'] = scope['raw_path']
        state['query_string'] = scope['query_string']
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, _, _, _ = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=b'GET %s HTTP/1.1\r\nHost: x\r\n\r\n' % target,
            ),
            timeout=5,
        )

    assert status == 200
    assert state == {'raw_path': raw_path, 'query_string': query_string}


async def test_http1_response_defaults_apply_to_normal_app_responses() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(
        bind='127.0.0.1:0',
        date_header=True,
        response_headers=('x-extra: works',),
    )
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert body == b'ok'
    assert headers[b'x-extra'] == b'works'
    assert b'date' in headers
    assert trailers == []


@pytest.mark.parametrize(
    ('request_bytes', 'status', 'expected_scope'),
    [
        # RFC 9112 §3.2: every target form has a deliberately narrow home.
        (
            b'GET /origin?x=1 HTTP/1.1\r\nHost: example.com\r\n\r\n',
            200,
            ('GET', '/origin'),
        ),
        (b'OPTIONS * HTTP/1.1\r\nHost: example.com\r\n\r\n', 200, ('OPTIONS', '*')),
        (
            b'GET http://example.com/absolute HTTP/1.1\r\nHost: example.com\r\n\r\n',
            200,
            ('GET', '/absolute'),
        ),
        (b'GET http://example.com/absolute HTTP/1.1\r\n\r\n', 400, None),
        # A tunnel is not something an ASGI application can be handed.  It
        # must still be a syntactically complete host:port authority.
        (
            b'CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n',
            501,
            None,
        ),
        (b'CONNECT example.com:443 HTTP/1.1\r\n\r\n', 400, None),
        (b'CONNECT example.com HTTP/1.1\r\n\r\n', 400, None),
        # Form/method mismatches, relative targets, fragments, missing Host,
        # and conflicting authorities are all rejected before dispatch.
        (b'CONNECT /tunnel HTTP/1.1\r\nHost: x\r\n\r\n', 400, None),
        (b'GET * HTTP/1.1\r\nHost: x\r\n\r\n', 400, None),
        (b'GET example.com:443 HTTP/1.1\r\nHost: x\r\n\r\n', 400, None),
        (b'GET p/q HTTP/1.1\r\nHost: x\r\n\r\n', 400, None),
        (b'GET http://example.com/p#fragment HTTP/1.1\r\n\r\n', 400, None),
        (b'GET / HTTP/1.1\r\n\r\n', 400, None),
        (b'GET / HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n', 400, None),
        (
            b'GET http://example.com/ HTTP/1.1\r\nHost: other.example\r\n\r\n',
            400,
            None,
        ),
    ],
)
async def test_request_target_and_host_grammar(
    request_bytes: bytes,
    status: int,
    expected_scope: tuple[str, str] | None,
) -> None:
    seen: list[tuple[str, str]] = []

    async def app(scope, receive, send):
        seen.append((scope['method'], scope['path']))
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(request_bytes)
            await writer.drain()
            response = await asyncio.wait_for(read_http1_response(reader), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    assert response[0] == status
    assert seen == ([] if expected_scope is None else [expected_scope])


@pytest.mark.parametrize('timeout_handshake', [5.0, None])
async def test_http1_none_handshake_timeout_means_no_limit(
    timeout_handshake: float | None,
) -> None:
    """`None` disables a timeout, as every other optional timeout option spells it.

    The native side used to pass the value to `timeout()` unconditionally, so
    disabling it must bypass the deadline rather than rejecting connections.
    """

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'served'})

    config = Config(bind='127.0.0.1:0', timeout_handshake=timeout_handshake)
    async with running_server(app, config) as server:
        status, _, body, _ = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=b'GET / HTTP/1.1\r\nHost: x\r\n\r\n',
            ),
            timeout=5,
        )

    assert status == 200
    assert body == b'served'


@pytest.mark.parametrize(
    ('config_kwargs', 'expected'),
    [
        ({}, None),
        ({'server_header': 'on'}, b'h2corn'),
        (
            {'server_header': 'full'},
            f'h2corn/{importlib.metadata.version("h2corn")}'.encode(),
        ),
        # An explicitly configured header is a deliberate choice and beats the
        # generic mode; the application's own value beats both.
        (
            {'server_header': 'on', 'response_headers': ('server: acme-edge',)},
            b'acme-edge',
        ),
    ],
)
async def test_http1_server_header_modes(config_kwargs, expected: bytes | None) -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(bind='127.0.0.1:0', **config_kwargs)
    async with running_server(app, config) as server:
        _status, headers, _body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=b'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n',
            ),
            timeout=5,
        )

    assert headers.get(b'server') == expected


async def test_http1_server_header_yields_to_the_application() -> None:
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'server', b'set-by-app')],
        })
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(bind='127.0.0.1:0', server_header='full')
    async with running_server(app, config) as server:
        _status, headers, _body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=b'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n',
            ),
            timeout=5,
        )

    assert headers.get(b'server') == b'set-by-app'


@pytest.mark.parametrize(
    ('body_limit', 'expected'),
    [
        # Within the limit, the body is genuinely wanted.
        (16, b'HTTP/1.1 100 Continue'),
        # Already destined for 413: inviting the upload only wastes it.
        (4, b'HTTP/1.1 413 Payload Too Large'),
    ],
)
async def test_http1_expect_continue_is_not_sent_for_a_doomed_request(
    body_limit: int, expected: bytes
) -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(bind='127.0.0.1:0', limit_request_body_size=body_limit)
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n'
                b'Expect: 100-continue\r\nConnection: close\r\n\r\n'
            )
            await writer.drain()
            first = await asyncio.wait_for(reader.readline(), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    assert first.strip() == expected


@pytest.mark.parametrize(
    ('trailer_section', 'accepted'),
    [
        (b'0\r\nA: 1\r\n\r\n', True),
        (b'0\r\n\r\n', True),
        # Trailers are header fields and are held to the same policy: draining
        # them as bare lines admitted any number of fields, and any text at all.
        (b'0\r\nA: 1\r\nB: 2\r\nC: 3\r\nD: 4\r\nE: 5\r\n\r\n', False),
        (b'0\r\nnot-a-header-line\r\n\r\n', False),
        # This is the actual field policy: request trailers cannot rewrite
        # framing, routing, authentication, or representation metadata.
        (b'0\r\nContent-Digest: sha-256=:abc=:\r\n\r\n', True),
        (b'0\r\nContent-Length: 0\r\n\r\n', False),
        (b'0\r\nTransfer-Encoding: chunked\r\n\r\n', False),
        (b'0\r\nAuthorization: Basic x\r\n\r\n', False),
        (b'0\r\nHost: replacement.example\r\n\r\n', False),
    ],
)
async def test_http1_chunked_trailers_obey_the_field_policy(
    trailer_section: bytes, accepted: bool
) -> None:
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})
            return
        while True:
            if not (await receive()).get('more_body'):
                break
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(bind='127.0.0.1:0', limit_request_fields=4)
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n'
                b'Connection: close\r\n\r\n' + trailer_section
            )
            await writer.drain()
            line = await asyncio.wait_for(reader.readline(), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    assert line.startswith(b'HTTP/1.1 200') is accepted


async def test_http1_keep_alive_reuses_connection() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': scope['path'].encode()})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                (
                    f'GET /one HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'
                    f'GET /two HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'
                ).encode()
            )
            await writer.drain()
            first = await asyncio.wait_for(read_http1_response(reader), timeout=5)
            second = await asyncio.wait_for(read_http1_response(reader), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    assert first[0] == 200
    assert first[2] == b'/one'
    assert second[0] == 200
    assert second[2] == b'/two'


async def test_http1_keep_alive_request_head_still_honors_timeout_request_header() -> (
    None
):
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': scope['path'].encode()})

    config = Config(
        bind='127.0.0.1:0',
        timeout_keep_alive=1.0,
        timeout_request_header=0.05,
    )
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                f'GET /one HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode()
            )
            await writer.drain()
            first = await asyncio.wait_for(read_http1_response(reader), timeout=5)

            writer.write(b'GET /two HTTP/1.1\r\nHo')
            await writer.drain()
            await asyncio.sleep(0.2)
            closed = await asyncio.wait_for(reader.read(1), timeout=1)
        finally:
            writer.close()
            await writer.wait_closed()

    assert first[0] == 200
    assert first[2] == b'/one'
    assert closed == b''


async def test_http1_first_request_head_timeout_is_idle_not_total() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': scope['path'].encode()})

    # Idle rather than total means every gap stays under the timeout while the
    # elapsed total runs past it: a total timeout would close the connection,
    # an idle one does not. So the test must last longer than the timeout, and
    # what a stalled machine has to beat is one gap -- which is why the head
    # goes out a byte at a time. Total 1.4x the timeout, each gap a fraction of
    # it, leaving most of the timeout as slack.
    header_timeout = 0.25
    config = Config(bind='127.0.0.1:0', timeout_request_header=header_timeout)
    async with running_server(app, config) as server:
        head = (
            f'GET /slow HTTP/1.1\r\n'
            f'Host: 127.0.0.1:{server_port(server)}\r\n'
            f'X-Demo: works\r\n\r\n'
        ).encode()
        idle_gap = header_timeout * 1.4 / len(head)
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            for index in range(len(head)):
                try:
                    writer.write(head[index : index + 1])
                    await writer.drain()
                except (ConnectionError, RuntimeError) as exc:
                    # A closed transport reads as RuntimeError on uvloop and
                    # ConnectionError on the stdlib loop. Either way the server
                    # hung up mid-head, which is the failure this test exists to
                    # report — say so instead of surfacing a write traceback.
                    raise AssertionError(
                        'server closed mid-head, so timeout_request_header '
                        'behaved as a total timeout rather than an idle one'
                    ) from exc
                await asyncio.sleep(idle_gap)
            status, headers, body, trailers = await asyncio.wait_for(
                read_http1_response(reader),
                timeout=5,
            )
        finally:
            writer.close()
            with suppress(ConnectionError):
                await writer.wait_closed()

    assert status == 200
    assert headers[b'content-length'] == b'5'
    assert body == b'/slow'
    assert trailers == []


async def test_http1_first_request_head_stall_honors_timeout_request_header() -> None:
    async def app(scope, receive, send):
        raise AssertionError(
            'stalled first request head should timeout before app dispatch'
        )

    config = Config(bind='127.0.0.1:0', timeout_request_header=0.05)
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(b'GET /slow HTTP/1.1\r\nHo')
            await writer.drain()
            await asyncio.sleep(0.2)
            closed = await asyncio.wait_for(reader.read(1), timeout=1)
        finally:
            writer.close()
            await writer.wait_closed()

    assert closed == b''


async def test_http1_request_head_can_arrive_in_small_segments() -> None:
    async def app(scope, receive, send):
        headers = dict(scope['headers'])
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({
            'type': 'http.response.body',
            'body': b'|'.join((scope['path'].encode(), headers[b'x-demo'])),
        })

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            for part in (
                b'GET /slow HTTP/1.1\r\nHo',
                f'st: 127.0.0.1:{server_port(server)}\r\nX-De'.encode(),
                b'mo: works\r\n',
                b'\r\n',
            ):
                writer.write(part)
                await writer.drain()
                await asyncio.sleep(0.01)
            status, headers, body, trailers = await asyncio.wait_for(
                read_http1_response(reader),
                timeout=5,
            )
        finally:
            writer.close()
            await writer.wait_closed()

    assert status == 200
    assert headers[b'content-length'] == b'11'
    assert body == b'/slow|works'
    assert trailers == []


async def test_http1_connection_recovers_after_client_closes_mid_header() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        _reader, writer = await asyncio.open_connection(
            '127.0.0.1', server_port(server)
        )
        writer.write(b'GET / HTTP/1.1\r\nHost: 127.0.0.1')
        await writer.drain()
        writer.close()
        await writer.wait_closed()
        await asyncio.sleep(0.05)

        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == b'2'
    assert body == b'ok'
    assert trailers == []


@pytest.mark.parametrize('declared', [None, b'1'])
async def test_http1_pathsend_and_trailers(
    tmp_path: Path, declared: bytes | None
) -> None:
    file_path = tmp_path / 'download.txt'
    payload = b'http1-pathsend'
    file_path.write_bytes(payload)

    async def app(scope, receive, send):
        headers = [(b'content-type', b'text/plain')]
        if declared is not None:
            headers.append((b'content-length', declared))
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': headers,
            'trailers': True,
        })
        await send({'type': 'http.response.pathsend', 'path': str(file_path)})
        await send({
            'type': 'http.response.trailers',
            'headers': [(b'x-finished', b'yes')],
        })

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n'
                    'TE: trailers\r\n\r\n'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-type'] == b'text/plain'
    assert headers[b'transfer-encoding'] == b'chunked'
    assert b'content-length' not in headers
    assert body == payload
    assert trailers == [(b'x-finished', b'yes')]


async def test_http1_pathsend_synthesizes_content_length_when_missing(
    tmp_path: Path,
) -> None:
    file_path = tmp_path / 'payload-no-length.txt'
    payload = (b'http1-pathsend-no-length-' * 800)[:16000]
    file_path.write_bytes(payload)

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'application/octet-stream')],
        })
        await send({'type': 'http.response.pathsend', 'path': str(file_path)})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == str(len(payload)).encode()
    assert body == payload
    assert trailers == []


async def test_http1_pathsend_replaces_wrong_content_length(tmp_path: Path) -> None:
    file_path = tmp_path / 'wrong-length.txt'
    payload = b'http1-actual-file-bytes'
    file_path.write_bytes(payload)

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [
                (b'content-type', b'application/octet-stream'),
                (b'content-length', b'99999'),
            ],
        })
        await send({'type': 'http.response.pathsend', 'path': str(file_path)})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == str(len(payload)).encode()
    assert body == payload
    assert trailers == []


@pytest.mark.parametrize(('method', 'content_length'), [('GET', b'0'), ('HEAD', None)])
async def test_http1_pathsend_rejects_directory_with_403(
    tmp_path: Path, method: str, content_length: bytes | None
) -> None:
    dir_path = tmp_path / 'not-a-file'
    dir_path.mkdir()

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-length', b'7')],
        })
        await send({'type': 'http.response.pathsend', 'path': str(dir_path)})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'{method} / HTTP/1.1\r\nHost: x\r\n\r\n'.encode(),
                head_only=method == 'HEAD',
            ),
            timeout=5,
        )

    assert status == 403
    assert headers.get(b'content-length') == content_length
    assert body == b''
    assert trailers == []


async def test_http1_pathsend_follows_symlink_to_regular_file(tmp_path: Path) -> None:
    target = tmp_path / 'target.bin'
    payload = b'http1-symlink-payload'
    target.write_bytes(payload)
    link = tmp_path / 'link.bin'
    link.symlink_to(target)

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'application/octet-stream')],
        })
        await send({'type': 'http.response.pathsend', 'path': str(link)})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == str(len(payload)).encode()
    assert body == payload
    assert trailers == []


async def test_http1_compat_keeps_prior_knowledge_h2() -> None:
    http_version = None

    async def app(scope, receive, send):
        nonlocal http_version
        http_version = scope['http_version']
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'h2 still works'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, body = await asyncio.wait_for(
            h2_request(port=server_port(server)), timeout=5
        )

    assert http_version == '2'
    assert status == 200
    assert body == b'h2 still works'


async def test_http1_accepts_registered_pri_method() -> None:
    method = None

    async def app(scope, receive, send):
        nonlocal method
        method = scope['method']
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'pri works'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'PRI / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert method == 'PRI'
    assert status == 200
    assert headers[b'content-length'] == b'9'
    assert body == b'pri works'
    assert trailers == []


async def test_http1_is_rejected_when_disabled() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'unreachable'})

    config = Config(bind='127.0.0.1:0', http1=False)
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        writer.write(
            f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode()
        )
        await writer.drain()
        try:
            header = await asyncio.wait_for(reader.readexactly(9), timeout=5)
            payload = await asyncio.wait_for(
                reader.readexactly(int.from_bytes(header[:3], 'big')),
                timeout=5,
            )
        finally:
            writer.close()
            await writer.wait_closed()

    assert header[3] == 0x07
    assert int.from_bytes(payload[4:8], 'big') == 0x01


async def test_http1_head_response_suppresses_app_body() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'hello'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'HEAD / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
                head_only=True,
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == b'5'
    assert body == b''
    assert trailers == []


async def test_http1_head_pathsend_keeps_empty_body(tmp_path: Path) -> None:
    file_path = tmp_path / 'head-http1-pathsend.txt'
    payload = b'head body should stay hidden in http1 too'
    file_path.write_bytes(payload)

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.pathsend', 'path': str(file_path)})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'HEAD / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
                head_only=True,
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == str(len(payload)).encode()
    assert body == b''
    assert trailers == []


async def test_http1_request_body_can_be_consumed_from_content_length() -> None:
    async def app(scope, receive, send):
        body = await read_http_request_body(receive)
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'text/plain')],
        })
        await send({'type': 'http.response.body', 'body': body})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'POST / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n'
                    'Content-Length: 7\r\n\r\npayload'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-type'] == b'text/plain'
    assert body == b'payload'
    assert trailers == []


async def test_http1_chunked_request_body_can_be_consumed() -> None:
    async def app(scope, receive, send):
        body = await read_http_request_body(receive)
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'text/plain')],
        })
        await send({'type': 'http.response.body', 'body': body})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'POST / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n'
                    'Transfer-Encoding: chunked\r\n\r\n'
                    '4\r\npayl\r\n'
                    '3\r\noad\r\n'
                    '0\r\n\r\n'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-type'] == b'text/plain'
    assert body == b'payload'
    assert trailers == []


async def test_http1_chunked_body_reaches_app_before_next_write() -> None:
    received: asyncio.Queue[bytes] = asyncio.Queue()

    async def app(scope, receive, send):
        async def tracked_receive():
            message = await receive()
            if message.get('more_body'):
                received.put_nowait(message['body'])
            return message

        body = await read_http_request_body(tracked_receive)
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': body})

    config = Config(bind='127.0.0.1:0', lifespan='off')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n'
            )
            # Withhold the next write until the app sees each decoded byte.
            for part, expected in (
                (b'1\r\nb\r\n', b'b'),  # before the next chunk size
                (b'1\r\ny\r\n2', b'y'),  # inside the size line
                (b'\r\nt', b't'),  # inside a chunk
                (b'e\r', b'e'),  # inside its terminator
                (b'\n1\r\ns\r\n0\r\n', b's'),  # before the trailers
            ):
                writer.write(part)
                await writer.drain()
                assert await asyncio.wait_for(received.get(), timeout=5) == expected
            writer.write(b'\r\n')
            await writer.drain()
            status, headers, body, trailers = await asyncio.wait_for(
                read_http1_response(reader),
                timeout=5,
            )
        finally:
            writer.close()
            await writer.wait_closed()

    assert status == 200
    assert body == b'bytes'
    assert trailers == []
    assert headers[b'content-length'] == b'5'


async def test_http1_chunked_request_extensions_and_trailers_are_accepted() -> None:
    async def app(scope, receive, send):
        body = await read_http_request_body(receive)
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': body})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'POST / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n'
                    'Transfer-Encoding: chunked\r\n\r\n'
                    '3;foo=bar\r\nabc\r\n'
                    '4;bar=baz\r\ndefg\r\n'
                    '0\r\n'
                    'X-Ignored: yes\r\n'
                    '\r\n'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'content-length'] == b'7'
    assert body == b'abcdefg'
    assert trailers == []


async def test_http1_streaming_response_small_chunks_arrive_in_order() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        for chunk in (b'a', b'b', b'c'):
            await send({
                'type': 'http.response.body',
                'body': chunk,
                'more_body': True,
            })
            await asyncio.sleep(0.01)
        await send({'type': 'http.response.body', 'body': b'd'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert headers[b'transfer-encoding'] == b'chunked'
    assert body == b'abcd'
    assert trailers == []


async def test_http1_streaming_chunk_reaches_the_client_before_the_app_continues() -> (
    None
):
    """A server-sent-events app must not have its event held in a write buffer.

    The ASGI spec requires a server to flush what `send()` was given before
    returning from it. Reading the whole response would pass even if the chunk
    sat buffered until the app finished, so this reads incrementally while the
    response is still open.
    """
    release = asyncio.Event()

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'text/event-stream')],
        })
        await send({
            'type': 'http.response.body',
            'body': b'data: first\n\n',
            'more_body': True,
        })
        await asyncio.wait_for(release.wait(), timeout=10)
        await send({'type': 'http.response.body', 'body': b'', 'more_body': False})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        port = server_port(server)
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            writer.write(
                f'GET /events HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n'.encode()
            )
            await writer.drain()

            received = b''
            while b'data: first' not in received:
                # Fails by timing out if the chunk is only flushed later.
                received += await asyncio.wait_for(reader.read(4096), timeout=5)

            assert b'transfer-encoding: chunked' in received.lower()
        finally:
            release.set()
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), timeout=5)


@pytest.mark.parametrize(
    ('request_lines', 'expected_status'),
    [
        # RFC 9112 6.1: chunked IS the final coding here, so the message is
        # framed and only the gzip coding is unimplemented -- 501, not 400.
        # Answering 400 told the client its message was malformed when the
        # framing was in fact correct.
        (['Transfer-Encoding: gzip, chunked'], 501),
        # Chunked applied twice, chunked not final, and Content-Length
        # alongside Transfer-Encoding are all genuinely unframed: 400.
        (['Transfer-Encoding: chunked, chunked'], 400),
        (['Transfer-Encoding: chunked, gzip'], 400),
        (['Content-Length: 5', 'Transfer-Encoding: chunked'], 400),
        (['Transfer-Encoding: chunked', 'Content-Length: 5'], 400),
    ],
)
async def test_http1_rejects_unsupported_request_framing(
    request_lines: list[str], expected_status: int
) -> None:
    called = False

    async def app(scope, receive, send):
        nonlocal called
        if scope['path'] == '/strict-framing':
            called = True
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'unreachable'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        request = '\r\n'.join([
            'POST /strict-framing HTTP/1.1',
            f'Host: 127.0.0.1:{server_port(server)}',
            *request_lines,
            '',
            '',
        ]).encode()
        status, headers, body, trailers = await asyncio.wait_for(
            http1_request(port=server_port(server), request=request),
            timeout=5,
        )

    assert called is False
    assert status == expected_status
    assert body == b''
    assert trailers == []
    assert headers[b'content-length'] == b'0'


@pytest.mark.parametrize(
    'field_line',
    [
        b'Content-Length: \x0c1',
        b'Content-Length: 1\x0c',
        b'Content-Length: 1\r',
        b'Transfer-Encoding: chunked\x0c',
    ],
)
async def test_http1_rejects_control_bytes_before_stripping_ows(
    field_line: bytes,
) -> None:
    """Illegal CTLs are rejected from the raw wire, not trimmed into framing."""
    called = False

    async def app(scope, receive, send):
        nonlocal called
        called = True
        await send({'type': 'http.response.start', 'status': 204, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    request = (
        b'POST /raw-controls HTTP/1.1\r\n'
        b'Host: example.test\r\n' + field_line + b'\r\n\r\nx'
    )
    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(port=server_port(server), request=request), timeout=5
        )

    assert called is False
    assert (status, body) == (400, b'')


@pytest.mark.parametrize(
    'request_bytes',
    [
        b'GET /bare-request-line HTTP/1.1\nHost: example.test\r\n\r\n',
        b'GET /bare-header HTTP/1.1\r\nHost: example.test\n\r\n\r\n',
        (
            b'GET /mixed-delimiters HTTP/1.1\r\n'
            b'Host: example.test\r\n'
            b'X-Demo: first\n'
            b'X-Other: second\r\n\r\n'
        ),
        (b'GET /lone-cr HTTP/1.1\r\nHost: example.test\rX-Demo: value\r\n\r\n'),
    ],
    ids=['request-line', 'header-field', 'mixed-delimiters', 'lone-cr'],
)
async def test_http1_rejects_request_heads_without_crlf_line_terminators(
    request_bytes: bytes,
) -> None:
    """Strict CRLF avoids a request-head grammar differential with proxies."""
    called = False

    async def app(scope, receive, send):
        nonlocal called
        called = True
        await send({'type': 'http.response.start', 'status': 204, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(port=server_port(server), request=request_bytes), timeout=5
        )

    assert called is False
    assert (status, body) == (400, b'')


async def test_http1_rejects_a_second_cr_before_the_line_terminator() -> None:
    """A stray CR must not be stripped into a valid field value."""
    called = False

    async def app(scope, receive, send):
        nonlocal called
        called = True
        await send({'type': 'http.response.start', 'status': 204, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    request = (
        b'GET /double-cr HTTP/1.1\r\nHost: example.test\r\nX-Demo: value\r\r\n\r\n'
    )
    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(request)
            await writer.drain()
            status, headers, body, _trailers = await asyncio.wait_for(
                read_http1_response(reader), timeout=5
            )
            closed = await asyncio.wait_for(reader.read(), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    assert called is False
    assert (status, body, closed) == (400, b'', b'')
    assert headers[b'connection'] == b'close'


async def test_http1_rejects_control_bytes_in_raw_chunked_trailer() -> None:
    """Trailer validation must use raw bytes before removing OWS too."""
    seen_body = []

    async def app(scope, receive, send):
        seen_body.append(await receive())
        await send({'type': 'http.response.start', 'status': 204, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    request = (
        b'POST /raw-trailer-control HTTP/1.1\r\n'
        b'Host: example.test\r\n'
        b'Transfer-Encoding: chunked\r\n\r\n'
        b'1\r\nx\r\n0\r\nX-Trailer: \x0cvalue\r\n\r\n'
    )
    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(request)
            await writer.drain()
            # A malformed trailer arrives after request dispatch, so the
            # transport closes rather than fabricating a second response.
            assert await asyncio.wait_for(reader.read(), timeout=5) == b''
        finally:
            writer.close()
            await writer.wait_closed()


@pytest.mark.parametrize('watch', [False, True], ids=['no-receive', 'receive'])
@pytest.mark.parametrize('framing', ['none', 'buffered', 'fixed', 'chunked'])
@pytest.mark.parametrize('disconnect', ['fin', 'rst'])
async def test_http1_disconnect_after_complete_request(
    framing: str, watch: bool, disconnect: str
) -> None:
    ready = asyncio.Event()
    cancelled = asyncio.Event()
    disconnected = asyncio.Event()
    admitted = asyncio.Event()
    events = []

    async def app(scope, receive, send):
        async def watch_receive():
            assert (await receive())['type'] == 'http.disconnect'
            events.append('disconnect')
            disconnected.set()

        admitted.set()
        if watch or framing != 'none':
            await read_http_request_body(receive)
        observer = asyncio.create_task(watch_receive()) if watch else None
        try:
            # Give the watcher a turn to enter receive() before closing the connection.
            await asyncio.sleep(0)
            ready.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            events.append('cancelled')
            raise
        finally:
            if observer is not None:
                observer.cancel()
                with suppress(asyncio.CancelledError):
                    await observer
            cancelled.set()

    payload = b'payload'
    head = (
        b'GET' if framing == 'none' else b'POST'
    ) + b' / HTTP/1.1\r\nHost: localhost\r\n'
    if framing in ('buffered', 'fixed'):
        head += b'Content-Length: 7\r\n'
    elif framing == 'chunked':
        head += b'Transfer-Encoding: chunked\r\n'
        payload = b'7\r\npayload\r\n0\r\n\r\n'
    head += b'\r\n'
    if framing == 'buffered':
        head += payload

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off', timeout_graceful_shutdown=0.1)
    ) as server:
        loop = asyncio.get_running_loop()
        with socket.socket() as sock:
            sock.setblocking(False)
            async with asyncio.timeout(1):
                await loop.sock_connect(sock, ('127.0.0.1', server_port(server)))
                await loop.sock_sendall(sock, head)
                if framing in ('fixed', 'chunked'):
                    await admitted.wait()
                    await loop.sock_sendall(sock, payload)
                await ready.wait()
            if disconnect == 'fin':
                sock.shutdown(socket.SHUT_WR)
            else:
                linger = struct.pack('HH' if sys.platform == 'win32' else 'ii', 1, 0)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
        async with asyncio.timeout(1):
            if watch:
                await disconnected.wait()
            await cancelled.wait()

    assert events == (['disconnect', 'cancelled'] if watch else ['cancelled'])


async def test_http1_fin_cancels_while_response_write_is_blocked() -> None:
    cancelled = asyncio.Event()
    body = b'x' * (16 * 1024 * 1024)

    async def app(scope, receive, send):
        try:
            await send({'type': 'http.response.start', 'status': 200, 'headers': []})
            await send({'type': 'http.response.body', 'body': body, 'more_body': True})
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off', timeout_graceful_shutdown=0.1)
    ) as server:
        loop = asyncio.get_running_loop()
        with socket.socket() as sock:
            # Keep the response larger than both TCP buffers. Seeing the status
            # byte proves the write began; not reading further leaves it blocked.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            sock.setblocking(False)
            async with asyncio.timeout(2):
                await loop.sock_connect(sock, ('127.0.0.1', server_port(server)))
                await loop.sock_sendall(
                    sock, b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n'
                )
                assert await loop.sock_recv(sock, 1) == b'H'
                sock.shutdown(socket.SHUT_WR)
                await cancelled.wait()


async def test_http1_does_not_treat_pipelined_bytes_as_disconnect() -> None:
    first_started = asyncio.Event()
    second_queued = asyncio.Event()

    async def app(scope, receive, send):
        path = scope['path']
        if path == '/first':
            first_started.set()
            await second_queued.wait()
            assert (await receive())['type'] == 'http.request'
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(receive(), timeout=0.05)
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': path.encode()})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            async with asyncio.timeout(5):
                writer.write(b'GET /first HTTP/1.1\r\nHost: localhost\r\n\r\n')
                await writer.drain()
                await first_started.wait()
                writer.write(b'GET /second HTTP/1.1\r\nHost: localhost\r\n\r\n')
                await writer.drain()
                second_queued.set()
                assert (await read_http1_response(reader))[2] == b'/first'
                assert (await read_http1_response(reader))[2] == b'/second'
        finally:
            writer.close()
            await writer.wait_closed()


@pytest.mark.skipif(
    sys.platform == 'win32', reason='h2corn Unix listeners require Unix'
)
async def test_http1_unix_disconnect_after_complete_request(
    unix_socket_dir: Path,
) -> None:
    ready = asyncio.Event()
    disconnected = asyncio.Event()

    async def app(scope, receive, send):
        await read_http_request_body(receive)
        ready.set()
        assert (await receive())['type'] == 'http.disconnect'
        disconnected.set()

    path = unix_socket_dir / 'disconnect.sock'
    config = Config(
        bind=(f'unix:{path}',), lifespan='off', timeout_graceful_shutdown=0.1
    )
    async with running_server(app, config):
        _, writer = await asyncio.open_unix_connection(path)
        try:
            async with asyncio.timeout(2):
                writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
                await writer.drain()
                await ready.wait()
                writer.write_eof()
                await disconnected.wait()
        finally:
            writer.close()
            await writer.wait_closed()


async def test_http1_disconnect_on_aborted_upload() -> None:
    events = []

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            while True:
                message = await receive()
                if message['type'] == 'lifespan.startup':
                    await send({'type': 'lifespan.startup.complete'})
                elif message['type'] == 'lifespan.shutdown':
                    await send({'type': 'lifespan.shutdown.complete'})
                    return
        try:
            while True:
                message = await receive()
                events.append(message['type'])
                if message['type'] == 'http.disconnect':
                    break
                if not message.get('more_body', False):
                    break
        except Exception as e:
            events.append(f'error: {e}')

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        _reader, writer = await asyncio.open_connection(
            '127.0.0.1', server_port(server)
        )
        writer.write(
            f'POST / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\nContent-Length: 1000\r\n\r\npart1'.encode()
        )
        await writer.drain()
        await asyncio.sleep(0.1)
        writer.close()
        await writer.wait_closed()
        await asyncio.sleep(0.1)

    assert events == ['http.request', 'http.disconnect']


async def test_http1_synchronous_app_failure_returns_500() -> None:
    def app(scope, receive, send):
        if scope['type'] == 'http':
            raise ValueError('Synchronous crash!')

        async def lifespan():
            while True:
                message = await receive()
                if message['type'] == 'lifespan.startup':
                    await send({'type': 'lifespan.startup.complete'})
                elif message['type'] == 'lifespan.shutdown':
                    await send({'type': 'lifespan.shutdown.complete'})
                    return

        return lifespan()

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        writer.write(
            f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'.encode()
        )
        await writer.drain()
        status, _headers, _body, _ = await asyncio.wait_for(
            read_http1_response(reader), timeout=5
        )
        writer.close()
        await writer.wait_closed()

    assert status == 500


async def test_http1_app_failure_does_not_wait_for_incomplete_upload() -> None:
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            while True:
                message = await receive()
                if message['type'] == 'lifespan.startup':
                    await send({'type': 'lifespan.startup.complete'})
                elif message['type'] == 'lifespan.shutdown':
                    await send({'type': 'lifespan.shutdown.complete'})
                    return
        raise RuntimeError('request failed before consuming the upload')

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        writer.write(
            f'POST / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\nContent-Length: 1000000\r\n\r\npart1'.encode()
        )
        await writer.drain()
        status, _headers, _body, _ = await asyncio.wait_for(
            read_http1_response(reader), timeout=5
        )
        assert status == 500
        assert await asyncio.wait_for(reader.read(), timeout=5) == b''
        writer.close()
        await writer.wait_closed()


async def test_http1_large_streaming_body_to_prevent_oom() -> None:
    events = []

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            while True:
                message = await receive()
                if message['type'] == 'lifespan.startup':
                    await send({'type': 'lifespan.startup.complete'})
                elif message['type'] == 'lifespan.shutdown':
                    await send({'type': 'lifespan.shutdown.complete'})
                    return
        first_chunk = await receive()
        events.append(first_chunk['type'])
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        writer.write(
            f'POST / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\nContent-Length: 1000000\r\n\r\npart1'.encode()
        )
        await writer.drain()
        status, _headers, body, _ = await asyncio.wait_for(
            read_http1_response(reader), timeout=5
        )
        writer.close()
        await writer.wait_closed()

    assert status == 200
    assert body == b'ok'
    assert events == ['http.request']


async def test_http1_missing_host_header_returns_400() -> None:
    async def app(scope, receive, send):
        raise AssertionError('request should be rejected before the app runs')

    config = Config(bind='127.0.0.1:0')
    async with running_server(app, config) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=b'GET / HTTP/1.1\r\nUser-Agent: test\r\n\r\n',
            ),
            timeout=5,
        )

    assert status == 400
    assert body == b''


async def test_http1_request_line_limit_returns_414() -> None:
    async def app(scope, receive, send):
        raise AssertionError('request line limit should reject before the app runs')

    config = Config(bind='127.0.0.1:0', limit_request_line_size=16)
    async with running_server(app, config) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'GET /this-path-is-too-long HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 414
    assert body == b''


async def test_http1_header_field_count_limit_returns_431() -> None:
    async def app(scope, receive, send):
        raise AssertionError('header field limit should reject before the app runs')

    config = Config(bind='127.0.0.1:0', limit_request_fields=1)
    async with running_server(app, config) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\nX-One: 1\r\n\r\n'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 431
    assert body == b''


async def test_http1_header_field_size_limit_returns_431() -> None:
    async def app(scope, receive, send):
        raise AssertionError(
            'header field size limit should reject before the app runs'
        )

    config = Config(bind='127.0.0.1:0', limit_request_field_size=8)
    async with running_server(app, config) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\nX-Long: 123456789\r\n\r\n'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 431
    assert body == b''


async def test_http1_request_head_size_limit_returns_431() -> None:
    async def app(scope, receive, send):
        raise AssertionError('request head limit should reject before the app runs')

    config = Config(bind='127.0.0.1:0', limit_request_head_size=48)
    async with running_server(app, config) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n'
                    'X-Long: 1234567890\r\n\r\n'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 431
    assert body == b''


async def test_http1_content_length_limit_returns_413() -> None:
    async def app(scope, receive, send):
        raise AssertionError(
            'request body size limit should reject before the app runs'
        )

    config = Config(bind='127.0.0.1:0', limit_request_body_size=4)
    async with running_server(app, config) as server:
        status, _headers, body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=(
                    f'POST / HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\nContent-Length: 5\r\n\r\nhello'
                ).encode(),
            ),
            timeout=5,
        )

    assert status == 413
    assert body == b''


async def test_http1_request_policy_allows_buffered_and_chunked_uploads() -> None:
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})
            return
        body = bytearray()
        while True:
            message = await receive()
            if message['type'] == 'http.disconnect':
                return
            assert message['type'] == 'http.request', message
            body.extend(message.get('body', b''))
            if not message.get('more_body', False):
                break
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': bytes(body)})

    config = Config(
        bind='127.0.0.1:0',
        limit_request_body_size=4,
        request_policies=(
            RequestPolicy(
                path='/upload/*',
                limit_request_body_size=0,
                timeout_request_body_idle=0,
                timeout_h2_response_stall=0,
            ),
        ),
    )
    async with running_server(app, config) as server:
        port = server_port(server)
        fixed = await http1_request(
            port=port,
            request=(
                f'POST /upload/fixed HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n'
                'Content-Length: 6\r\nConnection: close\r\n\r\nhello!'
            ).encode(),
        )
        chunked = await http1_request(
            port=port,
            request=(
                f'POST /upload/chunked HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n'
                'Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n'
                '3\r\nhel\r\n3\r\nlo!\r\n0\r\n\r\n'
            ).encode(),
        )
        unmatched = await http1_request(
            port=port,
            request=(
                f'POST /ordinary HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n'
                'Content-Length: 6\r\nConnection: close\r\n\r\nhello!'
            ).encode(),
        )

    assert fixed[0] == 200
    assert fixed[2] == b'hello!'
    assert chunked[0] == 200
    assert chunked[2] == b'hello!'
    assert unmatched[0] == 413


async def test_http1_request_policy_selects_before_100_continue() -> None:
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})
            return
        body = await read_http_request_body(receive)
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': body})

    config = Config(
        bind='127.0.0.1:0',
        limit_request_body_size=4,
        request_policies=(
            RequestPolicy(
                path='/upload',
                limit_request_body_size=0,
                timeout_request_body_idle=0,
                timeout_h2_response_stall=0,
            ),
        ),
    )
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'POST /upload?source=client HTTP/1.1\r\n'
                b'Host: localhost\r\nContent-Length: 6\r\n'
                b'Expect: 100-continue\r\nConnection: close\r\n\r\n'
            )
            await writer.drain()
            interim = await asyncio.wait_for(reader.readline(), timeout=5)
            interim_end = await asyncio.wait_for(reader.readline(), timeout=5)
            writer.write(b'hello!')
            await writer.drain()
            status, _headers, body, _trailers = await asyncio.wait_for(
                read_http1_response(reader),
                timeout=5,
            )
        finally:
            writer.close()
            await writer.wait_closed()

    assert interim == b'HTTP/1.1 100 Continue\r\n'
    assert interim_end == b'\r\n'
    assert status == 200
    assert body == b'hello!'


async def test_http1_request_policy_owns_body_idle_timeout() -> None:
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})
            return
        body = bytearray()
        while True:
            message = await receive()
            if message['type'] == 'http.disconnect':
                return
            assert message['type'] == 'http.request', message
            body.extend(message.get('body', b''))
            if not message.get('more_body', False):
                break
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': bytes(body)})

    config = Config(
        bind='127.0.0.1:0',
        timeout_request_body_idle=0.12,
        request_policies=(
            RequestPolicy(
                path='/slow',
                limit_request_body_size=0,
                timeout_request_body_idle=0.8,
                timeout_h2_response_stall=0,
            ),
        ),
    )
    async with running_server(app, config) as server:
        port = server_port(server)
        slow_reader, slow_writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            slow_writer.write(
                b'POST /slow HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n'
                b'Connection: close\r\n\r\na'
            )
            await slow_writer.drain()
            await asyncio.sleep(0.35)
            slow_writer.write(b'b')
            await slow_writer.drain()
            slow_status, _headers, slow_body, _trailers = await asyncio.wait_for(
                read_http1_response(slow_reader),
                timeout=5,
            )
        finally:
            slow_writer.close()
            await slow_writer.wait_closed()

        ordinary_reader, ordinary_writer = await asyncio.open_connection(
            '127.0.0.1', port
        )
        try:
            ordinary_writer.write(
                b'POST /ordinary HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n'
                b'Connection: close\r\n\r\na'
            )
            await ordinary_writer.drain()
            ordinary_eof = await asyncio.wait_for(ordinary_reader.read(), timeout=5)
        finally:
            ordinary_writer.close()
            await ordinary_writer.wait_closed()

    assert slow_status == 200
    assert slow_body == b'ab'
    assert ordinary_eof == b''


async def test_http1_connect_stream_uses_the_global_body_cap() -> None:
    async def app(_scope, _receive, _send):
        raise AssertionError('oversized request should be rejected before the app')

    config = Config(
        bind='127.0.0.1:0',
        grpc=True,
        limit_request_body_size=4,
        timeout_request_body_idle=0.05,
    )
    request = (
        b'POST /connect HTTP/1.1\r\n'
        b'Host: localhost\r\n'
        b'Content-Type: application/connect+proto\r\n'
        b'Content-Length: 6\r\n'
        b'Connection: close\r\n\r\n'
        b'abcdef'
    )
    async with running_server(app, config) as server:
        status, headers, body, _trailers = await http1_request(
            port=server_port(server),
            request=request,
        )

    assert status == 413
    assert headers[b'connection'] == b'close'
    assert body == b''


async def test_http1_native_grpc_is_rejected_even_with_an_unlimited_path_policy() -> (
    None
):
    async def app(_scope, _receive, _send):
        raise AssertionError('disabled native gRPC should be rejected before the app')

    config = Config(
        bind='127.0.0.1:0',
        request_policies=(
            RequestPolicy(
                path='/rpc',
                limit_request_body_size=0,
                timeout_request_body_idle=0,
                timeout_h2_response_stall=0,
            ),
        ),
    )
    async with running_server(app, config) as server:
        status, headers, body, _trailers = await http1_request(
            port=server_port(server),
            request=(
                b'POST /rpc HTTP/1.1\r\n'
                b'Host: localhost\r\n'
                b'Content-Type: application/grpc\r\n'
                b'Content-Length: 0\r\n'
                b'Connection: close\r\n\r\n'
            ),
        )

    assert status == 415
    assert headers[b'connection'] == b'close'
    assert body == b''


async def test_h2c_native_grpc_upgrade_is_rejected_before_switching_protocols() -> None:
    async def app(_scope, _receive, _send):
        raise AssertionError('disabled native gRPC should be rejected before the app')

    config = Config(
        bind='127.0.0.1:0',
        grpc=False,
        request_policies=(
            RequestPolicy(
                path='/rpc',
                limit_request_body_size=0,
                timeout_request_body_idle=0,
                timeout_h2_response_stall=0,
            ),
        ),
    )
    async with running_server(app, config) as server:
        status, headers, body, _trailers = await http1_request(
            port=server_port(server),
            request=(
                b'POST /rpc HTTP/1.1\r\n'
                b'Host: localhost\r\n'
                b'Connection: Upgrade, HTTP2-Settings\r\n'
                b'Upgrade: h2c\r\n'
                b'HTTP2-Settings: AAMAAABk\r\n'
                b'Content-Type: application/grpc\r\n'
                b'Content-Length: 0\r\n\r\n'
            ),
        )

    assert status == 415
    assert b'upgrade' not in headers
    assert body == b''


async def test_http1_body_limit_closes_connection_before_buffered_bytes_are_reparsed() -> (
    None
):
    seen = []
    app_started = asyncio.Event()
    disconnected = asyncio.Event()

    async def app(scope, receive, send):
        seen.append((scope['method'], scope['path']))
        app_started.set()
        while True:
            message = await receive()
            if message['type'] == 'http.disconnect':
                disconnected.set()
                return
            assert message['type'] == 'http.request', message
            if not message.get('more_body', False):
                break
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': scope['path'].encode()})

    config = Config(bind='127.0.0.1:0', limit_request_body_size=4)
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                (
                    f'POST /first HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n'
                    'Transfer-Encoding: chunked\r\n\r\n'
                ).encode()
            )
            await writer.drain()
            # Wait for the application to own the request before the oversized
            # chunk arrives. Without this the rejection races the app task's
            # first step, which only wins on interpreters that start tasks
            # eagerly (CPython >= 3.12) -- see `eager` in src/pyloop.rs.
            await asyncio.wait_for(app_started.wait(), timeout=5)
            writer.write(
                (
                    '2a\r\n'
                    f'GET /smuggled HTTP/1.1\r\nHost: 127.0.0.1:{server_port(server)}\r\n\r\n'
                    '0\r\n\r\n'
                ).encode()
            )
            await writer.drain()
            status, headers, body, _trailers = await asyncio.wait_for(
                read_http1_response(reader),
                timeout=5,
            )
            trailing = await asyncio.wait_for(reader.read(), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    assert status == 413
    assert headers[b'connection'] == b'close'
    assert body == b''
    assert trailing == b''
    assert seen == [('POST', '/first')]
    assert disconnected.is_set()


async def test_upgrade_header_is_a_list_of_protocols() -> None:
    """
    RFC 9110 section 7.8 makes Upgrade a list in order of preference, so a
    client that also offers a protocol h2corn does not speak has still asked
    for the one it does.
    """

    async def app(scope, receive, send):
        assert scope['type'] == 'websocket'
        assert await receive() == {'type': 'websocket.connect'}
        await send({'type': 'websocket.accept'})
        await send({'type': 'websocket.close'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'GET /ws HTTP/1.1\r\n'
                b'Host: localhost\r\n'
                b'Connection: Upgrade\r\n'
                b'Upgrade: websocket, unknown/1.0\r\n'
                b'Sec-WebSocket-Version: 13\r\n'
                b'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n'
                b'\r\n'
            )
            await writer.drain()
            status, headers, _body, _trailers = await read_http1_response(reader)
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    assert status == 101
    assert headers[b'sec-websocket-accept'] == b's3pPLMBiTxaQ9kYGzzhZRbK+xOo='


async def test_head_with_trailers_writes_no_body_framing() -> None:
    """
    A response with no content has no trailer section to put trailers in.
    Waiting for them opened a chunked body, and HTTP/1 wrote a terminator
    and trailer lines into a response the client reads as bodyless — so the
    next response on a pipelined connection began mid-frame.
    """

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'trailer', b'x-finished')],
            'trailers': True,
        })
        await send({'type': 'http.response.body', 'body': b'hello'})
        await send({
            'type': 'http.response.trailers',
            'headers': [(b'x-finished', b'yes')],
        })

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            # HEAD then GET on one connection: any stray body framing from
            # the first shows up as corruption at the start of the second.
            writer.write(
                b'HEAD / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n\r\n'
                b'GET / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n'
                b'Connection: close\r\n\r\n'
            )
            await writer.drain()
            (
                head_status,
                head_headers,
                head_body,
                head_trailers,
            ) = await read_http1_response(reader, head_only=True)
            (
                get_status,
                _get_headers,
                get_body,
                get_trailers,
            ) = await read_http1_response(reader)
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    assert (head_status, head_body, head_trailers) == (200, b'', [])
    # The head still describes what a GET would return.
    assert head_headers.get(b'content-length') == b'5'
    assert b'transfer-encoding' not in head_headers
    # The GET that followed was read cleanly, so nothing leaked between them.
    assert (get_status, get_body) == (200, b'hello')
    assert get_trailers == [(b'x-finished', b'yes')]


@pytest.mark.parametrize(
    ('method', 'status', 'target', 'expected_status', 'content_length'),
    [
        ('HEAD', 200, 'file', 200, b'8'),
        ('HEAD', 200, 'missing', 404, None),
        ('HEAD', 200, '.', 403, None),
        ('GET', 204, 'file', 204, None),
        ('GET', 304, 'file', 304, b'8'),
    ],
)
async def test_suppressed_pathsend_with_trailers_writes_no_body_framing(
    tmp_path: Path,
    method: str,
    status: int,
    target: str,
    expected_status: int,
    content_length: bytes | None,
) -> None:
    payload = b'pathsend'
    (tmp_path / 'file').write_bytes(payload)

    async def app(scope, receive, send):
        if scope['path'] == '/second':
            await send({'type': 'http.response.start', 'status': 200, 'headers': []})
            await send({'type': 'http.response.body', 'body': payload})
            return
        await send({
            'type': 'http.response.start',
            'status': status,
            'headers': [(b'content-length', b'42'), (b'trailer', b'x-finished')],
            'trailers': True,
        })
        await send({'type': 'http.response.pathsend', 'path': str(tmp_path / target)})
        await send({
            'type': 'http.response.trailers',
            'headers': [(b'x-finished', b'yes')],
        })

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                method.encode() + b' / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n\r\n'
                b'GET /second HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n'
                b'Connection: close\r\n\r\n'
            )
            await writer.drain()
            (
                head_status,
                head_headers,
                head_body,
                head_trailers,
            ) = await read_http1_response(
                reader, head_only=method == 'HEAD' or status == 304
            )
            (
                get_status,
                _get_headers,
                get_body,
                get_trailers,
            ) = await read_http1_response(reader)
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    assert (head_status, head_body, head_trailers) == (expected_status, b'', [])
    assert head_headers.get(b'content-length') == content_length
    assert b'transfer-encoding' not in head_headers
    assert (get_status, get_body) == (200, payload)
    assert get_trailers == []


@pytest.mark.skipif(
    sys.platform == 'win32', reason='requires POSIX inherited-listener semantics'
)
async def test_rolling_pathsend_eof_closes_http1_connection(tmp_path: Path) -> None:
    file_path = tmp_path / 'truncated-pathsend.bin'
    file_path.write_bytes(b'x' * (900 * 1024))

    async def app(scope, _receive, send):
        if scope['path'] == '/second':
            await send({'type': 'http.response.start', 'status': 200, 'headers': []})
            await send({'type': 'http.response.body', 'body': b'SECOND-MARKER'})
            return
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.pathsend', 'path': str(file_path)})

    loop = asyncio.get_running_loop()
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    with listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Accepted sockets inherit this. Without it the server can push the
        # whole 900 KiB into its own send buffer before the truncation lands,
        # and then the connection is legitimately reused -- the test would be
        # racing h2corn's I/O threads rather than testing short-file teardown.
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        listener.bind(('127.0.0.1', 0))
        listener.listen(16)
        config = Config(bind=(f'fd://{listener.fileno()}',), lifespan='off')
        port = listener.getsockname()[1]

        async with running_server(app, config):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setblocking(False)
            try:
                await loop.sock_connect(sock, ('127.0.0.1', port))
                await loop.sock_sendall(sock, b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
                # Read the head one byte at a time on a raw socket. A stream
                # transport would keep draining the body in the background
                # whenever the loop turns, which is the other half of the race.
                head = b''
                while not head.endswith(b'\r\n\r\n'):
                    chunk = await asyncio.wait_for(loop.sock_recv(sock, 1), timeout=5)
                    assert chunk, 'server closed before the response head'
                    head += chunk
                assert b'content-length: 921600\r\n' in head.lower()

                # The response has been admitted with the old length.  Truncate
                # only after its headers prove that admission happened.
                os.truncate(file_path, 0)
                await loop.sock_sendall(
                    sock,
                    b'GET /second HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n',
                )
                remainder = b''
                try:
                    while True:
                        chunk = await asyncio.wait_for(
                            loop.sock_recv(sock, 65536), timeout=5
                        )
                        if not chunk:
                            break
                        remainder += chunk
                except ConnectionResetError:
                    pass
            finally:
                sock.close()

    assert b'HTTP/1.1 200 OK' not in remainder
    assert b'SECOND-MARKER' not in remainder


@pytest.mark.parametrize(
    ('method', 'status', 'declared', 'content_length'),
    [
        # An application can suppress the representation itself. Its absence
        # tells us nothing about the length of the corresponding GET or 200.
        ('HEAD', 200, None, None),
        ('HEAD', 200, b'0', b'0'),
        ('HEAD', 200, b'7', b'7'),
        ('GET', 304, None, None),
        ('GET', 304, b'7', b'7'),
        ('GET', 204, b'7', None),
        ('GET', 205, b'7', b'0'),
        ('GET', 200, None, b'0'),
    ],
)
@pytest.mark.parametrize('send_body', [True, False], ids=['body', 'start-only'])
async def test_http1_empty_response_content_length(
    method: str,
    status: int,
    declared: bytes | None,
    content_length: bytes | None,
    send_body: bool,
) -> None:
    async def app(_scope, _receive, send):
        await send({
            'type': 'http.response.start',
            'status': status,
            'headers': [] if declared is None else [(b'content-length', declared)],
        })
        if send_body:
            await send({'type': 'http.response.body', 'body': b''})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        response_status, headers, body, trailers = await http1_request(
            port=server_port(server),
            request=f'{method} / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n'.encode(),
            head_only=method == 'HEAD',
        )

    assert response_status == status
    assert headers.get(b'content-length') == content_length
    assert b'transfer-encoding' not in headers
    assert body == b''
    assert trailers == []


async def test_head_trailers_sent_after_the_response_completed_do_not_fail() -> None:
    """
    A HEAD response is complete once its headers are written, but the
    application declared trailers and is entitled to send them. Closing the
    stream at completion made that `send()` raise `SendAfterClose`, which
    killed the connection and took the next pipelined response with it.

    The race is made deterministic here: the application does not send its
    trailers until the test has already read the whole HEAD response, so the
    response is provably finished first.
    """
    head_response_read = asyncio.Event()
    trailer_send_error: list[str] = []

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'trailer', b'x-finished')],
            'trailers': True,
        })
        await send({'type': 'http.response.body', 'body': b'hello'})
        if scope['method'] == 'HEAD':
            await head_response_read.wait()
        try:
            await send({
                'type': 'http.response.trailers',
                'headers': [(b'x-finished', b'yes')],
            })
        except Exception as exc:
            trailer_send_error.append(f'{type(exc).__name__}: {exc}')

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(b'HEAD / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n\r\n')
            await writer.drain()
            head_status, _headers, head_body, _trailers = await read_http1_response(
                reader, head_only=True
            )
            # The HEAD response is fully read, so the response has completed
            # before the application is released to send its trailers.
            head_response_read.set()

            writer.write(
                b'GET / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n'
                b'Connection: close\r\n\r\n'
            )
            await writer.drain()
            get_status, _, get_body, get_trailers = await read_http1_response(reader)
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    assert (head_status, head_body) == (200, b'')
    assert trailer_send_error == [], 'declared trailers were refused after completion'
    # The connection survived, so the next request on it was answered.
    assert (get_status, get_body) == (200, b'hello')
    assert get_trailers == [(b'x-finished', b'yes')]


async def test_http1_trailers_with_a_declared_length_do_not_desync_the_connection() -> (
    None
):
    """
    RFC 9110 section 6.5.1 allows a trailer section only under a framing that
    supports one; in HTTP/1.1 that is chunked.

    An application that declared ``content-length`` *and* asked for trailers
    used to get a length-framed response with a chunked terminator appended
    after it.  The client frames the body by length and then reads
    ``0\\r\\nx-finished: yes\\r\\n\\r\\n`` as the start-line of the next
    response -- response splitting on a shared keep-alive connection.  So the
    property under test is the *second* response, not the first one's headers.
    """

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            # The declared length is what used to win the framing decision.
            'headers': [(b'content-length', b'5')],
            'trailers': True,
        })
        await send({'type': 'http.response.body', 'body': b'hello'})
        await send({
            'type': 'http.response.trailers',
            'headers': [(b'x-finished', b'yes')],
        })

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        port = server_port(server)
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            head = f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nTE: trailers\r\n\r\n'
            # Both requests go out before either response is read, so a
            # desynchronised first response corrupts the second.
            writer.write(head.encode() * 2)
            await writer.drain()

            status, headers, body, trailers = await read_http1_response(reader)
            assert status == 200
            assert headers.get(b'transfer-encoding') == b'chunked'
            assert b'content-length' not in headers, (
                'a trailer section cannot be framed by length'
            )
            assert body == b'hello'
            assert trailers == [(b'x-finished', b'yes')]

            second_status, _, second_body, _ = await read_http1_response(reader)
            assert second_status == 200, (
                'the chunked terminator was read as the next response'
            )
            assert second_body == b'hello'
        finally:
            writer.close()
            with suppress(Exception):
                await writer.wait_closed()


@pytest.mark.parametrize('version', ['HTTP/1.0', 'HTTP/1.4'])
async def test_http1_unsupported_minor_version_is_a_bad_request(version: str) -> None:
    """
    RFC 9110 section 15.6.6 scopes 505 to the *major* version, and h2corn
    supports major version 1.  It does not serve HTTP/1.0 -- that needs a
    second framing regime -- but refusing with 505 misstated the reason.
    """

    async def app(scope, receive, send):  # pragma: no cover - never reached
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        port = server_port(server)
        status, _, _, _ = await asyncio.wait_for(
            http1_request(
                port=port,
                request=f'GET / {version}\r\nHost: 127.0.0.1:{port}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 400


async def test_http1_ignores_one_empty_line_before_the_request_line() -> None:
    """
    RFC 9112 section 2.2: a server should ignore at least one empty line
    received before the request-line.  Clients have historically left a stray
    CRLF after a request body; dropping the connection over it was the least
    robust answer available.
    """

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        port = server_port(server)
        status, _, body, _ = await asyncio.wait_for(
            http1_request(
                port=port,
                request=f'\r\nGET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n'.encode(),
            ),
            timeout=5,
        )

    assert status == 200
    assert body == b'ok'

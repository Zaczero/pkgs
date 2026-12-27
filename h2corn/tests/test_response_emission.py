import asyncio
from contextlib import suppress

import h2.events
import pytest
from h2corn import Config, SendAfterCloseError

from tests._support import (
    h2_request_with_headers,
    http1_request,
    open_h2_connection,
    read_h2_response,
    read_http1_response,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio


async def _response(
    protocol: str,
    port: int,
    path: str = '/',
    *,
    method: str = 'GET',
    h1_close: bool = True,
    h1_bodyless: bool = False,
    h2_max_header_list_size: int | None = None,
) -> tuple[int, dict[bytes, bytes], bytes]:
    if protocol == 'h1':
        connection = b'Connection: close\r\n' if h1_close else b''
        status, headers, body, trailers = await http1_request(
            port=port,
            request=(
                f'{method} {path} HTTP/1.1\r\nHost: x\r\n'.encode()
                + connection
                + b'\r\n'
            ),
            head_only=h1_bodyless,
        )
        assert trailers == []
        return status, headers, body

    reader, writer, conn, authority = await open_h2_connection(
        port=port, max_header_list_size=h2_max_header_list_size
    )
    try:
        stream_id = conn.get_next_available_stream_id()
        conn.send_headers(
            stream_id,
            [
                (b':method', method.encode()),
                (b':scheme', b'http'),
                (b':authority', authority),
                (b':path', path.encode()),
            ],
            end_stream=True,
        )
        writer.write(conn.data_to_send())
        await writer.drain()
        status = None
        headers: dict[bytes, bytes] = {}
        body = bytearray()
        while True:
            data = await asyncio.wait_for(reader.read(65535), timeout=5)
            assert data, 'response stream closed before END_STREAM'
            for event in conn.receive_data(data):
                if isinstance(event, h2.events.ResponseReceived):
                    status = int(dict(event.headers)[b':status'])
                    headers = {
                        name: value
                        for name, value in event.headers
                        if name != b':status'
                    }
                elif isinstance(event, h2.events.DataReceived):
                    body.extend(event.data)
                    conn.acknowledge_received_data(
                        event.flow_controlled_length, event.stream_id
                    )
                elif isinstance(event, h2.events.StreamReset):
                    pytest.fail(f'unexpected response reset: {event.error_code}')
                elif isinstance(event, h2.events.StreamEnded):
                    assert event.stream_id == stream_id
                    assert status is not None
                    return status, headers, bytes(body)
            pending = conn.data_to_send()
            if pending:
                writer.write(pending)
                await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def _send_h2_pair(
    *,
    port: int,
    first_path: bytes,
    second_path: bytes = b'/sibling',
    ping: bytes | None = None,
    first_body_received: asyncio.Event | None = None,
    first_reset: asyncio.Event | None = None,
) -> tuple[dict[int, int], dict[int, bytes], set[int], set[bytes]]:
    reader, writer, conn, authority = await open_h2_connection(port=port)
    try:
        first = conn.get_next_available_stream_id()
        conn.send_headers(
            first,
            [
                (b':method', b'GET'),
                (b':scheme', b'http'),
                (b':authority', authority),
                (b':path', first_path),
            ],
            end_stream=True,
        )
        second = conn.get_next_available_stream_id()
        conn.send_headers(
            second,
            [
                (b':method', b'GET'),
                (b':scheme', b'http'),
                (b':authority', authority),
                (b':path', second_path),
            ],
            end_stream=True,
        )
        if ping is not None:
            conn.ping(ping)
        writer.write(conn.data_to_send())
        await writer.drain()

        statuses: dict[int, int] = {}
        bodies: dict[int, bytes] = {}
        chunks: dict[int, bytearray] = {first: bytearray(), second: bytearray()}
        resets: set[int] = set()
        ended: set[int] = set()
        ping_acks: set[bytes] = set()
        while (
            (first not in resets and first not in ended)
            or second not in ended
            or (ping is not None and ping not in ping_acks)
        ):
            data = await asyncio.wait_for(reader.read(65535), timeout=5)
            assert data, 'one failed response must not close an HTTP/2 connection'
            for event in conn.receive_data(data):
                if isinstance(event, h2.events.ResponseReceived):
                    statuses[event.stream_id] = int(dict(event.headers)[b':status'])
                elif isinstance(event, h2.events.DataReceived):
                    chunks[event.stream_id].extend(event.data)
                    if event.stream_id == first and first_body_received is not None:
                        first_body_received.set()
                    conn.acknowledge_received_data(
                        event.flow_controlled_length, event.stream_id
                    )
                elif isinstance(event, h2.events.StreamEnded):
                    ended.add(event.stream_id)
                    bodies[event.stream_id] = bytes(chunks[event.stream_id])
                elif isinstance(event, h2.events.StreamReset):
                    resets.add(event.stream_id)
                    if event.stream_id == first and first_reset is not None:
                        first_reset.set()
                elif isinstance(event, h2.events.ConnectionTerminated):
                    pytest.fail('one response error terminated the HTTP/2 connection')
                elif isinstance(event, h2.events.PingAckReceived):
                    ping_acks.add(event.ping_data)
            pending = conn.data_to_send()
            if pending:
                writer.write(pending)
                await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()

    return statuses, bodies, resets, ping_acks


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_unsupported_message_type_allows_caught_response_fallback(
    protocol: str,
) -> None:
    caught = []

    async def app(scope, receive, send):
        try:
            await send({'type': 'http.response.unknown'})
        except ValueError as error:
            caught.append(str(error))
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'fallback'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, _headers, body = await _response(protocol, server_port(server))

    assert len(caught) == 1
    assert 'http.response.unknown' in caught[0]
    assert (status, body) == (200, b'fallback')


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_informational_start_is_rejected_and_caught_fallback_is_complete(
    protocol: str,
) -> None:
    caught = []

    async def app(scope, receive, send):
        try:
            await send({'type': 'http.response.start', 'status': 103, 'headers': []})
        except ValueError:
            caught.append(scope['path'])
            await send({'type': 'http.response.start', 'status': 418, 'headers': []})
            await send({'type': 'http.response.body', 'body': b'fallback'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, _headers, body = await _response(protocol, server_port(server))

    assert caught == ['/']
    assert (status, body) == (418, b'fallback')


async def test_informational_start_does_not_desynchronise_http1_pipeline() -> None:
    seen = []

    async def app(scope, receive, send):
        seen.append(scope['path'])
        if scope['path'] == '/first':
            try:
                await send({
                    'type': 'http.response.start',
                    'status': 103,
                    'headers': [],
                })
            except ValueError:
                await send({
                    'type': 'http.response.start',
                    'status': 418,
                    'headers': [],
                })
                await send({'type': 'http.response.body', 'body': b'first'})
            return
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'second'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'GET /first HTTP/1.1\r\nHost: x\r\n\r\n'
                b'GET /second HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n'
            )
            await writer.drain()
            first = await read_http1_response(reader)
            second = await read_http1_response(reader)
        finally:
            writer.close()
            await writer.wait_closed()

    assert (first[0], first[2]) == (418, b'first')
    assert (second[0], second[2]) == (200, b'second')
    assert seen == ['/first', '/second']


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_response_headers_drop_surrounding_spaces_and_tabs(protocol: str) -> None:
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [
                (b'content-security-policy', b"default-src 'self' "),
                (b'content-length', b' \t3\t '),
                (b'connection', b' close '),
                (b'transfer-encoding', b' chunked '),
                (b'x-empty', b' \t '),
            ],
        })
        await send({'type': 'http.response.body', 'body': b'a', 'more_body': True})
        await send({'type': 'http.response.body', 'body': b'bc'})

    config = Config(
        bind='127.0.0.1:0', lifespan='off', response_headers=('x-default: \tyes \t',)
    )
    async with running_server(app, config) as server:
        status, headers, body = await _response(
            protocol, server_port(server), h1_close=False
        )

    assert (status, body) == (200, b'abc')
    assert headers[b'content-security-policy'] == b"default-src 'self'"
    assert headers[b'content-length'] == b'3'
    assert headers[b'x-empty'] == b''
    assert headers[b'x-default'] == b'yes'
    assert b'transfer-encoding' not in headers
    assert headers.get(b'connection') == (b'close' if protocol == 'h1' else None)


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_response_trailers_drop_surrounding_spaces_and_tabs(
    protocol: str,
) -> None:
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'trailer', b'x-checksum')],
            'trailers': True,
        })
        await send({'type': 'http.response.body', 'body': b'abc'})
        await send({
            'type': 'http.response.trailers',
            'headers': [(b'x-checksum', b' \tabc\t ')],
        })

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        port = server_port(server)
        if protocol == 'h1':
            status, _, body, trailers = await http1_request(
                port=port,
                request=(
                    b'GET / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n'
                    b'Connection: TE, close\r\n\r\n'
                ),
            )
        else:
            status, _, body, trailers = await h2_request_with_headers(
                port=port, extra_headers=[(b'te', b'trailers')]
            )

    assert (status, body, trailers) == (200, b'abc', [(b'x-checksum', b'abc')])


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_streaming_declared_content_length_is_preserved_and_exact(
    protocol: str,
) -> None:
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [
                (b'Content-Type', b'text/plain'),
                (b'Content-Length', b'3'),
            ],
        })
        await send({'type': 'http.response.body', 'body': b'a', 'more_body': True})
        await send({'type': 'http.response.body', 'body': b'bc'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, headers, body = await _response(protocol, server_port(server))

    assert (status, body) == (200, b'abc')
    assert headers[b'content-type'] == b'text/plain'
    assert headers[b'content-length'] == b'3'
    if protocol == 'h1':
        assert b'transfer-encoding' not in headers
    else:
        assert all(name == name.lower() for name in headers)


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_application_transfer_encoding_is_absent_and_server_frames_response(
    protocol: str,
) -> None:
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'transfer-encoding', b'gzip')],
        })
        await send({'type': 'http.response.body', 'body': b'a', 'more_body': True})
        await send({'type': 'http.response.body', 'body': b'bc'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, headers, body = await _response(protocol, server_port(server))

    assert (status, body) == (200, b'abc')
    assert (
        b'transfer-encoding' not in headers
        or headers[b'transfer-encoding'] == b'chunked'
    )
    if protocol == 'h1':
        assert headers[b'transfer-encoding'] == b'chunked'


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize(
    'content_lengths',
    [[b'0'], [b'1'], [b'1048576'], [b'0', b'1']],
)
async def test_205_replaces_every_application_content_length_with_zero(
    protocol: str, content_lengths: list[bytes]
) -> None:
    # 205 carries no content, but RFC 9112 section 6.3 does not make it
    # bodyless by status alone: without a length field the message is
    # delimited by connection close, which desynchronizes a keep-alive
    # connection. The transport owns the value and it is always zero.
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 205,
            'headers': [(b'content-length', value) for value in content_lengths],
        })
        await send({'type': 'http.response.body', 'body': b''})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, headers, body = await _response(protocol, server_port(server))

    assert (status, body) == (205, b'')
    assert headers[b'content-length'] == b'0'


async def test_205_does_not_desynchronize_a_pipelined_keep_alive_connection() -> None:
    async def app(scope, receive, send):
        status = 205 if scope['path'] == '/reset' else 200
        body = b'' if status == 205 else b'SECOND-MARKER'
        await send({
            'type': 'http.response.start',
            'status': status,
            'headers': [],
        })
        await send({'type': 'http.response.body', 'body': body})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        writer.write(
            b'GET /reset HTTP/1.1\r\nhost: localhost\r\n\r\n'
            b'GET /second HTTP/1.1\r\nhost: localhost\r\n\r\n'
        )
        await writer.drain()
        try:
            raw = await asyncio.wait_for(reader.readuntil(b'SECOND-MARKER'), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    first, _, second = raw.partition(b'\r\n\r\n')
    assert first.startswith(b'HTTP/1.1 205 ')
    assert b'content-length: 0' in first.lower()
    # Without framing on the 205, a client reads this entire response as the
    # 205's body and every later response on the connection is misparsed.
    assert second.startswith(b'HTTP/1.1 200 ')
    assert second.endswith(b'SECOND-MARKER')


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize(
    ('method', 'status'),
    [('GET', 204), ('GET', 205), ('GET', 304), ('HEAD', 200)],
)
async def test_bodyless_responses_never_emit_application_body(
    protocol: str, method: str, status: int
) -> None:
    payload = b'body that must not reach the peer'

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': status,
            'headers': [(b'content-length', str(len(payload)).encode())],
        })
        await send({'type': 'http.response.body', 'body': payload})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        actual_status, _headers, body = await _response(
            protocol,
            server_port(server),
            method=method,
            h1_bodyless=method == 'HEAD' or status in {204, 205, 304},
        )

    assert (actual_status, body) == (status, b'')


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_response_accepts_a_one_megabyte_header_value(protocol: str) -> None:
    value = b'x' * (1 << 20)

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'x-one-megabyte', value), (b'content-length', b'0')],
        })
        await send({'type': 'http.response.body', 'body': b''})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        if protocol == 'h1':
            reader, writer = await asyncio.open_connection(
                '127.0.0.1', server_port(server), limit=2 << 20
            )
            try:
                writer.write(b'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n')
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), timeout=5)
            finally:
                writer.close()
                await writer.wait_closed()
            assert b'x-one-megabyte: ' + value + b'\r\n' in head
        else:
            status, headers, body = await _response(
                protocol,
                server_port(server),
                h2_max_header_list_size=2 << 20,
            )
            assert (status, body) == (200, b'')
            assert headers[b'x-one-megabyte'] == value


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_streaming_response_drains_before_the_app_waits(protocol: str) -> None:
    release = asyncio.Event()

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'first', 'more_body': True})
        await release.wait()
        await send({'type': 'http.response.body', 'body': b'second'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        port = server_port(server)
        if protocol == 'h1':
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            try:
                writer.write(b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), timeout=5)
                first = await asyncio.wait_for(reader.readexactly(10), timeout=5)
                release.set()
                tail = await asyncio.wait_for(reader.readexactly(16), timeout=5)
            finally:
                writer.close()
                await writer.wait_closed()

            assert b'transfer-encoding: chunked\r\n' in head.lower()
            assert first == b'5\r\nfirst\r\n'
            assert tail == b'6\r\nsecond\r\n0\r\n\r\n'
        else:
            reader, writer, conn, authority = await open_h2_connection(port=port)
            stream_id = conn.get_next_available_stream_id()
            conn.send_headers(
                stream_id,
                [
                    (b':method', b'GET'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/'),
                ],
                end_stream=True,
            )
            writer.write(conn.data_to_send())
            await writer.drain()
            status = None
            body = bytearray()
            try:
                while True:
                    data = await asyncio.wait_for(reader.read(65535), timeout=5)
                    assert data, 'response stream closed before END_STREAM'
                    for event in conn.receive_data(data):
                        if isinstance(event, h2.events.ResponseReceived):
                            status = int(dict(event.headers)[b':status'])
                        elif isinstance(event, h2.events.DataReceived):
                            body.extend(event.data)
                            conn.acknowledge_received_data(
                                event.flow_controlled_length, event.stream_id
                            )
                            if bytes(body) == b'first':
                                release.set()
                        elif isinstance(event, h2.events.StreamEnded):
                            assert event.stream_id == stream_id
                            break
                    else:
                        pending = conn.data_to_send()
                        if pending:
                            writer.write(pending)
                            await writer.drain()
                        continue
                    break
            finally:
                writer.close()
                await writer.wait_closed()

            assert status == 200
            assert body == b'firstsecond'


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_send_after_a_real_response_close_raises(protocol: str) -> None:
    attempt_late_send = asyncio.Event()
    late_send_finished = asyncio.Event()
    errors: list[str] = []

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'complete'})
        await attempt_late_send.wait()
        try:
            await send({'type': 'http.response.body', 'body': b'must fail'})
        except OSError as error:
            errors.append(str(error))
        finally:
            late_send_finished.set()

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        port = server_port(server)
        if protocol == 'h1':
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            try:
                writer.write(b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
                await writer.drain()
                status, _headers, body, trailers = await read_http1_response(reader)
                attempt_late_send.set()
                await asyncio.wait_for(late_send_finished.wait(), timeout=5)
            finally:
                writer.close()
                await writer.wait_closed()

            assert (status, body, trailers) == (200, b'complete', [])
        else:
            reader, writer, conn, authority = await open_h2_connection(port=port)
            stream_id = conn.get_next_available_stream_id()
            conn.send_headers(
                stream_id,
                [
                    (b':method', b'GET'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/'),
                ],
                end_stream=True,
            )
            writer.write(conn.data_to_send())
            await writer.drain()
            status = None
            body = bytearray()
            ended = False
            try:
                while not ended:
                    data = await asyncio.wait_for(reader.read(65535), timeout=5)
                    assert data, 'response stream closed before END_STREAM'
                    for event in conn.receive_data(data):
                        if isinstance(event, h2.events.ResponseReceived):
                            status = int(dict(event.headers)[b':status'])
                        elif isinstance(event, h2.events.DataReceived):
                            body.extend(event.data)
                            conn.acknowledge_received_data(
                                event.flow_controlled_length, event.stream_id
                            )
                        elif isinstance(event, h2.events.StreamEnded):
                            assert event.stream_id == stream_id
                            ended = True
                    pending = conn.data_to_send()
                    if pending:
                        writer.write(pending)
                        await writer.drain()
                attempt_late_send.set()
                await asyncio.wait_for(late_send_finished.wait(), timeout=5)
            finally:
                writer.close()
                await writer.wait_closed()

            assert (status, bytes(body)) == (200, b'complete')

    assert len(errors) == 1
    assert 'stream closed' in errors[0]


async def test_an_uncaught_late_send_is_not_reported_as_an_app_failure(
    capfd: pytest.CaptureFixture[str],
) -> None:
    """The server must not log the exception the server itself raised.

    A late send is deterministically after closure here -- the client has read
    the whole response before the app is released -- so `send()` really does
    raise. The application does not catch it, and ASGI still says this is not
    an application failure to report.
    """
    attempt_late_send = asyncio.Event()
    late_send_finished = asyncio.Event()

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'complete'})
        await attempt_late_send.wait()
        try:
            # Uncaught on purpose: it propagates out of the app task.
            await send({'type': 'http.response.body', 'body': b'too late'})
        finally:
            late_send_finished.set()

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
            await writer.drain()
            status, _headers, body, _trailers = await read_http1_response(reader)
            attempt_late_send.set()
            await asyncio.wait_for(late_send_finished.wait(), timeout=5)
        finally:
            writer.close()
            await writer.wait_closed()

    assert (status, body) == (200, b'complete')
    assert 'request failed:' not in capfd.readouterr().err


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_delayed_pathsend_is_not_lost(protocol: str, tmp_path) -> None:
    path = tmp_path / 'delayed-pathsend.txt'
    payload = b'delayed pathsend payload'
    path.write_bytes(payload)
    start_sent = asyncio.Event()
    release_pathsend = asyncio.Event()

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        start_sent.set()
        await release_pathsend.wait()
        await send({'type': 'http.response.pathsend', 'path': str(path)})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        port = server_port(server)
        if protocol == 'h1':
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            try:
                writer.write(b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
                await writer.drain()
                await asyncio.wait_for(start_sent.wait(), timeout=5)
                release_pathsend.set()
                status, _headers, body, trailers = await read_http1_response(reader)
            finally:
                writer.close()
                await writer.wait_closed()

            assert (status, body, trailers) == (200, payload, [])
        else:
            reader, writer, conn, authority = await open_h2_connection(port=port)
            stream_id = conn.get_next_available_stream_id()
            conn.send_headers(
                stream_id,
                [
                    (b':method', b'GET'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/'),
                ],
                end_stream=True,
            )
            writer.write(conn.data_to_send())
            await writer.drain()
            await asyncio.wait_for(start_sent.wait(), timeout=5)
            release_pathsend.set()
            status = None
            body = bytearray()
            ended = False
            try:
                while not ended:
                    data = await asyncio.wait_for(reader.read(65535), timeout=5)
                    assert data, 'response stream closed before END_STREAM'
                    for event in conn.receive_data(data):
                        if isinstance(event, h2.events.ResponseReceived):
                            status = int(dict(event.headers)[b':status'])
                        elif isinstance(event, h2.events.DataReceived):
                            body.extend(event.data)
                            conn.acknowledge_received_data(
                                event.flow_controlled_length, event.stream_id
                            )
                        elif isinstance(event, h2.events.StreamEnded):
                            assert event.stream_id == stream_id
                            ended = True
                    pending = conn.data_to_send()
                    if pending:
                        writer.write(pending)
                        await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

            assert (status, bytes(body)) == (200, payload)


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_invalid_response_header_can_be_caught_and_replaced(
    protocol: str,
) -> None:
    caught = []

    async def app(scope, receive, send):
        try:
            await send({
                'type': 'http.response.start',
                'status': 200,
                'headers': [(b'bad\r\nheader', b'value')],
            })
        except ValueError:
            caught.append(scope['path'])
            await send({'type': 'http.response.start', 'status': 418, 'headers': []})
            await send({'type': 'http.response.body', 'body': b'replaced'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, _headers, body = await _response(protocol, server_port(server))

    assert caught == ['/']
    assert (status, body) == (418, b'replaced')


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize(
    ('method', 'status'), [('GET', 200), ('HEAD', 200), ('GET', 304)]
)
async def test_app_failure_before_response_commit_returns_500(
    protocol: str, method: str, status: int, capfd: pytest.CaptureFixture[str]
) -> None:
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': status,
            'headers': [(b'x-original', b'yes')],
        })
        if method == 'HEAD' or status == 304:
            # The server still holds the headers while measuring the body.
            await send({'type': 'http.response.body', 'body': b'a', 'more_body': True})
        raise ValueError('representation failed')

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        received, headers, body = await _response(
            protocol, server_port(server), method=method, h1_bodyless=method == 'HEAD'
        )
        # A peer can leave as soon as the 500 arrives. Its cause must already
        # be logged, even if shutdown would otherwise race the request owner.
        failure = 'ValueError: representation failed'
        assert capfd.readouterr().err.count(failure) == 1

    assert (received, body) == (500, b'')
    assert b'x-original' not in headers
    assert failure not in capfd.readouterr().err


async def test_uncaught_invalid_response_header_is_complete_http1_500_and_closes() -> (
    None
):
    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'bad\r\nheader', b'value')],
        })

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
            await writer.drain()
            status, _headers, body, trailers = await read_http1_response(reader)
            assert await asyncio.wait_for(reader.read(), timeout=5) == b''
        finally:
            writer.close()
            await writer.wait_closed()

    assert (status, body, trailers) == (500, b'', [])


async def test_uncaught_invalid_response_header_is_500_without_h2_sibling_reset() -> (
    None
):
    async def app(scope, receive, send):
        if scope['path'] == '/sibling':
            await send({'type': 'http.response.start', 'status': 200, 'headers': []})
            await send({'type': 'http.response.body', 'body': b'sibling survives'})
            return
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'bad\r\nheader', b'value')],
        })

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        statuses, bodies, resets, _ping_acks = await _send_h2_pair(
            port=server_port(server), first_path=b'/bad'
        )

    assert statuses == {1: 500, 3: 200}
    assert bodies == {1: b'', 3: b'sibling survives'}
    assert resets == set()


async def test_a_malformed_late_send_reports_the_closed_stream() -> None:
    """A closed stream outranks a malformed message.

    An application catching `OSError` around a late send should not get a
    `TypeError` instead just because the message it could never have sent was
    also the wrong shape. Validation runs first, so without the closed-stream
    check the parse error escapes.
    """
    errors: list[BaseException] = []

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'complete'})
        try:
            # `body` must be bytes; this raises TypeError while the stream is open.
            await send({'type': 'http.response.body', 'body': 'not bytes'})
        except BaseException as exc:
            errors.append(exc)

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, _headers, body, _trailers = await http1_request(
            port=server_port(server),
            request=b'GET / HTTP/1.1\r\nHost: x\r\n\r\n',
        )

    assert (status, body) == (200, b'complete')
    assert len(errors) == 1
    assert isinstance(errors[0], SendAfterCloseError)
    assert isinstance(errors[0], OSError)


async def test_immediate_sends_after_terminal_body_raise() -> None:
    errors: list[BaseException] = []

    async def app(scope, receive, send):
        if scope['path'] == '/sibling':
            await send({'type': 'http.response.start', 'status': 200, 'headers': []})
            await send({'type': 'http.response.body', 'body': b'sibling survives'})
            return
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'prefix', 'more_body': True})
        await send({'type': 'http.response.body', 'body': b'complete'})
        for _ in range(3):
            try:
                await send({'type': 'http.response.body', 'body': b'late'})
            except BaseException as exc:
                errors.append(exc)

    ping = b'complete'
    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        statuses, bodies, resets, ping_acks = await _send_h2_pair(
            port=server_port(server), first_path=b'/complete', ping=ping
        )

    assert statuses == {1: 200, 3: 200}
    assert bodies == {1: b'prefixcomplete', 3: b'sibling survives'}
    assert resets == set()
    assert ping_acks == {ping}
    assert len(errors) == 3
    for exc in errors:
        assert isinstance(exc, SendAfterCloseError)
        assert isinstance(exc, OSError)
        assert str(exc) == 'ASGI send called after the stream closed'


async def test_send_after_final_trailers_raises() -> None:
    errors: list[BaseException] = []

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'trailer', b'x-finished')],
            'trailers': True,
        })
        await send({'type': 'http.response.body', 'body': b'done'})
        await send({
            'type': 'http.response.trailers',
            'headers': [(b'x-finished', b'yes')],
        })
        for event in [
            {'type': 'http.response.trailers', 'headers': []},
            {'type': 'http.response.body', 'body': b'late'},
        ]:
            try:
                await send(event)
            except BaseException as exc:
                errors.append(exc)

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, _headers, body, trailers = await http1_request(
            port=server_port(server),
            request=(
                b'GET / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\n'
                b'Connection: close\r\n\r\n'
            ),
        )

    assert (status, body) == (200, b'done')
    assert trailers == [(b'x-finished', b'yes')]
    assert [type(exc) for exc in errors] == [
        SendAfterCloseError,
        SendAfterCloseError,
    ]


async def test_flushed_head_does_not_acknowledge_a_later_file(tmp_path):
    path = tmp_path / 'discarded'
    path.write_bytes(b'not the response')
    flushed = asyncio.Event()
    result = asyncio.get_running_loop().create_future()

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'trailers': True})
        await send({'type': 'http.response.body', 'body': b'original'})
        # HEAD has already finished on the wire. The app still owes
        # trailers, so send() can enqueue an event the driver must reject.
        await flushed.wait()
        try:
            await send({'type': 'http.response.pathsend', 'path': str(path)})
        except BaseException as exc:
            result.set_result(type(exc))
        else:
            result.set_result(None)

    async with (
        asyncio.timeout(5),
        running_server(app, Config(bind='127.0.0.1:0', lifespan='off')) as server,
    ):
        reader, writer, conn, authority = await open_h2_connection(
            port=server_port(server)
        )
        try:
            conn.send_headers(
                1,
                [
                    (b':method', b'HEAD'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/'),
                    (b'te', b'trailers'),
                ],
                end_stream=True,
            )
            writer.write(conn.data_to_send())
            await writer.drain()
            assert await read_h2_response(reader, writer, conn, 1) == (200, b'', [])
            flushed.set()
            assert await result is SendAfterCloseError
        finally:
            flushed.set()
            writer.close()
            await writer.wait_closed()


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize('size', [None, 1024, 1 << 20], ids=['body', 'preload', 'file'])
async def test_client_close_after_delivery_preserves_cleanup(protocol, size, tmp_path):
    data = b'x' * (size or 32)
    path = tmp_path / 'temporary'
    if size:
        path.write_bytes(data)
    closed = asyncio.Event()
    finished = asyncio.Event()
    result = []

    async def app(scope, receive, send):
        try:
            await send({
                'type': 'http.response.start',
                'status': 200,
                'headers': [(b'content-length', str(len(data)).encode())],
            })
            if size:
                await send({'type': 'http.response.pathsend', 'path': str(path)})
                path.unlink()
            else:
                await send({'type': 'http.response.body', 'body': data})
            await closed.wait()
            # Keep cleanup suspended while the server observes the peer FIN.
            await asyncio.sleep(0.05)
            result.append('finished')
        finally:
            finished.set()

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        status, _, body = await _response(protocol, server_port(server))
        closed.set()
        await asyncio.wait_for(finished.wait(), 3)
    assert (status, len(body)) == (200, len(data))
    assert body == data
    assert not path.exists()
    assert result == ['finished']


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_send_after_pathsend_raises(protocol: str, tmp_path) -> None:
    path = tmp_path / 'terminal-pathsend.txt'
    path.write_bytes(b'pathsend')
    errors: list[BaseException] = []
    checked = asyncio.Event()

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.pathsend', 'path': str(path)})
        try:
            await send({'type': 'http.response.body', 'body': b'late'})
        except BaseException as exc:
            errors.append(exc)
        checked.set()

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, _headers, body = await _response(protocol, server_port(server))
        await asyncio.wait_for(checked.wait(), 2)

    assert (status, body) == (200, b'pathsend')
    assert len(errors) == 1
    assert isinstance(errors[0], SendAfterCloseError)


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_reaching_content_length_with_more_body_true_stays_open(
    protocol: str,
) -> None:
    errors: list[BaseException] = []

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-length', b'4')],
        })
        await send({
            'type': 'http.response.body',
            'body': b'done',
            'more_body': True,
        })
        await send({'type': 'http.response.body', 'body': b''})
        try:
            await send({'type': 'http.response.body', 'body': b'late'})
        except BaseException as exc:
            errors.append(exc)

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, _headers, body = await _response(protocol, server_port(server))

    assert (status, body) == (200, b'done')
    assert len(errors) == 1
    assert isinstance(errors[0], SendAfterCloseError)


@pytest.mark.parametrize('failure', ['short', 'long', 'app-error'])
async def test_streaming_failure_closes_http1(failure: str) -> None:
    seen = []

    async def app(scope, receive, send):
        seen.append(scope['path'])
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-length', b'3')],
        })
        await send({'type': 'http.response.body', 'body': b'a', 'more_body': True})
        if failure == 'app-error':
            raise ValueError('stream failed')
        tail = b'b' if failure == 'short' else b'bcd'
        await send({'type': 'http.response.body', 'body': tail})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'GET /bad HTTP/1.1\r\nHost: x\r\n\r\n'
                b'GET /sibling HTTP/1.1\r\nHost: x\r\n\r\n'
            )
            await writer.drain()
            head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), timeout=5)
            assert b'content-length: 3\r\n' in head.lower()
            remainder = await asyncio.wait_for(reader.read(), timeout=5)
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    assert remainder == b'a'
    assert seen == ['/bad']


@pytest.mark.parametrize('failure', ['short', 'long', 'app-error'])
async def test_streaming_failure_resets_only_h2_stream(failure: str) -> None:
    prefix_received = asyncio.Event()
    reset_received = asyncio.Event()

    async def app(scope, receive, send):
        if scope['path'] == '/sibling':
            # Prove the sibling can still write *after* the reset, not just
            # that its response reached the client before the stream failed.
            await reset_received.wait()
            await send({'type': 'http.response.start', 'status': 200, 'headers': []})
            await send({'type': 'http.response.body', 'body': b'sibling survives'})
            return
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-length', b'3')],
        })
        await send({'type': 'http.response.body', 'body': b'a', 'more_body': True})
        await prefix_received.wait()
        if failure == 'app-error':
            raise ValueError('stream failed')
        tail = b'b' if failure == 'short' else b'bcd'
        await send({'type': 'http.response.body', 'body': tail})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        statuses, bodies, resets, _ping_acks = await _send_h2_pair(
            port=server_port(server),
            first_path=b'/bad',
            first_body_received=prefix_received,
            first_reset=reset_received,
        )

    assert statuses[1] == 200
    assert statuses[3] == 200
    assert bodies[3] == b'sibling survives'
    assert resets == {1}


async def test_connection_close_finishes_first_http1_response_then_closes_pipeline() -> (
    None
):
    seen = []

    async def app(scope, receive, send):
        seen.append(scope['path'])
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'connection', b'close')],
        })
        await send({'type': 'http.response.body', 'body': b'first'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'GET /first HTTP/1.1\r\nHost: x\r\n\r\n'
                b'GET /second HTTP/1.1\r\nHost: x\r\n\r\n'
            )
            await writer.drain()
            status, headers, body, trailers = await read_http1_response(reader)
            assert await asyncio.wait_for(reader.read(), timeout=5) == b''
        finally:
            writer.close()
            await writer.wait_closed()

    assert (status, body, trailers) == (200, b'first', [])
    assert headers[b'connection'] == b'close'
    assert seen == ['/first']


async def test_h2_dynamic_connection_option_rejects_before_csp_can_be_nominated() -> (
    None
):
    caught = []

    async def app(scope, receive, send):
        try:
            await send({
                'type': 'http.response.start',
                'status': 200,
                'headers': [
                    (b'connection', b'content-security-policy'),
                    (b'content-security-policy', b"default-src 'none'"),
                ],
            })
        except ValueError:
            caught.append(scope['path'])
            await send({'type': 'http.response.start', 'status': 418, 'headers': []})
            await send({'type': 'http.response.body', 'body': b'rejected'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status, headers, body = await _response('h2', server_port(server))

    assert caught == ['/']
    assert (status, body) == (418, b'rejected')
    assert b'content-security-policy' not in headers


async def test_http1_426_emits_paired_upgrade_advertisement_and_101_is_rejected() -> (
    None
):
    starts = []

    async def app(scope, receive, send):
        if scope['path'] == '/101':
            try:
                await send({
                    'type': 'http.response.start',
                    'status': 101,
                    'headers': [],
                })
            except ValueError:
                starts.append(101)
                await send({
                    'type': 'http.response.start',
                    'status': 418,
                    'headers': [],
                })
                await send({'type': 'http.response.body', 'body': b'no switch'})
            return
        await send({
            'type': 'http.response.start',
            'status': 426,
            'headers': [(b'connection', b'upgrade'), (b'upgrade', b'h2c')],
        })
        await send({'type': 'http.response.body', 'body': b'use h2c'})

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        status_426, headers_426, body_426 = await _response(
            'h1', server_port(server), h1_close=False
        )
        status_101, _headers_101, body_101 = await _response(
            'h1', server_port(server), '/101'
        )

    assert (status_426, body_426) == (426, b'use h2c')
    assert headers_426[b'connection'] == b'upgrade'
    assert headers_426[b'upgrade'] == b'h2c'
    assert starts == [101]
    assert (status_101, body_101) == (418, b'no switch')

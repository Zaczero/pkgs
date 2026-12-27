"""ASGI file sends under socket and HTTP/2 flow-control pressure."""

import asyncio
import sys
from contextlib import suppress
from pathlib import Path

import pytest
from h2corn import Config

from tests._support import H2Responses, open_h2_connection, running_server, server_port

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize('http2', [False, True])
@pytest.mark.parametrize(
    'pathsend',
    [
        True,
        pytest.param(
            False,
            marks=pytest.mark.skipif(
                sys.platform == 'win32', reason='Unix file descriptors'
            ),
        ),
    ],
)
async def test_download_slots_follow_file_writes(
    tmp_path: Path, http2: bool, pathsend: bool
) -> None:
    path = tmp_path / 'asset'
    with path.open('wb') as output:
        output.truncate(32 << 20)
    slots = asyncio.Semaphore(2)
    released = asyncio.Event()
    clients = []

    async def app(scope, receive, send):
        if slots.locked():
            await send({'type': 'http.response.start', 'status': 503})
            await send({'type': 'http.response.body'})
            return
        async with slots:
            try:
                await send({'type': 'http.response.start', 'status': 200})
                if pathsend:
                    await send({'type': 'http.response.pathsend', 'path': str(path)})
                else:
                    await send({'type': 'http.response.zerocopysend', 'file': handle})
            finally:
                released.set()

    async def stalled(port):
        if http2:
            reader, writer, conn, authority = await open_h2_connection(
                port=port, initial_window_size=0
            )
            clients.append(writer)
            replies = H2Responses(reader, writer, conn)
            conn.send_headers(
                1,
                [
                    (b':method', b'GET'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/'),
                ],
                end_stream=True,
            )
            await replies.flush()
            while not replies.status:
                await replies.read()
            return replies.status[1]
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        clients.append(writer)
        writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
        return int((await reader.readuntil(b'\r\n\r\n')).split()[1])

    with path.open('rb') as handle:
        async with running_server(
            app, Config(bind='127.0.0.1:0', lifespan='off')
        ) as server:
            port = server_port(server)
            try:
                async with asyncio.timeout(10):
                    assert await stalled(port) == 200
                    assert await stalled(port) == 200
                    assert await stalled(port) == 503
                    assert not released.is_set()
                    clients[0].close()
                    await released.wait()
                    assert await stalled(port) == 200
                    assert await stalled(port) == 503
            finally:
                for writer in clients:
                    writer.close()
                    with suppress(ConnectionError):
                        await writer.wait_closed()


@pytest.mark.parametrize('protocol', ['http1', 'tls', 'h2'])
async def test_stalled_download_releases_slot_without_client_close(
    tmp_path: Path, protocol: str
) -> None:
    from tests.test_tls import client_context, write_self_signed_cert

    path = tmp_path / 'asset'
    with path.open('wb') as output:
        output.truncate(32 << 20)
    started = asyncio.Event()
    released = asyncio.Event()

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        started.set()
        try:
            await send({'type': 'http.response.pathsend', 'path': str(path)})
        finally:
            released.set()

    cert, key = write_self_signed_cert(tmp_path) if protocol == 'tls' else (None, None)
    config = Config(
        bind='127.0.0.1:0',
        lifespan='off',
        certfile=cert,
        keyfile=key,
        timeout_response_stall=0.25,
        timeout_h2_write=0.25,
    )
    async with running_server(app, config) as server:
        port = server_port(server)
        if protocol == 'h2':
            reader, writer, conn, authority = await open_h2_connection(
                port=port, initial_window_size=0
            )
            conn.send_headers(
                1,
                [
                    (b':method', b'GET'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/'),
                ],
                end_stream=True,
            )
            writer.write(conn.data_to_send())
        else:
            reader, writer = await asyncio.open_connection(
                '127.0.0.1',
                port,
                ssl=client_context(cert, alpn=['http/1.1']) if cert else None,
            )
            writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
        try:
            await asyncio.wait_for(started.wait(), 2)
            assert await asyncio.wait_for(reader.read(1), 2)
            assert not released.is_set()
            await asyncio.wait_for(released.wait(), 2)
        finally:
            writer.transport.abort()


async def test_response_stall_does_not_time_an_idle_producer() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'first', 'more_body': True})
        await asyncio.sleep(0.15)
        await send({'type': 'http.response.body', 'body': b'last'})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off', timeout_response_stall=0.05)
    ) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
            )
            response = await asyncio.wait_for(reader.read(), 2)
            assert b'first' in response and b'last' in response
        finally:
            writer.close()
            await writer.wait_closed()


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux TCP send queue')
async def test_queue_drain_counts_before_the_socket_becomes_writable(
    tmp_path: Path,
) -> None:
    import socket

    path = tmp_path / 'asset'
    size = 12 << 20
    with path.open('wb') as output:
        output.truncate(size)

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-length', str(size).encode())],
        })
        await send({'type': 'http.response.pathsend', 'path': str(path)})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off', timeout_response_stall=0.5)
    ) as server:
        loop = asyncio.get_running_loop()
        async with asyncio.timeout(10):
            with socket.socket() as sock:
                sock.setblocking(False)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
                await loop.sock_connect(sock, ('127.0.0.1', server_port(server)))
                await loop.sock_sendall(
                    sock,
                    b'GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n',
                )
                # Drain a fraction of a full send buffer, not enough to wake
                # the writer. Two deadlines must pass without truncation.
                response = bytearray()
                for _ in range(24):
                    data = await loop.sock_recv(sock, 8192)
                    assert data
                    response.extend(data)
                    await asyncio.sleep(0.05)
                while data := await loop.sock_recv(sock, 131072):
                    response.extend(data)
                head, separator, body = response.partition(b'\r\n\r\n')
                assert separator and b'200' in head
                assert len(body) == size


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix file descriptors')
async def test_files_without_credit_leave_room_for_a_short_response(
    tmp_path: Path,
) -> None:
    path = tmp_path / 'asset'
    with path.open('wb') as output:
        output.truncate(32 << 20)

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        if scope['path'] == '/health':
            await send({'type': 'http.response.body', 'body': b'ok'})
        else:
            with path.open('rb') as handle:
                await send({'type': 'http.response.zerocopysend', 'file': handle})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off', timeout_response_stall=None)
    ) as server:
        reader, writer, conn, authority = await open_h2_connection(
            port=server_port(server), initial_window_size=0
        )
        replies = H2Responses(reader, writer, conn)

        def request(stream_id, path):
            conn.send_headers(
                stream_id,
                [
                    (b':method', b'GET'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', path),
                ],
                end_stream=True,
            )

        try:
            async with asyncio.timeout(3):
                for stream_id in (1, 3):
                    request(stream_id, b'/asset')
                    await replies.flush()
                    while stream_id not in replies.status:
                        await replies.read()
                request(5, b'/health')
                conn.increment_flow_control_window(2, 5)
                await replies.flush()
                while 5 not in replies.done:
                    await replies.read()
                assert replies.data[5] == b'ok'
                assert replies.done == {5} and not replies.reset
        finally:
            writer.close()
            await writer.wait_closed()


async def test_small_paths_release_open_credit_before_the_client_reads(
    tmp_path: Path,
) -> None:
    path = tmp_path / 'icon'
    data = b'i' * 4096
    path.write_bytes(data)

    async def app(scope, receive, send):
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-length', b'4096')],
        })
        await send({'type': 'http.response.pathsend', 'path': str(path)})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off', timeout_response_stall=None)
    ) as server:
        reader, writer, conn, authority = await open_h2_connection(
            port=server_port(server), initial_window_size=0
        )
        replies = H2Responses(reader, writer, conn)
        ids = range(1, 201, 2)
        try:
            async with asyncio.timeout(5):
                for stream_id in ids:
                    conn.send_headers(
                        stream_id,
                        [
                            (b':method', b'GET'),
                            (b':scheme', b'http'),
                            (b':authority', authority),
                            (b':path', b'/icon'),
                        ],
                        end_stream=True,
                    )
                await replies.flush()
                # No stream gets DATA credit until every open has completed.
                while len(replies.status) < len(ids):
                    await replies.read()
                assert not replies.done and not replies.reset
                conn.increment_flow_control_window(len(data) * len(ids))
                for stream_id in ids:
                    conn.increment_flow_control_window(len(data), stream_id)
                await replies.flush()
                while len(replies.done) < len(ids):
                    await replies.read()
                assert all(replies.data[i] == data for i in ids)
        finally:
            writer.close()
            await writer.wait_closed()

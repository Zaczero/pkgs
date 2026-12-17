"""Byte spans use ordinary body ordering, credit, cancellation and framing."""

import asyncio

import pytest
from h2corn import Config

from tests._support import (
    h2_request,
    http1_request,
    open_h2_connection,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio
_SPAN = 'h2corn.http.bytespan'


async def test_byte_span_sequence_crosses_flow_control_windows():
    data = bytes(range(256)) * 1024
    expected = data[37:-5] + b'|' + data[7:11]

    async def app(scope, receive, send):
        assert scope['extensions'][_SPAN] == {'version': 1}
        await send({
            'type': 'http.response.start',
            'status': 206,
            'headers': [(b'content-length', str(len(expected)).encode())],
        })
        await send({
            'type': _SPAN,
            'body': data,
            'offset': 37,
            'count': len(data) - 42,
            'more_body': True,
        })
        await send({'type': 'http.response.body', 'body': b'|', 'more_body': True})
        await send({
            'type': _SPAN,
            'body': data,
            'offset': 7,
            'count': 4,
            'more_body': True,
        })
        await send({'type': _SPAN, 'body': data, 'offset': len(data), 'count': 0})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        port = server_port(server)
        status, _, body, _ = await http1_request(
            port=port, request=b'GET / HTTP/1.1\r\nHost: a\r\n\r\n'
        )
        assert (status, body) == (206, expected)
        assert await h2_request(port=port) == (206, expected)


async def test_byte_span_validation_precedes_admission():
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        valid = {'type': _SPAN, 'body': b'abcd', 'offset': 1, 'count': 2}
        for fields, error in [
            ({'body': bytearray(b'abcd')}, TypeError),
            ({'body': memoryview(b'abcd')}, TypeError),
            ({'offset': -1}, TypeError),
            ({'count': 2**64}, TypeError),
            ({'offset': 2**64 - 1}, ValueError),
            ({'offset': 5, 'count': 0}, ValueError),
            ({'count': 4}, ValueError),
        ]:
            with pytest.raises(error, match=_SPAN):
                await send(valid | fields)
        await send(valid)

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        assert await h2_request(port=server_port(server)) == (200, b'bc')


async def test_byte_span_charges_owner_and_releases_on_disconnect():
    released = asyncio.Event()
    cancelled = asyncio.Event()

    class Owner(bytes):
        def __del__(self):
            released.set()

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        if scope['path'] == '/check':
            await send({'type': 'http.response.body'})
            return
        # A one-byte charge would admit both. The large owner instead takes
        # the entire budget until the first span can leave the blocked stream.
        await send({
            'type': _SPAN,
            'body': Owner(16 << 20),
            'offset': 5,
            'count': 1,
            'more_body': True,
        })
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.1):
                await send({'type': _SPAN, 'body': b'abc', 'offset': 0, 'count': 1})
        assert not released.is_set()
        cancelled.set()
        await send({'type': 'http.response.body', 'body': b''})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        _, writer, conn, authority = await open_h2_connection(
            port=server_port(server), initial_window_size=0
        )
        try:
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
            await writer.drain()
            await asyncio.wait_for(cancelled.wait(), 5)
        finally:
            writer.close()
            await writer.wait_closed()
        # Enter the bridge again to drain deferred interpreter decrefs.
        async with asyncio.timeout(5):
            while not released.is_set():
                await h2_request(port=server_port(server), path='/check')
                await asyncio.sleep(0.01)

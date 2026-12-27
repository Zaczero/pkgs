"""Waiting upload clients must see admission before sending any bytes."""

import asyncio

import h2.events
import pytest
from h2corn import Config

from tests._support import (
    http1_request,
    open_h2_connection,
    read_http1_response,
    read_http_request_body,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio


async def test_http1_busy_rejects_before_continue() -> None:
    async def app(scope, receive, send):
        body = await read_http_request_body(receive)
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': body})

    config = Config(bind='127.0.0.1:0', lifespan='off', limit_concurrency=1)
    request = (
        b'POST / HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n'
        b'Expect: other, 100-Continue\r\nExpect: other\r\nConnection: close\r\n\r\n'
    )
    async with running_server(app, config) as server, asyncio.timeout(5):
        port = server_port(server)
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            # A chunk header is framing, not the content the client withheld.
            writer.write(request + b'4\r\n')
            assert (await read_http1_response(reader))[:2] == (100, {})
            busy, *_ = await http1_request(port=port, request=request)
            writer.write(b'data\r\n0\r\n\r\n')
            status, _, body, _ = await read_http1_response(reader)
            assert (status, body) == (200, b'data')
            assert busy == 503
        finally:
            writer.close()
            await writer.wait_closed()


@pytest.mark.parametrize(
    ('length', 'end_stream', 'expected'),
    [
        (None, False, [100, 103, 200]),
        (4, False, [100, 200]),
        (1, False, [100, 401]),
        (5, False, [413]),
        (0, False, [200]),
        (None, True, [103, 200]),
    ],
)
async def test_http2_continue_precedes_hints_and_upload(
    length: int | None, end_stream: bool, expected: list[int]
) -> None:
    async def app(scope, receive, send):
        if length is None:
            await send({'type': 'http.response.early_hint', 'links': []})
        if length == 1:
            # Even an immediate application refusal cannot overtake the 100.
            await send._complete(401, [], b'')
            return
        if not end_stream and length != 0:
            assert await read_http_request_body(receive) == b'data'
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b''})

    config = Config(bind='127.0.0.1:0', lifespan='off', limit_request_body_size=4)
    async with running_server(app, config) as server, asyncio.timeout(5):
        reader, writer, conn, authority = await open_h2_connection(
            port=server_port(server), initial_window_size=0
        )
        try:
            headers = [
                (b':method', b'POST'),
                (b':scheme', b'http'),
                (b':authority', authority),
                (b':path', b'/'),
                (b'expect', b'x="a,b", 100-Continue'),
                (b'expect', b'100-continue, other'),
            ]
            if length is not None:
                headers.append((b'content-length', str(length).encode()))
            conn.send_headers(1, headers, end_stream=end_stream)
            statuses = []
            while True:
                writer.write(conn.data_to_send())
                await writer.drain()
                data = await reader.read(65535)
                assert data
                for event in conn.receive_data(data):
                    if isinstance(event, h2.events.InformationalResponseReceived):
                        status = int(dict(event.headers)[b':status'])
                        statuses.append(status)
                        assert statuses == expected[: len(statuses)]
                        if status == 100:
                            assert event.headers == [(b':status', b'100')]
                            if length != 1:
                                conn.send_data(1, b'data', end_stream=True)
                    elif isinstance(event, h2.events.ResponseReceived):
                        statuses.append(int(dict(event.headers)[b':status']))
                    elif isinstance(event, h2.events.StreamEnded):
                        assert statuses == expected
                        return
        finally:
            writer.close()
            await writer.wait_closed()

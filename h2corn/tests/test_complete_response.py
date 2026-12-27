"""Whole HTTP responses through the exact ASGI send callback."""

import pytest
from h2corn import Config, SendAfterCloseError

from tests._support import (
    h2_request,
    h2_request_with_headers,
    http1_request,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio


async def test_complete_admits_one_response_and_finishes_input() -> None:
    body = bytes(range(256)) * 1024
    length = str(len(body)).encode()
    finished = []

    async def app(scope, receive, send):
        cap = scope['extensions']['h2corn._http.v1']
        assert cap['send_type'] is type(send)
        assert cap['receive_type'] is type(receive)
        headers = [(b'x-name', b'\t test '), (b'content-length', length)]
        assert await send._complete(201, iter(headers), body) is None
        assert receive._take_buffered(0) is None
        assert await receive() == {'type': 'http.disconnect'}
        with pytest.raises(SendAfterCloseError):
            await send._complete(201, [], b'duplicate')
        with pytest.raises(SendAfterCloseError):
            await send._complete(0, [], None)
        with pytest.raises(SendAfterCloseError):
            await send({'type': 'http.response.body'})
        finished.append(scope['http_version'])

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        port = server_port(server)
        h1 = await http1_request(
            port=port, request=b'GET / HTTP/1.1\r\nHost: a\r\n\r\n'
        )
        h2 = await h2_request_with_headers(port=port)
        for status, headers, data, _ in (h1, h2):
            assert (status, data) == (201, body)
            assert dict(headers)[b'x-name'] == b'test'
            assert dict(headers)[b'content-length'] == length
    assert sorted(finished) == ['1.1', '2']


async def test_complete_validates_before_admission() -> None:
    async def app(scope, receive, send):
        for status, headers, body, error in [
            ('200', [], b'', TypeError),
            (103, [], b'', ValueError),
            (1000, [], b'', ValueError),
            (200, [(b'x', b'\n')], b'', ValueError),
            (200, [], bytearray(), TypeError),
        ]:
            with pytest.raises(error):
                await send._complete(status, headers, body)
        await send._complete(205, [(b'content-length', b'12')], b'')

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        status, headers, body, _ = await h2_request_with_headers(
            port=server_port(server)
        )
    assert (status, body) == (205, b'')
    assert dict(headers)[b'content-length'] == b'0'


async def test_header_producer_errors_reach_send_without_admitting_the_event() -> None:
    admission = TypeError('iterator setup')
    interrupted = KeyboardInterrupt()
    failed = RuntimeError('header producer')
    caught = []

    class Broken:
        def __iter__(self):
            raise admission

    def broken_after(*items):
        yield from items
        raise interrupted

    def headers():
        yield b'x', b'ok'
        raise failed

    async def app(scope, receive, send):
        for fields in (Broken(), [Broken()], [broken_after()], [broken_after(b'x')]):
            with pytest.raises((TypeError, KeyboardInterrupt)) as exc:
                await send._complete(200, fields, b'')
            caught.append(exc.value)
        with pytest.raises((TypeError, RuntimeError)) as exc:
            await send({
                'type': 'http.response.start',
                'status': 200,
                'headers': headers(),
            })
        caught.append(exc.value)
        await send({'type': 'http.response.start', 'status': 200, 'trailers': True})
        await send({'type': 'http.response.body', 'body': b'ok'})
        with pytest.raises((TypeError, KeyboardInterrupt)) as exc:
            await send({
                'type': 'http.response.trailers',
                'headers': [broken_after(b'x', b'y')],
            })
        caught.append(exc.value)

        # A mixed list still follows Python iteration: a tuple subclass can
        # supply its own pair and append another entry while being read.
        class Pair(tuple):
            __slots__ = ()

            def __iter__(self):
                trailers.append((b'x', b'last'))
                return iter((b'x', b'middle'))

        trailers = [(b'x', b'first'), Pair()]
        await send({'type': 'http.response.trailers', 'headers': trailers})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        status, _, body, trailers = await h2_request_with_headers(
            port=server_port(server), extra_headers=[(b'te', b'trailers')]
        )
    assert (status, body) == (200, b'ok')
    assert trailers == [(b'x', b'first'), (b'x', b'middle'), (b'x', b'last')]
    assert caught == [
        admission,
        admission,
        interrupted,
        interrupted,
        failed,
        interrupted,
    ]


async def test_complete_cannot_follow_start() -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        with pytest.raises(RuntimeError, match='unstarted HTTP response'):
            await send._complete(201, [], b'ignored')
        await send({'type': 'http.response.body', 'body': b'ok'})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='off')
    ) as server:
        assert await h2_request(port=server_port(server)) == (200, b'ok')

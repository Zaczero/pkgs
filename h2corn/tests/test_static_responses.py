"""Loop-local static registration and fallthrough across both transports."""

import pytest
from h2corn import Config
from h2corn._lifespan import LifespanRunner

from tests._support import h2_request, http1_request, running_server, server_port

pytestmark = pytest.mark.asyncio


async def test_static_get_and_dynamic_fallback():
    calls = []
    body = b'x' * (128 * 1024)

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            assert scope['extensions']['h2corn.http.static'] == {
                'version': 1,
                'app_id': id(app),
            }
            entries = [
                (b'/a', ((b'vary', b'Accept'), (b'content-type', b'text/css')), body)
            ]
            await send({'type': 'h2corn.http.static', 'app': app, 'entries': entries})
            entries.clear()
            await send({'type': 'lifespan.startup.complete'})
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        calls.append(scope['path'])
        await send({'type': 'http.response.start', 'status': 204})
        await send({'type': 'http.response.body'})

    async with running_server(app, Config(port=0, lifespan='on')) as server:
        port = server_port(server)
        status, headers, data, _ = await http1_request(
            port=port,
            request=b'GET /a HTTP/1.1\r\nHost: a\r\nAccept: */*\r\nAccept-Encoding: gzip, br\r\n\r\n',
        )
        assert (status, headers[b'vary'], data) == (200, b'Accept', body)
        assert await h2_request(port=port, path='/a') == (200, body)
        assert await h2_request(
            port=port,
            path='/a',
            extra_headers=[
                (b'accept', b'text/css,*/*;q=0.1'),
                (b'sec-fetch-site', b'same-origin'),
                (b'sec-ch-ua-mobile', b'?0'),
                (b'priority', b'u=2'),
                (b'x-forwarded-for', b'127.0.0.1'),
                (b'via', b'1.1 edge'),
                (b'cdn-loop', b'edge'),
            ],
        ) == (200, body)
        assert not calls
        for extra in [
            {'path': '/%61'},
            {'path': '/a?x'},
            {'path': '/other'},
            {'method': 'HEAD'},
            {'body': b'x'},
            {'extra_headers': [(b'accept', b'text/plain')]},
            {'extra_headers': [(b'accept', b'*/*,text/css;q=0')]},
            {'extra_headers': [(b'accept', b'text/*,text/css;level=1')]},
            {'extra_headers': [(b'x-forwarded-prefix', b'/a')]},
            {'extra_headers': [(b'x-request-id', b'request')]},
            {'extra_headers': [(b'x-edge-client-ip', b'127.0.0.1')]},
            {'extra_headers': [(b'origin', b'https://example.org')]},
            {'extra_headers': [(b'accept-encoding', b'identity;q=0')]},
            {'extra_headers': [(b'accept', b'*/*')] * 2},
            {'extra_headers': [(b'range', b'bytes=2-')]},
            {'extra_headers': [(b'if-none-match', b'*')]},
            {'extra_headers': [(b'cookie', b'user=1')]},
        ]:
            count = len(calls)
            assert await h2_request(port=port, **({'path': '/a'} | extra)) == (204, b'')
            assert len(calls) == count + 1
    async with running_server(
        app, Config(port=0, lifespan='on', root_path='/sub')
    ) as server:
        assert await h2_request(port=server_port(server), path='/a') == (204, b'')


async def test_registration_is_owned_ordered_and_atomic():
    async def app(scope, receive, send):
        valid = (b'/a', (), b'ok')
        event = {'type': 'h2corn.http.static', 'app': app, 'entries': [valid]}
        with pytest.raises(RuntimeError):
            await send(event)
        await receive()
        with pytest.raises(ValueError, match='top-level'):
            await send({**event, 'app': object()})
        for bad in [
            valid,
            (b'/a?x', (), b''),
            (b'/b', ((b'connection', b'close'),), b''),
            (b'/b', ((b'content-length', b'3'),), b''),
            (b'/b', ((b'x-test', b'a\rb'),), b''),
        ]:
            with pytest.raises(ValueError, match=r'static|absolute'):
                await send({**event, 'entries': [valid, bad]})
        await send(event)
        with pytest.raises(RuntimeError):
            await send(event)
        await send({'type': 'lifespan.startup.complete'})
        await receive()
        with pytest.raises(RuntimeError):
            await send(event)
        await send({'type': 'lifespan.shutdown.complete'})

    runner = LifespanRunner(app)
    await runner.startup(required=True)
    await runner.shutdown()

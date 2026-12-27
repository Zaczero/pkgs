"""Loop-local static registration and fallthrough across both transports."""

import gzip
import zlib

import pytest
from h2corn import Config
from h2corn._lifespan import LifespanRunner

from tests._support import (
    h2_request,
    h2_request_with_headers,
    http1_request,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio

CURL_COMPRESSED = b'deflate, gzip, br, zstd'
OHA_DEFAULT = b'gzip, compress, deflate, br'


async def test_auto_does_not_publish_an_abandoned_registration():
    registered = False

    async def app(scope, receive, send):
        nonlocal registered
        await receive()
        await send({
            'type': 'h2corn.http.static',
            'app': app,
            'entries': [(b'/a', (), b'asset')],
        })
        registered = True
        raise NotImplementedError

    runner = LifespanRunner(app)
    await runner.startup(required=False)
    assert registered
    assert runner.static_responses is None
    assert runner.notify_drain is None


@pytest.mark.parametrize('mode', ['auto', 'on'])
async def test_static_get_and_dynamic_fallback(mode):
    calls = []
    body = b'x' * (128 * 1024)

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            cap = scope['extensions']['h2corn.http.static']
            assert cap['version'] == 1 and cap['app_id'] == id(app)
            assert cap['accept_encoding'] == (
                b'identity',
                b'gzip',
                b'gzip, br',
                b'gzip, deflate',
                b'gzip, deflate, br',
                b'gzip, deflate, br, zstd',
                b'br',
                b'zstd',
                b'',
                CURL_COMPRESSED,
                OHA_DEFAULT,
            )
            assert cap['accept_encoding_absent'] is True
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

    async with running_server(app, Config(bind='127.0.0.1:0', lifespan=mode)) as server:
        port = server_port(server)
        status, headers, data, _ = await http1_request(
            port=port,
            request=b'GET /a HTTP/1.1\r\nHost: a\r\nAccept: */*\r\nAccept-Encoding: gzip, br\r\n\r\n',
        )
        assert (status, headers[b'vary'], data) == (200, b'Accept', body)
        assert await h2_request(port=port, path='/a') == (200, body)
        for value in (b'br', b'zstd', b'', CURL_COMPRESSED, OHA_DEFAULT):
            assert await h2_request(
                port=port, path='/a', extra_headers=[(b'accept-encoding', value)]
            ) == (200, body)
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
            {'extra_headers': [(b'accept-encoding', b'identity;q=0.5, *;q=0')]},
            {'extra_headers': [(b'accept-encoding', b'BR')]},
            {'extra_headers': [(b'accept-encoding', b'gzip')] * 2},
            {'extra_headers': [(b'accept-encoding', b'*;q=0')]},
            {'extra_headers': [(b'accept-encoding', b'gzip, *;q=0')]},
            {'extra_headers': [(b'accept', b'*/*')] * 2},
            {'extra_headers': [(b'range', b'bytes=2-')]},
            {'extra_headers': [(b'if-none-match', b'*')]},
            {'extra_headers': [(b'cookie', b'user=1')]},
        ]:
            count = len(calls)
            assert await h2_request(port=port, **({'path': '/a'} | extra)) == (204, b'')
            assert len(calls) == count + 1
    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan=mode, root_path='/sub')
    ) as server:
        assert await h2_request(port=server_port(server), path='/a') == (204, b'')


@pytest.mark.parametrize('protocol', ['http1', 'http2'])
async def test_exact_encoding_choices_and_capacity_cutoff(protocol):
    raw = b'hello'
    gzipped = gzip.compress(raw)
    deflated = zlib.compress(raw)
    browser = b'gzip, deflate, br, zstd'
    brotli = bytes.fromhex('0f028068656c6c6f03')  # Brotli encoding of b'hello'.
    zstandard = bytes.fromhex(
        '28b52ffd200529000068656c6c6f'
    )  # Zstd encoding of b'hello'.
    vary = ((b'vary', b'Accept, ACCEPT-Encoding'), (b'content-type', b'text/plain'))
    calls = []

    def entries():
        gzip_headers = (*vary, (b'content-encoding', b'gzip'), (b'etag', b'"gz"'))
        # Same codings in a different order can select a different representation.
        yield b'/a', gzip_headers, gzipped, (b'gzip', None, CURL_COMPRESSED)
        yield b'/a', (*vary, (b'content-encoding', b'deflate')), deflated, (browser,)
        br_headers = (*vary, (b'content-encoding', b'br'))
        yield b'/a', br_headers, brotli, (b'br', b'gzip, br', OHA_DEFAULT)
        yield b'/a', (*vary, (b'content-encoding', b'zstd')), zstandard, (b'zstd',)
        # The app chooses identity even though gzip is acceptable for one profile.
        yield b'/a', vary, raw, (b'gzip, deflate', b'')
        yield b'/c', gzip_headers, gzipped, (b'gzip',)
        for i in range(16_384 - 7):
            yield f'/{i}'.encode(), (), b''
        # Retain exactly one representation of /b, not a default for /b.
        yield b'/b', gzip_headers, gzipped, (b'gzip', None, browser)
        yield b'/b', vary, raw, (b'', b'identity', CURL_COMPRESSED)

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            await send({'type': 'h2corn.http.static', 'app': app, 'entries': entries()})
            await send({'type': 'lifespan.startup.complete'})
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        calls.append(scope['path'])
        await send({'type': 'http.response.start', 'status': 204})
        await send({'type': 'http.response.body'})

    async with running_server(app, Config(bind='127.0.0.1:0', lifespan='on')) as server:
        port = server_port(server)

        async def request(path, fields):
            if protocol == 'http1':
                status, headers, data, trailers = await http1_request(
                    port=port,
                    request=(
                        f'GET {path} HTTP/1.1\r\nHost: a\r\n'.encode()
                        + b''.join(
                            name + b': ' + value + b'\r\n' for name, value in fields
                        )
                        + b'\r\n'
                    ),
                )
                return status, headers, data, trailers
            status, headers, data, trailers = await h2_request_with_headers(
                port=port, path=path, extra_headers=fields
            )
            return status, dict(headers), data, trailers

        for path, value, coding, body in [
            ('/a', b'gzip', b'gzip', gzipped),
            ('/a', b'br', b'br', brotli),
            ('/a', b'gzip, br', b'br', brotli),
            ('/a', browser, b'deflate', deflated),
            ('/a', CURL_COMPRESSED, b'gzip', gzipped),
            ('/a', OHA_DEFAULT, b'br', brotli),
            ('/a', b'zstd', b'zstd', zstandard),
            ('/a', b'gzip, deflate', None, raw),
            ('/a', b'', None, raw),
            ('/a', None, b'gzip', gzipped),
            ('/b', b'gzip', b'gzip', gzipped),
            ('/b', browser, b'gzip', gzipped),
            ('/b', None, b'gzip', gzipped),
            ('/c', b'gzip', b'gzip', gzipped),
        ]:
            fields = [(b'accept', b'text/plain')]
            if value is not None:
                fields.append((b'accept-encoding', value))
            status, headers, data, trailers = await request(path, fields)
            assert (status, headers.get(b'content-encoding'), data, trailers) == (
                200,
                coding,
                body,
                [],
            ), (path, fields)
            for name, expected in vary:
                assert headers[name] == expected
            if coding == b'gzip':
                assert headers[b'etag'] == b'"gz"'
        assert not calls
        ae = (b'accept-encoding', b'gzip')
        empty = (b'accept-encoding', b'')
        for path, fields in [
            ('/a', [ae, ae]),
            ('/a', [empty, empty]),
            ('/a', [empty, ae]),
            ('/a', [ae, empty]),
            ('/a', [(b'accept-encoding', b'gzip, br, zstd')]),
            ('/a', [(b'accept-encoding', b'gzip,br')]),
            ('/a', [(b'accept-encoding', b'BR')]),
            ('/a', [(b'accept-encoding', b'br, zstd')]),
            ('/a', [(b'accept-encoding', b'gzip;q=0.8, br;q=1.0')]),
            ('/a', [(b'accept-encoding', b'*')]),
            ('/a', [ae, (b'accept', b'text/plain;q=0')]),
            ('/a', [ae, (b'if-none-match', b'"gz"')]),
            ('/a', [ae, (b'cookie', b'a=b')]),
            ('/a', [ae, (b'origin', b'https://example.org')]),
            ('/b', [empty]),
            ('/b', [(b'accept-encoding', CURL_COMPRESSED)]),
            ('/b', [(b'accept-encoding', b'identity')]),
            ('/c', []),
        ]:
            count = len(calls)
            status, headers, data, trailers = await request(path, fields)
            assert (status, headers.get(b'content-encoding'), data, trailers) == (
                204,
                None,
                b'',
                [],
            ), (path, fields)
            assert calls[count:] == [path]


async def test_registration_is_owned_ordered_and_atomic():
    async def app(scope, receive, send):
        valid = (b'/a', ((b'content-length', b'2'),), b'ok')
        event = {'type': 'h2corn.http.static', 'app': app, 'entries': [valid]}
        with pytest.raises(RuntimeError):
            await send(event)
        await receive()
        with pytest.raises(ValueError, match='top-level'):
            await send({**event, 'app': object()})
        with pytest.raises(ValueError, match='entries'):
            await send({'type': 'h2corn.http.static', 'app': app})

        def broken_entries():
            yield valid
            raise KeyError('unknown route')

        with pytest.raises(KeyError, match='unknown route'):
            await send({**event, 'entries': broken_entries()})
        vary = (b'vary', b'Accept-Encoding')
        coding = (b'content-encoding', b'gzip')
        scoped = (b'/a', (vary, coding), b'gz', (b'gzip', b'gzip, br'))
        for entries in [
            [valid, scoped],
            [scoped, valid],
            [scoped, (b'/a', (vary,), b'ok', (b'gzip, br', b'identity'))],
            [scoped[:3]],
            [(b'/a', (vary,), b'ok', ())],
            [(b'/a', (vary,), b'ok', (b'gzip', b'gzip'))],
            [(b'/a', (vary,), b'ok', (None, None))],
            [(b'/a', (vary,), b'ok', (None,)), (b'/a', (vary,), b'ok', (None, b''))],
            [(b'/a', (vary,), b'ok', (b'gzip;q=1',))],
            [(b'/a', (vary, coding), b'gz', (b'gzip', b'identity'))],
            [(b'/a', (vary, coding), b'gz', (None, b''))],
            [(b'/a', (vary, coding), b'gz', (None, b'br'))],
            [
                (
                    b'/a',
                    (vary, (b'content-encoding', b'zstd')),
                    b'z',
                    (CURL_COMPRESSED, OHA_DEFAULT),
                )
            ],
            [(b'/a', (vary, coding, coding), b'gz', (b'gzip',))],
            [(b'/a', ((b'vary', b'X-Accept-Encoding'), coding), b'gz', (b'gzip',))],
            [(b'/a', (), b'ok', (None,))],
            *(
                [(b'/a', (vary, (b'content-encoding', value)), b'gz', (None,))]
                for value in (b'', b'*', b'Identity', b'gzip, br', b'gzip;q=1')
            ),
        ]:
            with pytest.raises(ValueError, match='static'):
                await send({**event, 'entries': entries})
        for bad in [
            valid,
            (b'/a?x', (), b''),
            (b'/b', ((b'connection', b'close'),), b''),
            (b'/b', ((b'content-length', b'3'),), b''),
            (b'/b', ((b'content-length', b'02'),), b'ok'),
            (b'/b', ((b'content-length', b'2'),) * 2, b'ok'),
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

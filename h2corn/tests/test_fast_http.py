"""Exercise native dispatch, startup and request ownership over both transports."""

from __future__ import annotations

import asyncio
import contextvars
import ctypes
import gc
import json
import sys
import weakref
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING

import h2.errors
import pytest
from h2corn import Config
from h2corn._lifespan import LifespanRunner

from tests._support import (
    H2Responses,
    h2_request,
    h2_request_with_headers,
    http1_request,
    open_h2_connection,
    read_http1_response,
    read_http_request_body,
    running_server,
    server_port,
)

if TYPE_CHECKING:
    from h2corn.types import LifespanMode

pytestmark = pytest.mark.asyncio

CAPSULE_NAME = b'h2corn.http.fast.v1'
FAST_HANDLED = 1
FAST_WAIT = 2
BODY_PENDING = 1
FAST_ERROR = -1


class FastSlice(ctypes.Structure):
    _fields_ = [
        ('ptr', ctypes.c_void_p),
        ('len', ctypes.c_size_t),
    ]

    def to_bytes(self) -> bytes:
        if self.len == 0 or not self.ptr:
            return b''
        return ctypes.string_at(self.ptr, self.len)


class FastHeader(ctypes.Structure):
    _fields_ = [
        ('name', FastSlice),
        ('value', FastSlice),
    ]


# Calls into the host must keep this thread attached to Python.
FAST_PREPARE_FN = ctypes.PYFUNCTYPE(ctypes.c_int32, ctypes.c_void_p, ctypes.py_object)


FAST_EMIT_FN = ctypes.PYFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.c_uint16,
    ctypes.POINTER(FastHeader),
    ctypes.c_size_t,
    ctypes.c_void_p,
    ctypes.c_size_t,
)


class FastHttpRequest(ctypes.Structure):
    _fields_ = [
        ('flags', ctypes.c_uint32),
        ('method', FastSlice),
        ('path', FastSlice),
        ('raw_path', FastSlice),
        ('query', FastSlice),
        ('scheme', FastSlice),
        ('root_path', FastSlice),
        ('headers_ptr', ctypes.POINTER(FastHeader)),
        ('headers_len', ctypes.c_size_t),
        ('body', FastSlice),
        ('sink', ctypes.c_void_p),
        ('emit', FAST_EMIT_FN),
        ('prepare_task', FAST_PREPARE_FN),
        ('prepare_asgi_task', FAST_PREPARE_FN),
    ]


FAST_HANDLE_FN = ctypes.PYFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(FastHttpRequest),
)


class FastHttpV1(ctypes.Structure):
    _fields_ = [
        ('struct_size', ctypes.c_uint32),
        ('request_size', ctypes.c_uint32),
        ('handle', ctypes.c_void_p),
    ]


_PyCapsule_New = ctypes.pythonapi.PyCapsule_New
_PyCapsule_New.restype = ctypes.py_object
_PyCapsule_New.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p]


def _make_slice(buf: ctypes.Array[ctypes.c_char]) -> FastSlice:
    return FastSlice(ctypes.addressof(buf), len(buf))


def _make_capsule(
    handle_cb,
    *,
    name: bytes = CAPSULE_NAME,
    struct_size: int | None = None,
    request_size: int = ctypes.sizeof(FastHttpRequest),
    null_handle: bool = False,
):
    """Build a PyCapsule wrapping a kept-alive FastHttpV1 vtable."""
    fn_ptr = 0 if null_handle else ctypes.cast(handle_cb, ctypes.c_void_p).value
    vtable = FastHttpV1(
        struct_size=ctypes.sizeof(FastHttpV1) if struct_size is None else struct_size,
        request_size=request_size,
        handle=fn_ptr,
    )
    cap = _PyCapsule_New(ctypes.byref(vtable), name, None)
    # Keep callback and vtable storage alive alongside the capsule.
    return cap, (vtable, handle_cb)


def _unused(*args):
    raise AssertionError('unexpected task')


def _unmatched(app):
    async def serve(data, scope, receive, send):
        assert data is None
        await app(scope, receive, send)

    return serve


def _startup(app, capsule, *, context=None, task=_unused, asgi_task=_unused):
    return {
        'type': 'lifespan.startup.complete',
        'h2corn._http.dispatch.v1': {
            'app': app,
            'handler': capsule,
            'context': context,
            'task': task,
            'asgi_task': asgi_task,
        },
    }


def _fixture():
    observed: list[dict[str, object]] = []

    @FAST_HANDLE_FN
    def handle(_provider, req_ptr) -> int:
        req = req_ptr.contents
        method = req.method.to_bytes()
        path = req.path.to_bytes()
        raw_path = req.raw_path.to_bytes()
        query = req.query.to_bytes()
        scheme = req.scheme.to_bytes()
        body = req.body.to_bytes()
        hdrs = [
            (
                req.headers_ptr[i].name.to_bytes(),
                req.headers_ptr[i].value.to_bytes(),
            )
            for i in range(req.headers_len)
        ]

        if not path.startswith(b'/fast'):
            return req.prepare_asgi_task(req.sink, None)

        observed.append({
            'method': method.decode(),
            'path': path.decode(),
            'raw_path': raw_path.decode(),
            'query': query.decode(),
            'scheme': scheme.decode(),
            'body': body.decode(),
            'headers': [(k.decode(), v.decode()) for k, v in hdrs],
        })

        payload = json.dumps({
            'fast': True,
            'method': method.decode(),
            'path': path.decode(),
            'raw_path': raw_path.decode(),
            'query': query.decode(),
            'body': body.decode(),
        }).encode()
        body_buf = ctypes.create_string_buffer(payload, len(payload))

        resp_pairs = [
            (b'Content-Type', b' application/json '),
            (b'x-multi', b'one'),
            (b'x-multi', b'two'),
        ]
        if path == b'/fast/close':
            resp_pairs.append((b'connection', b'close'))

        bufs = []
        hdr_arr = (FastHeader * len(resp_pairs))()
        for idx, (k, v) in enumerate(resp_pairs):
            kb = ctypes.create_string_buffer(k, len(k))
            vb = ctypes.create_string_buffer(v, len(v))
            bufs.append((kb, vb))
            hdr_arr[idx] = FastHeader(_make_slice(kb), _make_slice(vb))

        return req.emit(
            req.sink,
            200,
            hdr_arr,
            len(resp_pairs),
            ctypes.addressof(body_buf),
            len(payload),
        )

    cap, keepalive = _make_capsule(handle)
    return cap, keepalive, observed


async def test_static_then_native_then_asgi_with_one_capsule_on_two_servers() -> None:
    seen = []

    @FAST_HANDLE_FN
    def handle(provider, req_ptr) -> int:
        req = req_ptr.contents
        path = req.path.to_bytes()
        seen.append((provider, path))
        if path == b'/static':
            return req.prepare_asgi_task(req.sink, None)
        prepare = req.prepare_task if path == b'/compact' else req.prepare_asgi_task
        return prepare(req.sink, path)

    cap, _owners = _make_capsule(handle)

    async def task(marker, path, receive, send, disable):
        await send._complete(200, [], marker + path)

    async def asgi_task(path, scope, receive, send):
        body = b'asgi' if path is None else scope['state']['marker'] + path
        await send._complete(200, [], body)

    def application(marker):
        async def app(scope, receive, send):
            if scope['type'] == 'lifespan':
                native = _startup(
                    app,
                    cap,
                    context=marker,
                    task=partial(task, marker),
                    asgi_task=asgi_task,
                )
                static = {
                    'type': 'h2corn.http.static',
                    'app': app,
                    'entries': [(b'/static', (), b'static')],
                }
                for event in (static, native):
                    with pytest.raises(RuntimeError, match='during startup'):
                        await send(event)
                await receive()
                await send(static)
                scope['state']['marker'] = marker
                await send(native)
                for event in (static, native):
                    with pytest.raises(RuntimeError, match='during startup'):
                        await send(event)
                await receive()
                await send({'type': 'lifespan.shutdown.complete'})
                return
            raise AssertionError('request already dispatched')

        return app

    config = Config(bind='127.0.0.1:0', lifespan='auto')
    async with (
        running_server(application(b'a'), config) as first,
        running_server(application(b'b'), config) as second,
    ):
        for server, marker in ((first, b'a'), (second, b'b')):
            port = server_port(server)
            seen.clear()
            assert await h2_request(port=port, path='/static') == (200, b'static')
            assert not seen
            assert await h2_request(
                port=port, path='/static', extra_headers=[(b'range', b'bytes=2-')]
            ) == (200, b'asgi')
            assert await h2_request(port=port, path='/compact') == (
                200,
                marker + b'/compact',
            )
            assert await h2_request(port=port, path='/scope') == (
                200,
                marker + b'/scope',
            )
            assert seen == [
                (id(marker), path) for path in (b'/static', b'/compact', b'/scope')
            ]


@pytest.mark.parametrize('mode', ['auto', 'on'])
async def test_fast_http_hit_scope_head_and_h2_post(mode: LifespanMode) -> None:
    cap, _keepalive, observed = _fixture()
    asgi_calls: list[tuple[str, str, bytes]] = []
    seen_extensions: dict[str, object] = {}

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            msg = await receive()
            assert msg['type'] == 'lifespan.startup'
            exts = scope.get('extensions', {})
            seen_extensions.update(exts)
            assert 'h2corn.drain' in exts
            assert 'h2corn.http.static' in exts
            fast_ext = exts['h2corn._http.dispatch.v1']
            assert fast_ext['app_id'] == id(app)
            await send(_startup(app, cap, asgi_task=_unmatched(app)))
            assert (await receive())['type'] == 'lifespan.shutdown'
            await send({'type': 'lifespan.shutdown.complete'})
            return

        body = b''
        while True:
            event = await receive()
            body += event.get('body', b'')
            if not event.get('more_body', False):
                break
        asgi_calls.append((scope['method'], scope['path'], body))
        payload = json.dumps({
            'fast': False,
            'path': scope['path'],
            'body': body.decode(),
        }).encode()
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'application/json')],
        })
        await send({'type': 'http.response.body', 'body': payload})

    async with running_server(app, Config(bind='127.0.0.1:0', lifespan=mode)) as server:
        port = server_port(server)

        # 1. HTTP/1.1 fast GET with percent-encoded path + query + multi headers
        status, headers, data, _ = await http1_request(
            port=port,
            request=(
                b'GET /fast/hello%20world?a=1&b=2 HTTP/1.1\r\n'
                b'Host: example.test\r\n'
                b'X-Custom: abc\r\n\r\n'
            ),
        )
        assert status == 200
        assert headers[b'content-type'] == b'application/json'
        assert int(headers[b'content-length']) == len(data)
        parsed = json.loads(data)
        assert parsed == {
            'fast': True,
            'method': 'GET',
            'path': '/fast/hello world',
            'raw_path': '/fast/hello%20world',
            'query': 'a=1&b=2',
            'body': '',
        }

        # 2. HTTP/1.1 HEAD strips body, preserves Content-Length
        status, headers, data, _ = await http1_request(
            port=port,
            request=b'HEAD /fast/ping HTTP/1.1\r\nHost: example.test\r\n\r\n',
            head_only=True,
        )
        assert status == 200
        assert data == b''
        assert int(headers[b'content-length']) > 0

        # 3. HTTP/1.1 Connection: close directive honored
        status, headers, data, _ = await http1_request(
            port=port,
            request=b'GET /fast/close HTTP/1.1\r\nHost: example.test\r\n\r\n',
        )
        assert status == 200
        assert headers.get(b'connection') == b'close'

        # 4. HTTP/1.1 full-scope task
        status, _, data, _ = await http1_request(
            port=port,
            request=(
                b'POST /slow/echo HTTP/1.1\r\n'
                b'Host: example.test\r\n'
                b'Content-Length: 5\r\n\r\n'
                b'hello'
            ),
        )
        assert status == 200
        assert json.loads(data) == {
            'fast': False,
            'path': '/slow/echo',
            'body': 'hello',
        }

        # 5. HTTP/2 fast GET + multi-header preservation + HEAD + small POST (Single coalesced!)
        status, h2_headers, data, _ = await h2_request_with_headers(
            port=port, path='/fast/h2?x=9'
        )
        assert status == 200
        multi_vals = [v for k, v in h2_headers if k == b'x-multi']
        assert multi_vals == [b'one', b'two']
        assert json.loads(data)['fast'] is True

        # HTTP/2 Connection: close header stripped cleanly per RFC 9113
        status, h2_headers, data, _ = await h2_request_with_headers(
            port=port, path='/fast/close'
        )
        assert status == 200
        assert not any(k == b'connection' for k, _ in h2_headers)

        # HTTP/2 HEAD strips body, preserves Content-Length
        status, h2_headers, data, _ = await h2_request_with_headers(
            port=port, method='HEAD', path='/fast/ping'
        )
        assert status == 200
        assert data == b''
        cl = dict(h2_headers)[b'content-length']
        assert int(cl) > 0

        # HTTP/2 small POST hits fast path (via HttpRequestBody::Single coalescing!)
        status, data = await h2_request(
            port=port,
            method='POST',
            path='/fast/post',
            body=b'{"qty":7}',
        )
        assert status == 200
        assert json.loads(data) == {
            'fast': True,
            'method': 'POST',
            'path': '/fast/post',
            'raw_path': '/fast/post',
            'query': '',
            'body': '{"qty":7}',
        }

        # HTTP/2 small POST with a full-scope task
        status, data = await h2_request(
            port=port,
            method='POST',
            path='/slow/h2post',
            body=b'h2-payload',
        )
        assert status == 200
        assert json.loads(data) == {
            'fast': False,
            'path': '/slow/h2post',
            'body': 'h2-payload',
        }

    # Only the 2 /slow requests entered Python ASGI
    assert asgi_calls == [
        ('POST', '/slow/echo', b'hello'),
        ('POST', '/slow/h2post', b'h2-payload'),
    ]
    assert len(observed) == 7


@asynccontextmanager
async def _body_server(**settings):
    """Record native calls before letting the client write the next fragment."""
    calls: asyncio.Queue[tuple[bytes, int, bytes]] = asyncio.Queue()
    started = asyncio.Event()
    local = contextvars.ContextVar('probe', default=False)

    @FAST_HANDLE_FN
    def handle(_provider, req_ptr) -> int:
        req = req_ptr.contents
        path = req.path.to_bytes()
        body = req.body.to_bytes()
        calls.put_nowait((path, req.flags, body))
        if local.get():
            return FAST_ERROR
        if path == b'/invalid-task':
            prepare = req.prepare_task
            # A null PyObject*, not Python None.
            if prepare(req.sink, ctypes.py_object()) != FAST_ERROR:
                return FAST_HANDLED
            return req.prepare_asgi_task(req.sink, None)
        if path in {b'/invalid-error', b'/invalid-task-after-emit', b'/invalid-wait'}:
            if req.emit(req.sink, 100, None, 0, None, 0) != -1:
                return FAST_HANDLED
            if path == b'/invalid-error':
                return FAST_ERROR
            if req.flags == BODY_PENDING:
                return FAST_WAIT
            return req.prepare_task(req.sink, path)
        if path == b'/task' or (path == b'/buffered' and not req.flags):
            prepare = req.prepare_task
            return prepare(req.sink, path)
        if path == b'/fail':
            return FAST_ERROR
        if req.flags == BODY_PENDING or path == b'/again':
            # Even a misbehaving probe cannot leak its context into the retry.
            local.set(True)
            return FAST_WAIT
        if path == b'/scope':
            return req.prepare_asgi_task(req.sink, None)
        return req.emit(req.sink, 200, None, 0, body, len(body))

    capsule, keepalive = _make_capsule(handle)

    async def task(path, receive, send, disable):
        started.set()
        if path == b'/buffered':
            assert receive._take_buffered(3) is None
            data = receive._take_buffered(4)
            assert type(data) is bytes
            assert receive._take_buffered(4) is None
        else:
            assert receive._take_buffered(4) is None
            data = await read_http_request_body(receive)
        await send._complete(201, [], data)

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            await send(_startup(app, capsule, task=task, asgi_task=_unmatched(app)))
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        assert not local.get()
        # The promoted /scope body is one byte over the limit. Other
        # uploads here are still streaming, even with ample room.
        limit = 3 if scope['path'] == '/scope' else 1 << 20
        assert receive._take_buffered(limit) is None
        started.set()
        data = await read_http_request_body(receive)
        assert receive._take_buffered(4) is None
        await send({'type': 'http.response.start', 'status': 202})
        await send({'type': 'http.response.body', 'body': data})
        assert (await receive())['type'] == 'http.disconnect'

    config = Config(bind='127.0.0.1:0', lifespan='on', **settings)
    async with running_server(app, config) as server:
        yield server_port(server), calls, started
    del keepalive


def _upload(path: bytes, headers: bytes = b'Content-Length: 4') -> bytes:
    return b'PUT /' + path + b' HTTP/1.1\r\nHost: local\r\n' + headers + b'\r\n\r\n'


@pytest.mark.parametrize(('path', 'expected'), [(b'scope', 202), (b'buffered', 201)])
async def test_pending_body_preserves_pipeline_and_reader(
    path: bytes, expected: int
) -> None:
    async with _body_server() as (port, calls, _), asyncio.timeout(5):
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            writer.write(_upload(b'echo') + b'ab')
            assert await calls.get() == (b'/echo', BODY_PENDING, b'')
            writer.write(b'cd' + _upload(path))
            status, _, data, _ = await read_http1_response(reader)
            assert (status, data) == (200, b'abcd')
            assert await calls.get() == (b'/echo', 0, b'abcd')
            assert await calls.get() == (b'/' + path, BODY_PENDING, b'')
            writer.write(b'next')
            status, _, data, _ = await read_http1_response(reader)
            assert (status, data) == (expected, b'next')
            assert await calls.get() == (b'/' + path, 0, b'next')
            assert calls.empty()
        finally:
            writer.close()
            await writer.wait_closed()


async def test_pending_body_h2_releases_credit_before_eof() -> None:
    async with (
        _body_server(
            h2_initial_stream_window_size=65535, h2_initial_connection_window_size=65535
        ) as (port, calls, _),
        asyncio.timeout(10),
    ):
        reader, writer, conn, authority = await open_h2_connection(port=port)
        responses = H2Responses(reader, writer, conn)

        async def begin(stream_id: int) -> None:
            conn.send_headers(
                stream_id,
                [
                    (b':method', b'POST'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/echo'),
                    (b'content-length', b'65536'),
                ],
            )
            await responses.flush()
            assert await calls.get() == (b'/echo', BODY_PENDING, b'')

        try:
            await begin(1)
            # Use all the connection credit, then abandon the first upload
            # one byte short. A sibling must still be able to make progress.
            for size in (16384, 16384, 16384, 16383):
                conn.send_data(1, b'z' * size)
            conn.reset_stream(1)
            await begin(3)
            # Neither stream can receive its full body in one window.
            data = b'x' * 65536
            offset = 0
            while offset < len(data):
                while not (window := conn.local_flow_control_window(3)):
                    await responses.read()
                chunk = data[
                    offset : offset + min(window, conn.max_outbound_frame_size)
                ]
                conn.send_data(3, chunk)
                await responses.flush()
                offset += len(chunk)
            conn.end_stream(3)
            await responses.flush()
            assert await responses.wait(3) == data
            assert await calls.get() == (b'/echo', 0, data)
            assert calls.empty()
        finally:
            writer.close()
            await writer.wait_closed()


@pytest.mark.parametrize('ending', ['timeout', 'disconnect', 'shutdown', 'error'])
async def test_pending_body_admission(ending: str) -> None:
    reader = writer = None
    try:
        async with (
            _body_server(
                limit_concurrency=1,
                timeout_request_body_idle=0.5 if ending == 'timeout' else None,
                timeout_graceful_shutdown=0.2,
            ) as (port, calls, _),
            asyncio.timeout(5),
        ):
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            path = b'fail' if ending == 'error' else b'echo'
            writer.write(_upload(path) + b'a')
            assert await calls.get() == (b'/' + path, BODY_PENDING, b'')
            if ending == 'error':
                assert (await read_http1_response(reader))[0] == 500
            else:
                other = await http1_request(
                    port=port, request=_upload(b'other') + b'full'
                )
                assert other[0] == 503
                if ending == 'disconnect':
                    writer.write_eof()
            if ending != 'shutdown':
                assert await reader.read() == b''
                status, _, data, _ = await http1_request(
                    port=port, request=_upload(b'other') + b'full'
                )
                assert (status, data) == (200, b'full')
                assert await calls.get() == (b'/other', 0, b'full')
        assert calls.empty()
        if ending == 'shutdown':
            assert await reader.read() == b''
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()


@pytest.mark.parametrize(
    'path',
    [b'invalid-error', b'invalid-task-after-emit', b'invalid-task', b'invalid-wait'],
)
async def test_rejected_callback_prevents_redispatch(path: bytes) -> None:
    async with _body_server() as (port, calls, started), asyncio.timeout(5):
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            pending = path == b'invalid-wait'
            writer.write(
                _upload(path) if pending else _upload(path, b'Content-Length: 0')
            )
            assert await calls.get() == (
                b'/' + path,
                BODY_PENDING if pending else 0,
                b'',
            )
            if pending:
                writer.write(b'body')
            assert (await read_http1_response(reader))[0] == 500
            assert not started.is_set()
            assert calls.empty()
        finally:
            writer.close()
            await writer.wait_closed()


@pytest.mark.parametrize('split', [False, True])
async def test_wait_requires_a_pending_body(
    split: bool, capfd: pytest.CaptureFixture[str]
) -> None:
    async with _body_server() as (port, calls, _), asyncio.timeout(5):
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            if split:
                writer.write(_upload(b'again'))
                assert await calls.get() == (b'/again', BODY_PENDING, b'')
                writer.write(b'body')
            else:
                writer.write(b'GET /again HTTP/1.1\r\nHost: local\r\n\r\n')
            assert (await read_http1_response(reader))[0] == 500
            assert await calls.get() == (b'/again', 0, b'body' if split else b'')
            assert 'WAIT requires' in capfd.readouterr().err
            assert calls.empty()
        finally:
            writer.close()
            await writer.wait_closed()


@pytest.mark.parametrize('case', ['task', 'expect', 'quoted', 'large', 'chunked'])
async def test_streaming_reader_starts_before_upload(case: str) -> None:
    async with (
        _body_server() as (port, calls, started),
        asyncio.timeout(5),
    ):
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            data = b'x' * (65537 if case == 'large' else 4)
            fields = f'Content-Length: {len(data)}'.encode()
            if case == 'expect':
                fields += b'\r\nExpect: 100-continue'
            if case == 'quoted':
                fields += b'\r\nExpect: x="a\xff\\",100-continue,b"'
            if case == 'chunked':
                fields = b'Transfer-Encoding: chunked'
            writer.write(_upload(b'task', fields))
            if case == 'expect':
                assert (await read_http1_response(reader))[0] == 100
            await started.wait()
            if case == 'task':
                assert await calls.get() == (b'/task', BODY_PENDING, b'')
            writer.write(b'4\r\nxxxx\r\n0\r\n\r\n' if case == 'chunked' else data)
            status, _, echoed, _ = await read_http1_response(reader)
            assert (status, echoed) == (201 if case == 'task' else 202, data)
            assert calls.empty()
        finally:
            writer.close()
            await writer.wait_closed()


async def test_fast_http_task_dispatch_and_contextvars_per_attempt() -> None:
    local = contextvars.ContextVar('path', default=b'unset')
    seen: list[tuple[bytes, bytes]] = []
    operations: dict[bytes, tuple[int, ...]] = {}
    started: list[bytes] = []
    reentered: list[str] = []

    @FAST_HANDLE_FN
    def handle(_provider, req_ptr) -> int:
        req = req_ptr.contents
        prepare = req.prepare_task
        path = req.path.to_bytes()
        seen.append((path, local.get()))
        local.set(path)
        if path == b'/zero':
            return 0  # No status can request a second application invocation.
        if path == b'/error':
            return FAST_ERROR
        if path == b'/missing':
            return FAST_HANDLED
        if path == b'/hit':
            operations[path] = (
                req.emit(req.sink, 200, None, 0, None, 0),
                prepare(req.sink, path),
            )
            return FAST_HANDLED
        # The provider drops its only reference to the payload on return.
        operations[path] = (prepare(req.sink, {'path': path}),)
        if path == b'/conflict':
            return 0
        if path == b'/bad-result':
            return 77
        if path == b'/task':
            operations[path] += (
                prepare(req.sink, b'replacement'),
                req.emit(req.sink, 204, None, 0, None, 0),
            )
        # Preparing must not eagerly run the callback or snapshot its context.
        local.set(b'prepared:' + path)
        return FAST_HANDLED

    cap, _keepalive = _make_capsule(handle)

    async def task(data, receive, send, disable_cancellation):
        path = data['path']
        started.append(path)
        current = asyncio.current_task()
        assert current is not None
        assert local.get() == b'prepared:' + path
        local.set(b'continued')
        await asyncio.sleep(0)
        assert asyncio.current_task() is current
        assert local.get() == b'continued'
        event = await receive()
        assert event['type'] == 'http.request'
        assert not event.get('more_body', False)
        await send({'type': 'http.response.start', 'status': 201})
        await send({'type': 'http.response.body', 'body': event.get('body', b'')})

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            with pytest.raises(TypeError, match='callable'):
                await send(_startup(app, cap, task=True))
            await send(_startup(app, cap, task=task))
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        reentered.append(scope['path'])
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': local.get()})

    async with running_server(app, Config(bind='127.0.0.1:0', lifespan='on')) as server:
        port = server_port(server)
        assert await h2_request(port=port, path='/hit') == (200, b'')
        assert await h2_request(
            port=port, path='/task', method='POST', body=b'one'
        ) == (201, b'one')
        for path in ('/zero', '/error', '/missing', '/conflict', '/bad-result'):
            status, _ = await h2_request(port=port, path=path)
            assert status == 500
        assert await h2_request(port=port, path='/after') == (201, b'')

    assert not reentered
    assert started == [b'/task', b'/after']
    assert operations == {
        b'/hit': (FAST_HANDLED, FAST_ERROR),
        b'/task': (FAST_HANDLED, FAST_ERROR, FAST_ERROR),
        b'/conflict': (FAST_HANDLED,),
        b'/bad-result': (FAST_HANDLED,),
        b'/after': (FAST_HANDLED,),
    }
    assert seen == [
        (b'/hit', b'unset'),
        (b'/task', b'unset'),
        (b'/zero', b'unset'),
        (b'/error', b'unset'),
        (b'/missing', b'unset'),
        (b'/conflict', b'unset'),
        (b'/bad-result', b'unset'),
        (b'/after', b'unset'),
    ]


async def test_prepared_asgi_task_keeps_the_match_and_real_scope() -> None:
    calls = []
    shared = []
    local = contextvars.ContextVar('match', default=b'')

    @FAST_HANDLE_FN
    def handle(_provider, req_ptr) -> int:
        req = req_ptr.contents
        path = req.path.to_bytes()
        if path == b'/missing':
            return FAST_HANDLED
        prepare = req.prepare_asgi_task
        headers = [
            (h.name.to_bytes(), h.value.to_bytes())
            for h in req.headers_ptr[: req.headers_len]
        ]
        match = (
            path,
            req.root_path.to_bytes(),
            req.raw_path.to_bytes(),
            req.query.to_bytes(),
            headers,
        )
        if prepare(req.sink, match) != FAST_HANDLED:
            return FAST_ERROR
        local.set(path)
        return FAST_WAIT if path == b'/wrong' else FAST_HANDLED

    cap, _keepalive = _make_capsule(handle)

    async def serve(match, scope, receive, send):
        path, root, raw, query, headers = match
        calls.append(path)
        assert path == scope['path'].encode() == local.get()
        assert root == scope.get('root_path', '').encode()
        assert raw == scope['raw_path']
        assert query == scope['query_string']
        assert headers == scope['headers']
        if root:
            assert root == b'/edge%20'
            assert raw == b'/%C3%A9'
            assert query == b'next=%2F'
            assert (b'x-forwarded-prefix', b'/edge%20') in headers
            assert b'x-forwarded-host' not in dict(headers)
        assert asyncio.current_task() is not None
        assert scope['state'].pop('shared') is shared
        assert 'http.response.early_hint' in scope['extensions']
        assert scope['client'][0] == '127.0.0.1'
        assert scope['asgi']['version'] == '3.0'
        await send._complete(201, [], await read_http_request_body(receive))

    async def app(scope, receive, send):
        if scope['type'] != 'lifespan':
            calls.append('replayed')
            raise AssertionError('a committed match must not be replayed')
        await receive()
        assert scope['extensions']['h2corn._http.dispatch.v1']['app_id'] == id(app)
        with pytest.raises(TypeError, match='callable'):
            await send(_startup(app, cap, asgi_task=True))
        scope['state']['shared'] = shared
        await send(_startup(app, cap, asgi_task=serve))
        await receive()
        assert scope['state']['shared'] is shared
        await send({'type': 'lifespan.shutdown.complete'})

    config = Config(
        bind='127.0.0.1:0',
        lifespan='on',
        proxy_headers=True,
        forwarded_fields=('stripped-prefix',),
        trusted_peers=('127.0.0.1',),
    )
    async with running_server(app, config) as server:
        port = server_port(server)
        assert await h2_request(
            port=port, path='/before', method='POST', body=b'one'
        ) == (201, b'one')
        assert await h2_request(
            port=port,
            path='/%C3%A9?next=%2F',
            extra_headers=[
                (b'x-forwarded-prefix', b'/edge%20'),
                (b'x-forwarded-host', b'example.test'),
            ],
        ) == (201, b'')
        for path in ('/missing', '/wrong'):
            status, _ = await h2_request(port=port, path=path)
            assert status == 500
        assert await h2_request(port=port, path='/after') == (201, b'')
    assert calls == [b'/before', '/edge%20/é'.encode(), b'/after']


@pytest.mark.parametrize('with_scope', [False, True])
@pytest.mark.parametrize('disable', [False, True])
async def test_fast_http_task_factory_and_disconnect(
    disable: bool, with_scope: bool
) -> None:
    loop = asyncio.get_running_loop()
    started = loop.create_future()
    disconnected = asyncio.Event()
    finish = asyncio.Event()

    @FAST_HANDLE_FN
    def handle(_provider, req_ptr) -> int:
        req = req_ptr.contents
        prepare = req.prepare_asgi_task if with_scope else req.prepare_task
        return prepare(req.sink, disable)

    cap, _keepalive = _make_capsule(handle)

    class CustomTask(asyncio.Task):
        pass

    def factory(loop, coro, **kwargs):
        return CustomTask(coro, loop=loop, **kwargs)

    async def task(data, receive, send, disable_cancellation):
        current = asyncio.current_task()
        assert isinstance(current, CustomTask)
        assert (await receive())['type'] == 'http.request'
        if data:
            disable_cancellation()
        started.set_result(current)
        assert (await receive())['type'] == 'http.disconnect'
        disconnected.set()
        await finish.wait()

    async def asgi_task(data, scope, receive, send):
        assert scope['http_version'] == '1.1'
        cap = scope['extensions']['h2corn._http.v1']
        await task(data, receive, send, cap['disable_cancellation'])

    registrations = []

    async def app(scope, receive, send):
        assert scope['type'] == 'lifespan'
        await receive()
        # Only the registration owns this callable after startup.
        callback = partial(asgi_task if with_scope else task)
        registrations.append(weakref.ref(callback))
        if with_scope:
            await send(_startup(app, cap, asgi_task=callback))
        else:
            await send(_startup(app, cap, task=callback))
        del callback
        await receive()
        await send({'type': 'lifespan.shutdown.complete'})

    config = Config(bind='127.0.0.1:0', lifespan='on')
    async with asyncio.timeout(5), running_server(app, config) as server:
        _, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        previous = loop.get_task_factory()
        loop.set_task_factory(factory)
        try:
            writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
            await writer.drain()
            request = await started
        finally:
            loop.set_task_factory(previous)
            writer.close()
            await writer.wait_closed()
        if disable:
            await disconnected.wait()
            finish.set()
            await request
        else:
            await asyncio.wait({request})
            assert request.cancelled()
        assert registrations[0]() is not None

    gc.collect()
    assert registrations[0]() is None


async def test_fast_http_middleware_bypass_and_rejection() -> None:
    cap, _keepalive, _ = _fixture()
    mw_calls: list[str] = []
    rejected_inner = False

    async def inner_app(scope, receive, send):
        nonlocal rejected_inner
        if scope['type'] == 'lifespan':
            await receive()
            fast_ext = scope['extensions']['h2corn._http.dispatch.v1']
            # Middleware wraps inner_app, so app_id != id(inner_app)
            assert fast_ext['app_id'] != id(inner_app)
            with pytest.raises(ValueError, match='top-level application'):
                await send(_startup(inner_app, cap))
            rejected_inner = True
            await send({'type': 'lifespan.startup.complete'})
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'from-asgi'})

    async def middleware(scope, receive, send):
        if scope['type'] == 'http':
            mw_calls.append(scope['path'])
        await inner_app(scope, receive, send)

    async with running_server(
        middleware, Config(bind='127.0.0.1:0', lifespan='auto')
    ) as server:
        port = server_port(server)
        status, data = await h2_request(port=port, path='/fast/should-not-bypass')
        assert (status, data) == (200, b'from-asgi')

    assert rejected_inner
    assert mw_calls == ['/fast/should-not-bypass']


async def test_fast_http_access_log_redacts_sensitive_query_params() -> None:
    # Keep the process-wide log sink isolated. The child does not inherit
    # pytest's import path when the suite runs with PYTHONSAFEPATH.
    script = """
import asyncio, json, sys
from h2corn import Config
sys.path.insert(0, sys.argv[1])
from tests.test_fast_http import _fixture, _startup
from tests._support import http1_request, running_server, server_port

async def main():
    cap, _keepalive, observed = _fixture()
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            await send(_startup(app, cap))
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        await send({'type': 'http.response.start', 'status': 204})
        await send({'type': 'http.response.body'})

    async with running_server(
        app,
        Config(bind='127.0.0.1:0', lifespan='auto'),
        access_log=True,
    ) as server:
        port = server_port(server)
        status, _, data, _ = await http1_request(
            port=port,
            request=b'GET /fast/auth?token=supersecret99&page=2 HTTP/1.1\\r\\nHost: a\\r\\n\\r\\n',
        )
        assert status == 200
        assert json.loads(data)['query'] == 'token=supersecret99&page=2'
        assert observed[0]['query'] == 'token=supersecret99&page=2'

asyncio.run(main())
"""
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        '-c',
        script,
        str(Path(__file__).resolve().parents[1]),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    assert process.returncode == 0, stderr.decode()
    combined = stdout.decode() + stderr.decode()
    assert 'supersecret99' not in combined
    assert '/fast/auth?token=REDACTED&page=2' in combined


async def test_lifespan_auto_still_falls_back_when_app_ignores_lifespan() -> None:
    async def http_only_app(scope, receive, send):
        assert scope['type'] == 'http'
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'ok'})

    async with running_server(
        http_only_app, Config(bind='127.0.0.1:0', lifespan='auto')
    ) as server:
        port = server_port(server)
        assert await h2_request(port=port, path='/') == (200, b'ok')


async def test_fast_http_abandoned_auto_registration_is_not_committed() -> None:
    cap, _keepalive, _ = _fixture()

    async def app(scope, receive, send):
        await receive()
        with pytest.raises(TypeError, match='callable'):
            await send(_startup(app, cap, task=False))
        raise NotImplementedError

    runner = LifespanRunner(app)
    await runner.startup(required=False)
    assert runner.fast_handler is None


async def test_fast_http_abi_validation_rejects_invalid_capsules() -> None:
    @FAST_HANDLE_FN
    def dummy(_provider, _req) -> int:
        return FAST_ERROR

    c_name, k1 = _make_capsule(dummy, name=b'h2corn.http.fast.v99')
    c_size, k2 = _make_capsule(dummy, struct_size=8)
    c_req, k3 = _make_capsule(dummy, request_size=8)
    c_null, k4 = _make_capsule(dummy, null_handle=True)
    c_large, k5 = _make_capsule(dummy, struct_size=24)
    _keepalives = (k1, k2, k3, k4, k5)
    bad_cases = [
        ('not-a-capsule', TypeError),
        (c_name, ValueError),
        (c_size, ValueError),
        (c_req, ValueError),
        (c_large, ValueError),
        (c_null, ValueError),
    ]

    for bad_handler, exc_type in bad_cases:

        async def app(scope, receive, send, handler=bad_handler, expected=exc_type):
            await receive()
            with pytest.raises(expected):
                await send(_startup(app, handler))
            await send({'type': 'lifespan.startup.complete'})
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})

        runner = LifespanRunner(app)
        await runner.startup(required=True)
        await runner.shutdown()


async def test_h2_single_body_coalescing_and_body_limits() -> None:
    async def echo_app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            await send({'type': 'lifespan.startup.complete'})
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        chunks = []
        while True:
            event = await receive()
            chunks.append(event.get('body', b''))
            if not event.get('more_body', False):
                break
        body = b''.join(chunks)
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [(b'content-type', b'application/octet-stream')],
        })
        await send({'type': 'http.response.body', 'body': body})

    async with running_server(
        echo_app,
        Config(bind='127.0.0.1:0', lifespan='auto', limit_request_body_size=1024),
    ) as server:
        port = server_port(server)
        # Small H2 POST (coalesced into HttpRequestBody::Single)
        assert await h2_request(
            port=port, method='POST', path='/echo', body=b'small-post'
        ) == (
            200,
            b'small-post',
        )
        # Empty H2 POST
        assert await h2_request(port=port, method='POST', path='/echo', body=b'') == (
            200,
            b'',
        )
        # Oversized H2 POST with declared content-length rejected with 413
        status, _ = await h2_request(
            port=port,
            method='POST',
            path='/echo',
            body=b'x' * 2048,
            extra_headers=[(b'content-length', b'2048')],
        )
        assert status == 413
        # Oversized H2 POST without content-length resets stream
        with pytest.raises(ConnectionAbortedError):
            await h2_request(port=port, method='POST', path='/echo', body=b'x' * 2048)


@pytest.mark.parametrize('ending', ['credit', 'reset'])
async def test_fast_http_emit_without_response_credit(ending: str) -> None:
    # The connection's 2 MiB response budget less the two reserved prefixes.
    ordinary_credit = 2 * 1024 * 1024 - 2 * 16 * 1024
    # Longer than a reserved prefix, so it has to wait for ordinary credit.
    payload = b'f' * 65536
    emitted: list[int] = []
    handled = asyncio.Event()
    loop = asyncio.get_running_loop()
    asgi_paths: list[str] = []
    body_buf = ctypes.create_string_buffer(payload, len(payload))

    @FAST_HANDLE_FN
    def handle(_provider, req_ptr) -> int:
        req = req_ptr.contents
        if req.path.to_bytes() != b'/fast':
            return req.prepare_asgi_task(req.sink, None)
        address = ctypes.addressof(body_buf)
        emitted.append(req.emit(req.sink, 200, None, 0, address, len(payload)))
        loop.call_soon_threadsafe(handled.set)
        return FAST_HANDLED

    cap, _keepalive = _make_capsule(handle)

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            await send(_startup(app, cap, asgi_task=_unmatched(app)))
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        asgi_paths.append(scope['path'])
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'x' * ordinary_credit})

    async with running_server(app, Config(bind='127.0.0.1:0', lifespan='on')) as server:
        # No stream window: queued DATA holds the connection's response budget.
        reader, writer, conn, authority = await open_h2_connection(
            port=server_port(server), initial_window_size=0
        )
        responses = H2Responses(reader, writer, conn)

        def request(stream_id: int, path: bytes) -> None:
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

        async def read_status(stream_id: int) -> None:
            while stream_id not in responses.status:
                await responses.read()

        try:
            async with asyncio.timeout(10):
                request(1, b'/fill')
                await responses.flush()
                await read_status(1)

                request(3, b'/fast')
                await responses.flush()
                await handled.wait()
                assert emitted == [FAST_HANDLED]
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(read_status(3), 0.2)

                if ending == 'reset':
                    conn.reset_stream(3, h2.errors.ErrorCodes.CANCEL)
                else:
                    conn.increment_flow_control_window(len(payload), 3)
                conn.increment_flow_control_window(ordinary_credit, 1)
                conn.increment_flow_control_window(ordinary_credit + len(payload))
                await responses.flush()

                assert await responses.wait(1) == b'x' * ordinary_credit
                if ending == 'credit':
                    assert await responses.wait(3) == payload
                    assert responses.status[3] == 200

                # The connection keeps serving, and the handler ran once.
                request(5, b'/fast')
                conn.increment_flow_control_window(len(payload), 5)
                conn.increment_flow_control_window(len(payload))
                await responses.flush()
                assert await responses.wait(5) == payload
        finally:
            writer.close()
            await writer.wait_closed()

    assert emitted == [FAST_HANDLED, FAST_HANDLED]
    assert asgi_paths == ['/fill']

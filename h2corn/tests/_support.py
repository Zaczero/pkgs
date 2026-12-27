import asyncio
import os
import socket
import sys
from collections.abc import AsyncGenerator, Callable, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from pathlib import Path

import h2.config
import h2.connection
import h2.events
import h2.settings
from h2corn import Config, Server
from h2corn._config import TcpBindSpec, parse_bind_spec


class ForwardingTask:
    """A factory handle that forwards subscriptions to the underlying task."""

    def __init__(self, task: asyncio.Task):
        self.task = task

    def __getattr__(self, name):
        return getattr(self.task, name)

    def __await__(self):
        return self.task.__await__()


@contextmanager
def forward_tasks(
    app, wrap: Callable[[asyncio.Task], ForwardingTask] = ForwardingTask
) -> Generator[None, None, None]:
    """Instrument only the supplied application coroutine, not its caller."""

    def trace(loop, coro, **kwargs):
        task = asyncio.Task(coro, loop=loop, **kwargs)
        return wrap(task) if getattr(coro, 'cr_code', None) is app.__code__ else task

    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    try:
        # Exercise the loop's structural Future protocol, not a Future subclass.
        loop.set_task_factory(trace)  # pyright: ignore[reportArgumentType]
        yield
    finally:
        loop.set_task_factory(previous)


def gil_is_disabled() -> bool:
    """Return whether this CPython process is currently running without the GIL."""
    is_gil_enabled = getattr(sys, '_is_gil_enabled', None)
    return callable(is_gil_enabled) and not is_gil_enabled()


def open_fd_count() -> int:
    """Count this process's descriptors or handles."""
    if sys.platform == 'win32':
        import psutil

        return psutil.Process().num_handles()
    fd_dir = '/proc/self/fd' if os.path.isdir('/proc/self/fd') else '/dev/fd'
    return len(os.listdir(fd_dir))


@asynccontextmanager
async def close_on_error(writer: asyncio.StreamWriter) -> AsyncGenerator[None, None]:
    """Release a client connection if setup fails before ownership is returned."""
    try:
        yield
    except BaseException:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass
        raise


async def open_h2_connection(
    *,
    host: str = '127.0.0.1',
    port: int | None = None,
    uds: Path | None = None,
    prefix: bytes = b'',
    max_header_list_size: int | None = None,
    initial_window_size: int | None = None,
) -> tuple[
    asyncio.StreamReader,
    asyncio.StreamWriter,
    h2.connection.H2Connection,
    bytes,
]:
    if uds is not None:
        reader, writer = await asyncio.open_unix_connection(uds)
        authority = b'localhost'
    else:
        assert port is not None
        reader, writer = await asyncio.open_connection(host, port)
        # An IPv6 literal must be bracketed in an authority (RFC 3986 §3.2.2);
        # unbracketed, it is malformed and the server is right to refuse it.
        literal = f'[{host}]' if ':' in host else host
        authority = f'{literal}:{port}'.encode()

    async with close_on_error(writer):
        conn = h2.connection.H2Connection(
            config=h2.config.H2Configuration(client_side=True, header_encoding=None)
        )
        settings = {
            h2.settings.SettingCodes(key): value
            for key, value in conn.local_settings.items()
        }
        if max_header_list_size is not None:
            settings[h2.settings.SettingCodes.MAX_HEADER_LIST_SIZE] = (
                max_header_list_size
            )
            # h2 applies an advertised setting to its decoder on the peer's ACK.
            # A peer may answer the opening request in the same read as that ACK,
            # so accept the advertised limit from the first response frame too.
            conn.decoder.max_header_list_size = max_header_list_size
        if initial_window_size is not None:
            # Advertised in the opening SETTINGS, so the server never has stream
            # credit to write DATA into. Only the connection's own outbound byte
            # budget can bound what it queues.
            settings[h2.settings.SettingCodes.INITIAL_WINDOW_SIZE] = initial_window_size
        conn.local_settings = h2.settings.Settings(client=True, initial_values=settings)
        conn.initiate_connection()
        writer.write(prefix + conn.data_to_send())
        await writer.drain()
    return reader, writer, conn, authority


def encode_h2_frame(
    frame_type: int,
    payload: bytes = b'',
    *,
    flags: int = 0,
    stream_id: int = 0,
) -> bytes:
    return (
        len(payload).to_bytes(3, 'big')
        + bytes([frame_type, flags])
        + (stream_id & 0x7FFF_FFFF).to_bytes(4, 'big')
        + payload
    )


async def read_raw_h2_frames(
    reader: asyncio.StreamReader,
    *,
    timeout: float = 5.0,
    stop_at_goaway: bool = True,
    until: Callable[[tuple[int, int, int, bytes]], bool] | None = None,
) -> list[tuple[int, int, int, bytes]]:
    """Read raw HTTP/2 frames as ``(type, flags, stream_id, payload)`` tuples
    until the requested frame, GOAWAY (optional), peer close, or inactivity.

    A requested frame must arrive within ``timeout``; an observation without
    a completion predicate instead returns the frames seen before inactivity.
    """
    frames = []
    try:
        while True:
            header = await asyncio.wait_for(reader.readexactly(9), timeout=timeout)
            length = int.from_bytes(header[:3], 'big')
            frame_type = header[3]
            flags = header[4]
            stream_id = int.from_bytes(header[5:9], 'big') & 0x7FFF_FFFF
            payload = await asyncio.wait_for(
                reader.readexactly(length), timeout=timeout
            )
            frames.append((frame_type, flags, stream_id, payload))
            if until is not None and until(frames[-1]):
                return frames
            if stop_at_goaway and frame_type == 0x07:
                return frames
    except (asyncio.IncompleteReadError, TimeoutError):
        if until is not None:
            raise
        return frames


async def read_raw_h2_stream(
    reader: asyncio.StreamReader, stream_id: int
) -> list[tuple[int, int, int, bytes]]:
    """Read through a response's END_STREAM, retaining intervening frames."""
    frames = await read_raw_h2_frames(
        reader,
        until=lambda frame: (
            frame[2] == stream_id
            and (
                frame[0] == 0x03 or (frame[0] in (0x00, 0x01) and bool(frame[1] & 0x01))
            )
        ),
    )
    frame_type, flags, received_stream, _ = frames[-1]
    assert received_stream == stream_id and frame_type in (0x00, 0x01) and flags & 1, (
        f'stream {stream_id} did not complete: {frames}'
    )
    return frames


class H2Responses:
    """One socket reader for finite responses that may finish out of order."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        conn: h2.connection.H2Connection,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.conn = conn
        self.status: dict[int, int] = {}
        self.headers: dict[int, list[tuple[bytes, bytes]]] = {}
        self.data: dict[int, bytearray] = {}
        self.trailers: dict[int, list[tuple[bytes, bytes]]] = {}
        self.done: set[int] = set()
        self.reset: dict[int, int] = {}

    async def flush(self) -> None:
        pending = self.conn.data_to_send()
        if pending:
            self.writer.write(pending)
            await self.writer.drain()

    async def read(self) -> None:
        data = await self.reader.read(65535)
        if not data:
            raise ConnectionAbortedError('response stream ended unexpectedly')
        for event in self.conn.receive_data(data):
            if isinstance(event, h2.events.ResponseReceived):
                self.status[event.stream_id] = int(dict(event.headers)[b':status'])
                self.headers[event.stream_id] = [
                    (k, v) for k, v in event.headers if k != b':status'
                ]
                self.data[event.stream_id] = bytearray()
            elif isinstance(event, h2.events.TrailersReceived):
                self.trailers.setdefault(event.stream_id, []).extend(event.headers)
            elif isinstance(event, h2.events.DataReceived):
                self.data[event.stream_id].extend(event.data)
                self.conn.acknowledge_received_data(
                    event.flow_controlled_length, event.stream_id
                )
            elif isinstance(event, h2.events.StreamEnded):
                self.done.add(event.stream_id)
            elif isinstance(event, h2.events.StreamReset):
                self.reset[event.stream_id] = int(event.error_code)
        await self.flush()

    async def wait(self, stream_id: int) -> bytes:
        while stream_id not in self.done:
            if stream_id in self.reset:
                raise ConnectionAbortedError(
                    f'stream {stream_id} reset: {self.reset[stream_id]}'
                )
            await self.read()
        return bytes(self.data[stream_id])


async def read_h2_response(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    conn: h2.connection.H2Connection,
    stream_id: int,
) -> tuple[int, bytes, list[tuple[bytes, bytes]]]:
    """Read a single reply. For multiplexed requests retain one H2Responses."""
    responses = H2Responses(reader, writer, conn)
    body = await responses.wait(stream_id)
    return responses.status[stream_id], body, responses.trailers.get(stream_id, [])


async def finish_h2_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    conn: h2.connection.H2Connection,
) -> None:
    """Stop a one-shot HTTP/2 session and consume the peer's remaining output."""
    async with asyncio.timeout(HANG_BOUND):
        conn.close_connection()
        writer.write(conn.data_to_send())
        await writer.drain()
        # A half-close leaves the final server output readable and lets the
        # server cancel any app still parked after returning its response.
        if writer.can_write_eof():
            writer.write_eof()
        while await reader.read(65_536):
            pass


@asynccontextmanager
async def two_listener_server(app, config: Config):
    """Serve the same host on distinct ports, not a shared port-zero bind."""
    with socket.create_server(('127.0.0.1', 0)) as first:
        if sys.platform == 'win32':
            # fd:// requires POSIX descriptors. Keep both choices distinct
            # until we have to hand the port numbers back to the server.
            with socket.create_server(('127.0.0.1', 0)) as second:
                bind = tuple(f'127.0.0.1:{s.getsockname()[1]}' for s in (first, second))
            first.close()
        else:
            bind = (f'fd://{first.fileno()}', '127.0.0.1:0')
        async with running_server(app, replace(config, bind=bind)) as server:
            ports = server_port(server), server_port(server, 1)
            assert ports[0] != ports[1]
            yield ports


def proxy_v1_prefix(
    *,
    transport: str = 'TCP4',
    client_host: str,
    server_host: str,
    client_port: int,
    server_port: int,
) -> bytes:
    return f'PROXY {transport} {client_host} {server_host} {client_port} {server_port}\r\n'.encode()


def proxy_v2_prefix(
    *,
    client_host: str,
    server_host: str,
    client_port: int,
    server_port: int,
    tlvs: bytes = b'',
) -> bytes:
    payload = (
        socket.inet_aton(client_host)
        + socket.inet_aton(server_host)
        + client_port.to_bytes(2, 'big')
        + server_port.to_bytes(2, 'big')
        + tlvs
    )
    return (
        b'\r\n\r\n\x00\r\nQUIT\n'
        + bytes([0x21])
        + bytes([0x11])
        + len(payload).to_bytes(2, 'big')
        + payload
    )


async def h2_request_with_headers(
    *,
    host: str = '127.0.0.1',
    port: int | None = None,
    uds: Path | None = None,
    method: str = 'GET',
    path: str = '/',
    body: bytes = b'',
    extra_headers: Sequence[tuple[bytes, bytes]] | None = None,
    prefix: bytes = b'',
) -> tuple[int, list[tuple[bytes, bytes]], bytes, list[tuple[bytes, bytes]]]:
    reader, writer, conn, authority = await open_h2_connection(
        host=host,
        port=port,
        uds=uds,
        prefix=prefix,
    )
    try:
        stream_id = conn.get_next_available_stream_id()
        headers = [
            (b':method', method.encode()),
            (b':scheme', b'http'),
            (b':authority', authority),
            (b':path', path.encode()),
        ]
        if extra_headers is not None:
            headers.extend(extra_headers)
        conn.send_headers(stream_id, headers, end_stream=not body)
        if body:
            conn.send_data(stream_id, body, end_stream=True)
        writer.write(conn.data_to_send())
        await writer.drain()
        responses = H2Responses(reader, writer, conn)
        async with asyncio.timeout(HANG_BOUND):
            data = await responses.wait(stream_id)
        await finish_h2_connection(reader, writer, conn)
        return (
            responses.status[stream_id],
            responses.headers[stream_id],
            data,
            responses.trailers.get(stream_id, []),
        )
    finally:
        writer.close()
        await writer.wait_closed()


async def h2_request(
    *,
    host: str = '127.0.0.1',
    port: int | None = None,
    uds: Path | None = None,
    method: str = 'GET',
    path: str = '/',
    body: bytes = b'',
    extra_headers: list[tuple[bytes, bytes]] | None = None,
    prefix: bytes = b'',
) -> tuple[int, bytes]:
    status, _, response_body, _ = await h2_request_with_headers(
        host=host,
        port=port,
        uds=uds,
        method=method,
        path=path,
        body=body,
        extra_headers=extra_headers,
        prefix=prefix,
    )
    return status, response_body


async def read_http_request_body(receive) -> bytes:
    chunks = bytearray()
    while True:
        message = await receive()
        assert message['type'] == 'http.request', message
        chunks.extend(message.get('body', b''))
        if not message.get('more_body', False):
            return bytes(chunks)


async def http1_request(
    *,
    port: int,
    request: bytes,
    head_only: bool = False,
) -> tuple[int, dict[bytes, bytes], bytes, list[tuple[bytes, bytes]]]:
    reader, writer = await asyncio.open_connection('127.0.0.1', port)
    try:
        writer.write(request)
        await writer.drain()
        return await read_http1_response(reader, head_only=head_only)
    finally:
        writer.close()
        await writer.wait_closed()


async def read_http1_response(
    reader: asyncio.StreamReader,
    *,
    head_only: bool = False,
) -> tuple[int, dict[bytes, bytes], bytes, list[tuple[bytes, bytes]]]:
    head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), timeout=5)
    lines = head[:-4].split(b'\r\n')
    status = int(lines[0].split(b' ', 2)[1])
    headers = {}
    for line in lines[1:]:
        name, value = line.split(b':', 1)
        headers[name.lower()] = value.strip()

    body = bytearray()
    trailers: list[tuple[bytes, bytes]] = []
    # RFC 9112 section 6.3: a response to HEAD and any 1xx, 204 or 304 is
    # terminated by the blank line whatever length fields it carries, so a
    # `Content-Length` describing the representation a GET would have returned
    # must not be read as a body. 205 is deliberately absent from that list.
    if head_only or status < 200 or status in {204, 304}:
        return status, headers, bytes(body), trailers
    if headers.get(b'transfer-encoding') == b'chunked':
        while True:
            line = await asyncio.wait_for(reader.readuntil(b'\r\n'), timeout=5)
            size = int(line[:-2].split(b';', 1)[0], 16)
            if size == 0:
                while True:
                    line = await asyncio.wait_for(reader.readuntil(b'\r\n'), timeout=5)
                    if line == b'\r\n':
                        break
                    name, value = line[:-2].split(b':', 1)
                    trailers.append((name.lower(), value.strip()))
                break
            body.extend(await asyncio.wait_for(reader.readexactly(size), timeout=5))
            assert await asyncio.wait_for(reader.readexactly(2), timeout=5) == b'\r\n'
    elif (content_length := headers.get(b'content-length')) is not None:
        body.extend(
            await asyncio.wait_for(
                reader.readexactly(int(content_length)),
                timeout=5,
            )
        )
    return status, headers, bytes(body), trailers


#: Drain budget for a serve() the test did not configure itself. The production
#: default is 30 s; a test that parks a handler forever spends this once, so it
#: is also the largest single cost in the suite and tempting to shrink.
#:
#: Do not. It is spent twice -- once letting requests finish, once letting
#: cancellation clean up -- and a request that outruns `2 x` this makes serve()
#: raise `requests still running`, in whichever test happened to be holding a
#: connection when the box got busy. At 0.25 that surfaced on a loaded runner
#: as a TLS test failing 0.5 s into its own shutdown. Cheap teardown is not
#: worth buying with a failure mode that lands somewhere else.
_TEST_GRACEFUL_SHUTDOWN = 2.0
#: How long to wait for something that must happen anyway: readiness, a port, a
#: stop, a signal reaching a child, workers appearing under a supervisor.
#:
#: None of those is a claim under test, so this bounds a hang and nothing else.
#: It costs nothing when the event arrives on time and only a genuinely broken
#: run ever spends it -- which is why it is sized for the worst runner rather
#: than the median one. At load 50 this suite's wall clock doubles and budgets
#: of 5 to 10 s start failing across the subprocess tests, all at once, on
#: whichever of them the scheduler happened to starve.
#:
#: A budget that *is* the claim does not belong here. It lives in the test that
#: makes the claim, and gets measured rather than padded.
HANG_BOUND = 30.0
_PRODUCTION_GRACEFUL_SHUTDOWN = Config().timeout_graceful_shutdown


@asynccontextmanager
async def running_server(app, config: Config, *, access_log: bool = False):
    # Only when the test expressed no opinion: one that *is* about shutdown
    # timing passes its own value and keeps it.
    if config.timeout_graceful_shutdown == _PRODUCTION_GRACEFUL_SHUTDOWN:
        config = replace(config, timeout_graceful_shutdown=_TEST_GRACEFUL_SHUTDOWN)
    # pytest's fd capture is a regular file; request logging would start a
    # process-wide writer that can outlive an individual in-process test.
    config = replace(config, access_log=access_log)
    server = Server(app, config)
    async with serving_task(server):
        yield server


@asynccontextmanager
async def upload_server():
    """Observe an incomplete request and its disconnect before shutting down."""
    events: asyncio.Queue[str] = asyncio.Queue()

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            assert (await receive())['type'] == 'lifespan.startup'
            await send({'type': 'lifespan.startup.complete'})
            assert (await receive())['type'] == 'lifespan.shutdown'
            await send({'type': 'lifespan.shutdown.complete'})
            return
        while True:
            message = await receive()
            events.put_nowait(message['type'])
            if not message.get('more_body', False):
                return

    async def abort(writer: asyncio.StreamWriter) -> None:
        try:
            await writer.drain()
            assert await asyncio.wait_for(events.get(), HANG_BOUND) == 'http.request'
        finally:
            writer.close()
            await writer.wait_closed()
        assert await asyncio.wait_for(events.get(), HANG_BOUND) == 'http.disconnect'

    async with running_server(app, Config(bind='127.0.0.1:0')) as server:
        yield server_port(server), abort


@asynccontextmanager
async def serving_task(server: Server, timeout: float = HANG_BOUND):
    """Own a generation even if the caller leaves during startup."""
    task = asyncio.create_task(server.serve())
    try:
        await _wait_for_readiness(server, task, timeout)
        yield task
    finally:
        await stop_serving(server, task)


async def stop_serving(server: Server, task: asyncio.Task) -> None:
    """Settle one `serve()` lifecycle, then report whatever ended it.

    A serve left running outlives the test that started it. Loop teardown
    then cancels it and gathers with no bound of its own, wedging the worker
    somewhere no pytest timeout reaches -- so one abandoned serve costs a
    whole CI job instead of one red test.

    `serve()` returning is the caller's boundary rather than the end of the
    lifecycle: the generation owns the app and its shards until it releases,
    and those are the tasks teardown finds. Both are waited for here, and
    every wait is bounded -- `asyncio.wait_for` cancels what it waits on and
    then awaits that cancellation with no bound, which is the hang this
    exists to prevent.
    """
    if not task.done():
        server.shutdown()
        done, _pending = await asyncio.wait((task,), timeout=HANG_BOUND)
        if not done:
            task.cancel()
            done, _pending = await asyncio.wait((task,), timeout=HANG_BOUND)
            if not done:
                raise TimeoutError('serve() did not finish after cancellation')
    await asyncio.wait_for(server.wait_closed(), timeout=HANG_BOUND)
    if not task.cancelled() and (error := task.exception()) is not None:
        raise error


def server_port(server: Server, index: int = 0) -> int:
    """Kernel-assigned port of the server's `index`-th TCP listener."""
    ports = [
        spec.port
        for address in server.addresses
        if isinstance(spec := parse_bind_spec(address), TcpBindSpec)
    ]
    if index >= len(ports):
        raise AssertionError(f'no TCP listener {index}: {server.addresses!r}')
    return ports[index]


async def wait_for_server(
    server: Server,
    task: asyncio.Task,
    timeout: float = HANG_BOUND,
) -> None:
    """Hand a running server back to a test that manages shutdown itself."""
    try:
        await _wait_for_readiness(server, task, timeout)
    except BaseException:
        await stop_serving(server, task)
        raise


async def _wait_for_readiness(
    server: Server, task: asyncio.Task, timeout: float
) -> None:
    """Wait until `server` is accepting connections.

    `Server.wait_started()` is the server's own readiness signal, so there
    is nothing to poll; racing it against the serve task turns a startup
    failure into that failure rather than a timeout.
    """
    waiting = asyncio.create_task(server.wait_started())
    try:
        done, _pending = await asyncio.wait(
            (waiting, task), timeout=timeout, return_when=asyncio.FIRST_COMPLETED
        )
        if not done:
            raise TimeoutError('timed out waiting for the server to start serving')
        if task in done:
            task.result()
            raise AssertionError('server task finished before it started serving')
        await waiting
    finally:
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)


async def assert_serve_reusable(server: Server, timeout: float = HANG_BOUND) -> None:
    """The server accepts a fresh serve() lifecycle after the previous ended."""
    async with serving_task(server, timeout) as task:
        server.shutdown()
        done, _pending = await asyncio.wait((task,), timeout=timeout)
        assert done, 'serve() did not return after shutdown()'


async def wait_for_port(port: int, timeout: float = HANG_BOUND) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.1)
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                return
        if loop.time() >= deadline:
            raise TimeoutError(f'timed out waiting for port {port}')
        await asyncio.sleep(0.01)

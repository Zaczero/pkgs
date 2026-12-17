"""Python interpreter and native ownership boundaries."""

from __future__ import annotations

import asyncio
import gc
import subprocess
import sys
import weakref
from array import array
from collections import UserDict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from ipaddress import IPv4Interface
from struct import pack
from sysconfig import get_config_var
from textwrap import dedent
from threading import Barrier
from typing import TYPE_CHECKING

import pytest
from gres import (
    EwkbGeometry,
    HalfVector,
    Identifier,
    JsonDocument,
    PgValue,
    Query,
    Vector,
    errors,
)
from gres._lib import (
    Deferred,
    PackedGroup,
    Projection,
    RangeCodec,
    RecordCodec,
    RowChecks,
    RowEncoder,
    pack_group,
    prepared_statement,
)
from gres._query import LiteralAtom

if TYPE_CHECKING:
    from collections.abc import Callable

    from conftest import Postgres
    from gres import Connection
    from gres._lib import SessionHandle


def _native_session(db: Connection) -> SessionHandle:
    backend = db._backend  # pyright: ignore[reportPrivateUsage] - Test the binding owner directly.
    assert backend is not None
    return backend


@pytest.mark.parametrize(
    'edge',
    [
        'range-convert',
        'range-finalize',
        'record-adapt',
        'record-finish',
        'record-factory',
        'record-extract',
    ],
)
def test_native_codec_releases_callback_cycle(edge: str) -> None:
    def cycle() -> weakref.ReferenceType[object]:
        # A local adapter often closes over the state it is configuring.
        def adapt(value: object) -> bytes:
            return bytes(f'{codec}:{value}', 'utf-8')

        match edge:
            case 'range-convert':
                codec = RangeCodec(None, int, convert=adapt)
            case 'range-finalize':
                codec = RangeCodec(None, int, finalize=adapt)
            case 'record-adapt':
                codec = RecordCodec([('field', 23, None, adapt, None)])
            case 'record-finish':
                codec = RecordCodec([('field', 23, None, None, adapt)])
            case 'record-factory':
                codec = RecordCodec([], factory=adapt)
            case _:
                codec = RecordCodec([], extract=adapt)
        return weakref.ref(adapt)

    ref = cycle()
    gc.collect()
    assert ref() is None


def test_builtin_error_subclasses() -> None:
    assert issubclass(errors.ConnectionError, (errors.Error, ConnectionError))
    assert issubclass(errors.TimeoutError, (errors.Error, TimeoutError))


def test_row_checks_release_column_key_cycle() -> None:
    class Key(str):
        __slots__ = ('__weakref__', 'plan')
        plan: RowChecks

    key = Key('count')
    key.plan = RowChecks([], [], [key])
    ref = weakref.ref(key)
    del key
    gc.collect()
    assert ref() is None


def test_native_copy_encoder_releases_carrier_cycle() -> None:
    def cycle() -> weakref.ReferenceType[type]:
        class Carrier:
            @staticmethod
            def encoder() -> RowEncoder:
                return encoder

        encoder = RowEncoder([], Carrier, None)
        return weakref.ref(Carrier)

    ref = cycle()
    gc.collect()
    assert ref() is None


def test_native_copy_encoder_survives_collection_in_adapter(postgres: Postgres) -> None:
    async def cycle() -> weakref.ReferenceType[Callable[[object], object]]:
        async with postgres.connect() as db:
            backend = _native_session(db)
            (entry,) = await backend.describe_types([23])

        calls: list[int] = []

        def adapter(value: object) -> object:
            gc.collect()
            calls.append(id(encoder))
            return value

        ref = weakref.ref(adapter)
        encoder = RowEncoder([('number', entry, None, adapter, None)], PgValue, None)
        encoder.push((42,))
        assert encoder.take() is not None
        assert calls == [id(encoder)]
        return ref

    ref = asyncio.run(cycle())
    gc.collect()
    assert ref() is None


def test_native_row_and_parameter_container_dispatch(postgres: Postgres) -> None:
    class DictDefault(dict[str, int]):
        def __missing__(self, _key: str) -> int:
            return 17

    async def run() -> None:
        async with postgres.connect() as db:
            backend = _native_session(db)
            arguments = (Query, Identifier, LiteralAtom, None, False, False)
            for value in ((42,), [42]):
                _, bound, _ = backend.bind_text('SELECT $1::integer', value, *arguments)
                assert bound == [42]
            _, bound, _ = backend.bind_text(
                'SELECT $number::integer', DictDefault(), *arguments
            )
            assert bound == [17]
            _, slots, _ = backend.batch_text(
                'SELECT $number::integer, $optional::integer',
                {'optional': 9},
                *arguments,
            )
            assert slots.bind({'number': 42}) == [42, 9]
            assert slots.bind(DictDefault(number=42)) == [42, 17]
            with pytest.raises(errors.EncodingError, match=r'\$number:'):
                slots.bind({})

            (entry,) = await backend.describe_types([23])
            for row in ((42,), [42], {'number': 42}, DictDefault()):
                encoder = RowEncoder(
                    [('number', entry, None, None, None)], PgValue, None
                )
                encoder.push(row)
                assert encoder.take() is not None
            encoder = RowEncoder([('number', entry, None, None, None)], PgValue, None)
            with pytest.raises(
                errors.EncodingError, match=r"COPY row 1: column 'number'.*mapping key"
            ) as missing:
                encoder.push({})
            assert missing.value.column_name == 'number'

    asyncio.run(run())


def test_deferred_literal_releases_payload_cycle(postgres: Postgres) -> None:
    class Payload:
        deferred: Deferred

    async def cycle() -> weakref.ReferenceType[Payload]:
        payload = Payload()
        async with postgres.connect() as db:
            backend = _native_session(db)
            deferred, _, _ = backend.bind_text(
                'SELECT $1::integer',
                (LiteralAtom(payload, Query('integer')),),
                Query,
                Identifier,
                LiteralAtom,
                None,
                False,
                False,
            )
            assert isinstance(deferred, Deferred)
            payload.deferred = deferred
        return weakref.ref(payload)

    ref = asyncio.run(cycle())
    gc.collect()
    assert ref() is None


def test_packed_group_releases_saved_exception_cycle(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Token:
        pass

    class CapturedError(errors.EncodingError):
        group: PackedGroup

        def __init__(self, message: str) -> None:
            super().__init__(message)
            self.token = Token()
            observed.append(self)

    observed: list[CapturedError] = []
    monkeypatch.setattr(errors, 'EncodingError', CapturedError)

    async def cycle() -> weakref.ReferenceType[Token]:
        async with postgres.connect() as db:
            backend = _native_session(db)
            await db.execute('CREATE TEMP TABLE pending_group (value text)')
            sql = 'INSERT INTO pending_group VALUES ($1)'
            _, slots, origins = backend.batch_text(
                sql,
                None,
                Query,
                Identifier,
                LiteralAtom,
                None,
                False,
                False,
            )
            description = await backend.prepare(sql, False, None, origins)
            group = await pack_group(description, slots, [('a',), ('too long',)], 0, 2)
            assert group is not None
            (error,) = observed
            observed.clear()
            # A saved traceback or application attribute can point back to its group.
            error.group = group
        return weakref.ref(error.token)

    ref = asyncio.run(cycle())
    gc.collect()
    assert ref() is None


def test_native_prepared_close_does_not_clear_admitted_state(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            backend = _native_session(db)
            sql = 'SELECT $1::integer'
            _, slots, origins = backend.batch_text(
                'SELECT $number::integer',
                None,
                Query,
                Identifier,
                LiteralAtom,
                None,
                False,
                False,
            )
            description = await backend.prepare(sql, False, None, origins)

            class Scope:
                def command(self, tag: str) -> str:
                    with pytest.raises(errors.InterfaceError, match='closed'):
                        statement._check_open()
                    return tag

            class Bindings(UserDict[str, int]):
                def __getitem__(self, key: str) -> int:
                    statement._close()
                    gc.collect()
                    return super().__getitem__(key)

            projection = Projection(description, None, False, None, str, False)
            statement = prepared_statement(
                backend, description, slots, projection, Scope(), PgValue
            )
            assert (
                await statement._exchange(backend, 'execute', Bindings(number=42))
                == 'SELECT 1'
            )

    asyncio.run(run())


@pytest.mark.skipif(
    sys.version_info < (3, 15), reason='requires CPython 3.15 interpreter API'
)
@pytest.mark.parametrize('config', ['isolated', 'legacy'])
def test_subinterpreter_cannot_claim_main_interpreter_state(config: str) -> None:
    # Import in a subinterpreter first, so an incorrectly accepted import cannot
    # initialize Gres's Python caches and then poison the main import.
    run = subprocess.run(
        [
            sys.executable,
            '-c',
            dedent("""
                import _interpreters
                import sys

                sub = _interpreters.create(sys.argv[1])
                try:
                    error = _interpreters.exec(sub, 'import gres')
                    assert error is not None, 'subinterpreter import succeeded'
                    assert error.type.__name__ == 'ImportError', error.formatted
                    assert 'subinterpreter' in error.msg, error.formatted
                finally:
                    _interpreters.destroy(sub)

                import gres
                assert gres.PgDate(2026, 12, 1).year == 2026
                """),
            config,
        ],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert run.returncode == 0, run.stderr


def test_pool_permit_return_allows_portable_wake_reentry() -> None:
    # Selector-free loops wake through Python. Bound the subprocess because a
    # regression blocks inside a native mutex, not at an asyncio suspension.
    run = subprocess.run(
        [
            sys.executable,
            '-c',
            dedent("""
                import asyncio
                from gres._lib import PoolGate

                class PortableLoop(asyncio.SelectorEventLoop):
                    release_once = None

                    def add_reader(self, fd, callback, *args):
                        raise NotImplementedError

                    def call_soon_threadsafe(self, callback, *args, context=None):
                        release = self.release_once
                        if release is not None:
                            self.release_once = None
                            release()
                        return super().call_soon_threadsafe(callback, *args, context=context)

                async def exchange(loop):
                    gate = PoolGate(1, 1)
                    slot = gate.try_acquire()
                    assert slot is not None
                    waiter = asyncio.ensure_future(gate.acquire())
                    await asyncio.sleep(0)
                    assert gate.waiters == 1
                    loop.release_once = slot.release
                    slot.release()
                    assert loop.release_once is None
                    successor = await asyncio.wait_for(waiter, 1)
                    assert gate.waiters == 0 and gate.try_acquire() is None
                    successor.release()
                    assert gate.try_acquire() is not None

                with asyncio.Runner(loop_factory=PortableLoop) as runner:
                    runner.run(exchange(runner.get_loop()))
                """),
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert run.returncode == 0, run.stderr


def test_array_axis_resize_in_converter_is_not_sent(postgres: Postgres) -> None:
    values: list[datetime] = []

    class Resize(datetime):
        def utcoffset(self) -> timedelta | None:
            if len(values) > 1:
                values.pop()
            return super().utcoffset()

    async def run() -> None:
        timestamp = datetime(2026, 12, 1, tzinfo=UTC)
        values.extend((Resize(2026, 12, 1, tzinfo=UTC), timestamp))
        async with postgres.connect() as db:
            sql = 'SELECT $1::timestamptz[]'
            with pytest.raises(
                errors.EncodingError, match='array length changed'
            ) as rejected:
                await db.fetch_one(sql, (values,), row=tuple)
            assert rejected.value.dispatch_state == 'not_sent'
            assert await db.fetch_one(sql, ([timestamp],), row=tuple) == ([timestamp],)

    asyncio.run(run())


def test_shared_constructor_views() -> None:
    view = memoryview(pack('=fff', 1.5, 2.5, 3.5)).cast('f')[::-1]
    expected = Vector([3.5, 2.5, 1.5])
    vector_exporter = array('f', [3.5, 2.5, 1.5])
    point = pack('<BIdd', 1, 1, 1.5, 2.5)
    geometry = memoryview(point[::-1])[::-1]
    geometry_exporter = array('B', point)
    json = memoryview(b'}{')[::-1]
    workers = 4 if get_config_var('Py_GIL_DISABLED') else 1
    iterations = 5_000 if workers > 1 else 1
    start = Barrier(workers, timeout=10)

    def convert() -> None:
        start.wait()
        for _ in range(iterations):
            assert Vector(view) == expected
            assert Vector(vector_exporter) == expected
            assert EwkbGeometry(geometry).ewkb == point
            assert EwkbGeometry(geometry_exporter).ewkb == point
            assert JsonDocument(json).text == '{}'

    with ThreadPoolExecutor(max_workers=workers) as pool:
        tasks = [pool.submit(convert) for _ in range(workers)]
        for task in tasks:
            task.result(timeout=15)
    if sys.version_info >= (3, 13) and workers > 1:
        assert not sys._is_gil_enabled()

    view.release()
    with pytest.raises(ValueError, match='released memoryview'):
        Vector(view)
    with pytest.raises(ValueError, match='expected a one-byte buffer'):
        JsonDocument(memoryview(b'{}').cast('H'))
    assert JsonDocument(json).text == '{}'


def test_vector_buffer_format_and_negative_stride() -> None:
    np = pytest.importorskip('numpy')
    for dtype in ('<f2', '>f2', '<f4', '>f4', '<f8', '>f8'):
        source = np.array([1.5, 2.5, 3.5], dtype=dtype)
        assert list(Vector(source[::-1])) == [3.5, 2.5, 1.5]
        assert list(HalfVector(source[::-1])) == [3.5, 2.5, 1.5]
        assert list(Vector(memoryview(source)[::-1])) == [3.5, 2.5, 1.5]


def test_exact_nested_collection_preserves_snapshot_and_reports_late_failure() -> None:
    point = pack('<BIdd', 1, 1, 1.5, 2.5)
    prefix = pack('>BIII', 0, 0x20000007, 4326, 1)
    members = pack('>BII', 0, 4, 8192) + point * 8191
    payload = prefix + members + point
    assert EwkbGeometry(payload).ewkb is payload
    mutable = bytearray(payload)
    value = EwkbGeometry(mutable)
    mutable[-1] ^= 1
    assert value.srid == 4326 and value.ewkb == payload
    with pytest.raises(ValueError, match='invalid member type for WKB collection'):
        EwkbGeometry(prefix + members + pack('<BII', 1, 2, 0))


def test_exact_nested_polygon_preserves_ring_framing() -> None:
    ring = pack('<I10d', 5, 0, 0, 1, 0, 1, 1, 0, 1, 0, 0)
    polygon = pack('<BII', 1, 3, 4096) + ring * 4096
    payload = pack('>BII', 0, 6, 1) + polygon
    assert EwkbGeometry(payload).ewkb is payload
    with pytest.raises(ValueError, match='truncated WKB coordinates'):
        EwkbGeometry(payload[:-1])


def test_independent_loops_share_immutable_values(postgres: Postgres) -> None:
    # Each worker holds a view whose owner is no longer named by the caller.
    vector_bytes = memoryview(Vector([1.5, 2.5, 3.5])).cast('B')[::-1]
    copy_chunk = memoryview(b'7\n').cast('H')
    barrier = Barrier(2, timeout=10)

    def run(worker: int) -> None:
        barrier.wait()

        async def queries() -> None:
            async with postgres.connect() as db:
                source = bytearray(b'hello')
                assert await db.fetch_one(
                    'SELECT $1::bytea', (array('b', [0, -1]),), row=tuple
                ) == (b'\x00\xff',)
                for i in range(12):
                    source[0] = 65 + worker + i
                    amount = Decimal(f'{i}.2500')
                    ip = IPv4Interface(f'127.0.0.{worker + 1}/32')
                    assert await db.fetch_one(
                        'SELECT $1::bytea, $2::bytea, $3::numeric, $4::inet',
                        (source, vector_bytes, amount, ip),
                        row=tuple,
                    ) == (bytes(source), vector_bytes.tobytes(), amount, ip)
                await db.execute('CREATE TEMP TABLE runtime_copy(i integer)')
                copied = await db.copy_in('COPY runtime_copy FROM STDIN', [copy_chunk])
                assert copied.row_count == 1
                assert await db.fetch_one('SELECT i FROM runtime_copy', row=tuple) == (
                    7,
                )

        asyncio.run(queries())

    with ThreadPoolExecutor(max_workers=2) as workers:
        tasks = [workers.submit(run, i) for i in range(2)]
        for task in tasks:
            task.result(timeout=15)

    async def released() -> None:
        vector_bytes.release()
        async with postgres.connect() as db:
            with pytest.raises(ValueError, match='released memoryview'):
                await db.fetch_one('SELECT $1::bytea', (vector_bytes,), row=tuple)

    asyncio.run(released())

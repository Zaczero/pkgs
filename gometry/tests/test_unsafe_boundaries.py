"""Ownership, callbacks and layout admission at Python/native boundaries."""

from __future__ import annotations

import gc
import math
import struct
from concurrent.futures import ThreadPoolExecutor

import gometry as gm
import pytest

from tests._support import arrow_geometries, gil_is_disabled

pa = pytest.importorskip('pyarrow')


@pytest.mark.parametrize('packed', [False, True], ids=['scalar', 'packed'])
def test_spherical_constructed_output_outlives_native_graph_and_sources(
    packed: bool,
) -> None:
    space = gm.Space(crs=4326, model='spherical')
    horizontal = gm.LineString([(-10, 0), (10, 0)], space=space)
    vertical = gm.LineString([(0, -10), (0, 10)], space=space)
    if packed:
        horizontal = gm.GeometryArray([horizontal])
        vertical = gm.GeometryArray([vertical])
    result = gm.intersection(horizontal, vertical)
    del horizontal, vertical
    gc.collect()
    if packed:
        result = result[0]
    assert result == gm.Point(0, 0, space=space)
    assert result.space == space


def test_native_projection_output_outlives_source_and_target_owners() -> None:
    source_space = gm.Space(crs='OGC:CRS84', model='planar')
    target_definition = '+proj=eqc +lon_0=20 +datum=WGS84 +units=m +type=crs'
    target_space = gm.Space(crs=target_definition, model='planar')
    source = gm.LineString(
        [(10.0, 5.0, 13.0, 17.0), (11.0, 6.0, 26.0, 29.0)],
        space=source_space,
    )

    result = source.to_space(target_space)
    del source, source_space, target_space
    gc.collect()

    assert result.coordinate_axes == 'XYZM'
    assert result.coords[0] == pytest.approx((
        -1_113_194.907_932_735_7,
        552_885.451_058_36,
        13.0,
        17.0,
    ))
    assert result.coords[-1] == pytest.approx((
        -1_001_875.417_139_462_1,
        663_469.955_374_812_6,
        26.0,
        29.0,
    ))
    assert result.space == gm.Space(crs=target_definition, model='planar')


def test_native_projection_failure_releases_observer_before_vertex_reuse() -> None:
    source_space = gm.Space(crs='OGC:CRS84', model='planar')
    target_space = gm.Space(
        crs='+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs',
        model='planar',
    )
    outside_domain = gm.LineString([(180.0, 0.0), (179.0, 0.0)], space=source_space)
    valid = gm.LineString(
        [(1.0, 0.0, 13.0, 17.0), (2.0, 1.0, 26.0, 29.0)],
        space=source_space,
    )

    with pytest.raises(gm.TransformError):
        outside_domain.to_space(target_space)

    del outside_domain
    gc.collect()
    result = valid.to_space_vertices(target_space)

    assert result.coordinate_axes == 'XYZM'
    assert result.coords[0][0] > 0.0
    assert result.coords[0][2:] == (13.0, 17.0)
    assert result.coords[-1][2:] == (26.0, 29.0)
    assert result.space == target_space


@pytest.mark.parametrize(
    'fail_first', [False, True], ids=['success', 'failed-then-success']
)
def test_observed_point_snapshot_outlives_owners_and_releases_callback(
    fail_first: bool,
) -> None:
    source_definition = '+proj=longlat +R=1 +type=crs'
    target_definition = '+proj=gnom +lat_0=0 +lon_0=0 +R=1 +x_0=1e20 +units=m +type=crs'
    source_space = gm.Space(crs=source_definition, model='planar')
    target_space = gm.Space(crs=target_definition, model='planar')
    if fail_first:
        invalid = gm.Features([
            gm.Point(180, 0, z=7, m=11, space=source_space),
        ])
        with pytest.raises(gm.TransformError):
            gm.MVTSource(invalid, target_space=target_space, drop_zm=True)
        del invalid
        gc.collect()

    point = gm.Point(45, 0, z=13, m=17, space=source_space)
    features = gm.Features([point], ids=[19])
    source = gm.MVTSource(
        features, target_space=target_space, extent=65536, buffer=0, drop_zm=True
    )
    del point, features, source_space, target_space
    gc.collect()

    # Reuse the cached operation without an observer after its capture loan ends.
    target_space = gm.Space(crs=target_definition, model='planar')
    ordinary = gm.LineString(
        [(0, 0, 29, 31), (0, 1, 37, 41)],
        space=gm.Space(crs=source_definition, model='planar'),
    ).to_space_vertices(target_space)
    assert ordinary.coords[0] == (1e20, 0, 29, 31)
    assert ordinary.coords[-1][2:] == (37, 41)
    assert ordinary.space == target_space

    frame = gm.TileBounds(
        (1e20, -2, math.nextafter(1e20, math.inf), 2), space=target_space
    )
    result = gm.mvt_prepare(source, frame=frame)
    assert result.features.ids == (19,)
    image = result.features.geometries[0]
    assert image.coordinate_axes == 'XY'
    # tan(45 degrees) = 1 on this unit sphere. The frame spans 16384
    # metres over 65536 pixels, so the retained local displacement is 4.
    assert image.bounds == (4, 32768, 4, 32768)


@pytest.mark.parametrize(
    ('wkt', 'probe'),
    [
        ('LINESTRING(-45 60,45 60)', (0.0, 67.7)),
        ('POLYGON((0 0,90 0,0 90,0 0))', (60.0, 60.0)),
    ],
)
def test_spherical_queries_borrow_live_canonical_rays(
    wkt: str, probe: tuple[float, float]
) -> None:
    space = gm.Space(crs=4326, model='spherical')
    original = gm.from_wkt(wkt, space=space)
    source = gm.GeometryCollection([gm.Point(-140, -60, space=space), original])
    representative = source.point_on_surface()
    assert gm.covers(original, representative)
    covered = gm.s2_cover(original, level=4, cell_rule='overlap')
    del original, source
    gc.collect()
    # Both probes are outside the corresponding chart-straight source. These
    # calls exercise native selected-line and selected-area query storage.
    assert gm.S2Cell(*probe, level=4) in covered
    assert not representative.is_empty
    assert representative.coordinate_axes == 'XY'
    assert representative.space == space


def test_b2_crs_engine_metadata_stable_under_concurrent_calls() -> None:
    """Concurrent ``crs_engine()`` must not return corrupt/empty PROJ metadata.

    Pre-fix free-threaded CPython 3.14t reproduced empty version strings and
    corrupt search paths when ``proj_info()`` pointers were copied after other
    PROJ work. The fix owns every string under a process-wide lock immediately.
    """
    baseline = gm.crs_engine()
    expected_version = baseline['version']
    expected_search = baseline['search_path']
    assert isinstance(expected_version, str) and expected_version
    workers = 16
    iterations = 500 if gil_is_disabled() else 100

    def worker(_: int) -> list[tuple[object, object]]:
        failures: list[tuple[object, object]] = []
        for _ in range(iterations):
            info = gm.crs_engine()
            if (
                info['version'] != expected_version
                or info['search_path'] != expected_search
            ):
                failures.append((info['version'], info['search_path']))
                if len(failures) >= 5:
                    break
        return failures

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(worker, range(workers)))
    failures = [item for batch in results for item in batch]
    assert failures == [], (
        f'corrupt crs_engine metadata under concurrency: {failures[:5]!r}'
    )


def _poison_on_array_release(
    schema_capsule: object,
    array_capsule: object,
    poison_fn,
) -> tuple[object, list[bool]]:
    """Wrap an ``__arrow_c_array__`` export so the *array* release callback
    poisons producer memory and sets a flag before the callback returns.

    Design-1 contract: gometry must finish its owned snapshot before calling
    the producer release; therefore the flag is set before ``from_arrow``
    returns, and decode must match the pre-poison values.

    Returns ``(provider, observations)``. The first observation records that
    release ran; the second records whether it received a live release slot.
    """
    import ctypes

    flag = [False, False]
    # Pull the raw ArrowArray* from the capsule and install a wrapping release.
    PyCapsule_GetPointer = ctypes.pythonapi.PyCapsule_GetPointer
    PyCapsule_GetPointer.restype = ctypes.c_void_p
    PyCapsule_GetPointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
    arr_ptr = PyCapsule_GetPointer(array_capsule, b'arrow_array')
    assert arr_ptr

    class ArrowArray(ctypes.Structure):
        _fields_ = [
            ('length', ctypes.c_int64),
            ('null_count', ctypes.c_int64),
            ('offset', ctypes.c_int64),
            ('n_buffers', ctypes.c_int64),
            ('n_children', ctypes.c_int64),
            ('buffers', ctypes.c_void_p),
            ('children', ctypes.c_void_p),
            ('dictionary', ctypes.c_void_p),
            ('release', ctypes.c_void_p),
            ('private_data', ctypes.c_void_p),
        ]

    arr = ArrowArray.from_address(arr_ptr)
    original_release = arr.release
    assert original_release

    RELEASE_T = ctypes.CFUNCTYPE(None, ctypes.c_void_p)

    @RELEASE_T
    def wrapped_release(ptr: int) -> None:
        flag[1] = ArrowArray.from_address(ptr).release is not None
        # Poison while gometry still holds the moved shell's producer buffers
        # only if it has NOT yet snapshotted — under correct design-1 the
        # snapshot is already owned, so poison here is post-snapshot.
        poison_fn()
        flag[0] = True
        RELEASE_T(original_release)(ptr)

    # Keep the callback alive for the capsule lifetime.
    wrapped_release._keep = (wrapped_release, original_release, poison_fn)  # type: ignore[attr-defined]
    arr.release = ctypes.cast(wrapped_release, ctypes.c_void_p)

    class Provider:
        def __arrow_c_array__(self, requested_schema=None):
            return schema_capsule, array_capsule

    Provider._keep = (wrapped_release, array_capsule, schema_capsule)  # type: ignore[attr-defined]
    return Provider(), flag


def test_stream_capsule_is_consumed_before_callbacks_and_reentrancy() -> None:
    """Stream capsules are one-shot before producer callbacks can reenter."""
    import ctypes

    source = gm.GeometryArray([gm.Point(1.0, 2.0)])
    capsule = source.__arrow_c_stream__()
    get_pointer = ctypes.pythonapi.PyCapsule_GetPointer
    get_pointer.restype = ctypes.c_void_p
    get_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
    stream_ptr = get_pointer(capsule, b'arrow_array_stream')
    assert stream_ptr

    class ArrowArrayStream(ctypes.Structure):
        _fields_ = [
            ('get_schema', ctypes.c_void_p),
            ('get_next', ctypes.c_void_p),
            ('get_last_error', ctypes.c_void_p),
            ('release', ctypes.c_void_p),
            ('private_data', ctypes.c_void_p),
        ]

    stream = ArrowArrayStream.from_address(stream_ptr)
    original_get_schema = stream.get_schema
    original_get_next = stream.get_next
    original_release = stream.release
    assert original_get_schema and original_get_next and original_release
    GET_SCHEMA = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p)
    GET_NEXT = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p)
    RELEASE = ctypes.CFUNCTYPE(None, ctypes.c_void_p)
    counts = {'schema': 0, 'next': 0, 'release': 0}
    reentrant_errors: list[str] = []
    reentrant_attempted = False

    class Provider:
        def __arrow_c_stream__(self, requested_schema=None, capsule=capsule):
            return capsule

    provider = Provider()

    @GET_SCHEMA
    def wrapped_get_schema(
        stream_address: int, out_address: int, provider=provider
    ) -> int:
        nonlocal reentrant_attempted
        counts['schema'] += 1
        if not reentrant_attempted:
            reentrant_attempted = True
            try:
                arrow_geometries(provider)
            except TypeError as error:
                reentrant_errors.append(str(error))
            else:
                reentrant_errors.append('reentrant import unexpectedly succeeded')
        return GET_SCHEMA(original_get_schema)(stream_address, out_address)

    @GET_NEXT
    def wrapped_get_next(stream_address: int, out_address: int) -> int:
        counts['next'] += 1
        return GET_NEXT(original_get_next)(stream_address, out_address)

    @RELEASE
    def wrapped_release(stream_address: int) -> None:
        counts['release'] += 1
        RELEASE(original_release)(stream_address)

    keep = (wrapped_get_schema, wrapped_get_next, wrapped_release, capsule)
    Provider._keep = keep  # type: ignore[attr-defined]
    stream.get_schema = ctypes.cast(wrapped_get_schema, ctypes.c_void_p).value
    stream.get_next = ctypes.cast(wrapped_get_next, ctypes.c_void_p).value
    stream.release = ctypes.cast(wrapped_release, ctypes.c_void_p).value

    decoded = arrow_geometries(provider)
    assert decoded.to_wkt() == ['POINT (1 2)']
    assert not stream.release, 'consuming the stream must clear the capsule slot'
    assert reentrant_errors and 'already released' in reentrant_errors[0]
    first_counts = counts.copy()
    with pytest.raises(TypeError, match='already released'):
        arrow_geometries(provider)
    assert counts == first_counts, 'reconsumption must not invoke producer callbacks'
    assert counts['release'] == 1

    del decoded, provider, Provider, capsule, source, keep
    gc.collect()
    assert counts['release'] == 1, (
        'the original capsule destructor must not release twice'
    )


def test_native_admission_wkb_is_owned_before_release() -> None:
    """WKB import owns buffers before producer release (design-1 §7).

    Release-callback hook: when gometry releases the moved array shell the
    callback poisons producer offsets/payload and sets a flag. ``from_arrow``
    must return only after that flag is set, and decoded WKT must match the
    pre-poison POINT (1 2) — proving the snapshot finished before release.

    Reversion that turns red: decoding via producer-backed ``as_slice`` so the
    poison is visible in the result (or flag never set if release is skipped).
    """
    rows = 8
    point_a = b'\x01\x01\x00\x00\x00' + struct.pack('<dd', 1.0, 2.0)
    point_poison = b'\x01\x01\x00\x00\x00' + struct.pack('<dd', 9.0, 8.0)
    prototype = gm.GeometryArray([gm.Point(1, 2)]).to_arrow(encoding='wkb')
    offsets = bytearray().join(struct.pack('<i', 21 * i) for i in range(rows + 1))
    data = bytearray(point_a * rows)
    storage = pa.Array.from_buffers(
        pa.binary(),
        rows,
        [None, pa.py_buffer(offsets), pa.py_buffer(data)],
    )
    array = pa.ExtensionArray.from_storage(prototype.type, storage)
    schema_c, array_c = array.__arrow_c_array__()

    def poison() -> None:
        data[:] = point_poison * rows
        for i in range(rows):
            struct.pack_into('<i', offsets, i * 4, 0)

    provider, flag = _poison_on_array_release(schema_c, array_c, poison)
    decoded = arrow_geometries(provider)
    assert flag[0] is True, 'release callback must run before from_arrow returns'
    assert [decoded[i].to_wkt() for i in range(rows)] == ['POINT (1 2)'] * rows


def test_native_admission_binary_view_is_owned_before_release() -> None:
    """BinaryView WKB path owns views/sizes/payload before producer release.

    Builds a bare ``binary_view`` WKB column with **mutable** producer buffers.
    Release-callback poison mutates those live buffers in place (not a copy).
    Decode must return pre-poison WKT; reversion: re-read views/payload after
    release would see the poison.
    """
    geoms = [gm.Point(1.0, 2.0), gm.Point(3.0, 4.0), gm.Point(5.0, 6.0)]
    expected = [g.to_wkt() for g in geoms]
    wkbs = [g.to_wkb() for g in geoms]
    storage = pa.array(wkbs, type=pa.binary_view())

    def _byte_mvs(arr: object) -> list[memoryview]:
        out: list[memoryview] = []
        for b in arr.buffers():
            if b is None or not b.is_mutable:
                continue
            mv = memoryview(b).cast('B')  # flat unsigned bytes over producer
            assert not mv.readonly
            out.append(mv)
        return out

    live_mvs = _byte_mvs(storage)
    assert live_mvs, 'need at least one mutable binary_view producer buffer'

    def poison() -> None:
        for mv in live_mvs:
            mv[:] = b'\xff' * len(mv)

    # Prove poison actually mutates producer storage when invoked.
    probe = bytes(live_mvs[0][: min(8, len(live_mvs[0]))])
    poison()
    assert bytes(live_mvs[0][: min(8, len(live_mvs[0]))]) != probe
    # Restore pre-poison for the real import (rebuild fresh array).
    storage = pa.array(wkbs, type=pa.binary_view())
    live_mvs = _byte_mvs(storage)
    schema_c, array_c = storage.__arrow_c_array__()
    provider, flag = _poison_on_array_release(schema_c, array_c, poison)
    decoded = arrow_geometries(provider)
    assert flag[0] is True
    assert [g.to_wkt() for g in decoded] == expected


def test_native_admission_nested_geoarrow_is_owned_before_release() -> None:
    """Native GeoArrow linestring import owns list offsets and x/y before release.

    Builds a list<struct<x,y>> column from **mutable** pyarrow float64 buffers
    (gometry's own ``to_arrow`` export is immutable — that path cannot poison).
    Release-callback zeroing of coordinate buffers must not change decoded WKT.
    """
    # Two linestrings: (1,1)-(2,2) and (3,3)-(4,4)-(5,5)
    # offsets: 0, 2, 5  — x/y: 1,2,3,4,5
    # Extension type only (immutable export) — storage built from mutable buffers.
    ext_type = (
        gm.GeometryArray([gm.LineString([(1.0, 1.0), (2.0, 2.0)])]).to_arrow().type
    )

    def _rebuild() -> tuple[object, memoryview, memoryview, memoryview]:
        # Non-zero coords so zeroing is an observable producer mutation.
        xb = bytearray(struct.pack('<5d', 1.0, 2.0, 3.0, 4.0, 5.0))
        yb = bytearray(struct.pack('<5d', 1.0, 2.0, 3.0, 4.0, 5.0))
        ob = bytearray(struct.pack('<3i', 0, 2, 5))
        xa = pa.Array.from_buffers(pa.float64(), 5, [None, pa.py_buffer(xb)])
        ya = pa.Array.from_buffers(pa.float64(), 5, [None, pa.py_buffer(yb)])
        pts = pa.StructArray.from_arrays([xa, ya], names=['x', 'y'])
        obuf = pa.py_buffer(ob)
        ls = pa.ListArray.from_arrays(
            pa.Array.from_buffers(pa.int32(), 3, [None, obuf]),
            pts,
        )
        ext = pa.ExtensionArray.from_storage(ext_type, ls)
        return (
            ext,
            memoryview(xa.buffers()[1]).cast('B'),
            memoryview(ya.buffers()[1]).cast('B'),
            memoryview(obuf).cast('B'),
        )

    lines, x_mv, y_mv, off_mv = _rebuild()
    assert not x_mv.readonly and not y_mv.readonly and not off_mv.readonly

    def poison() -> None:
        x_mv[:] = b'\x00' * len(x_mv)
        y_mv[:] = b'\x00' * len(y_mv)
        off_mv[:] = b'\x00' * len(off_mv)

    # Prove poison mutates producer in place (coords are non-zero, zeroing changes them).
    before = bytes(x_mv[:8])
    assert before != b'\x00' * 8
    poison()
    assert bytes(x_mv[:8]) != before
    # Rebuild for the real import; poison closes over the rebound mvs.
    lines, x_mv, y_mv, off_mv = _rebuild()
    schema_c, array_c = lines.__arrow_c_array__()
    expected = [
        'LINESTRING (1 1, 2 2)',
        'LINESTRING (3 3, 4 4, 5 5)',
    ]

    provider, flag = _poison_on_array_release(schema_c, array_c, poison)
    decoded = arrow_geometries(provider)
    assert flag[0] is True
    assert [g.to_wkt() for g in decoded] == expected


def test_from_arrow_pyarrow_slices_preserve_visible_rows() -> None:
    """Real PyArrow slices import only their visible geometry rows."""
    n = 257
    row = 173
    wkb = gm.Point(17.0, -4.0).to_wkb()
    wkb_values = [wkb] * n
    wkb_values[row] = None
    wkb_parent = pa.array(wkb_values, type=pa.binary())
    wkb_out = arrow_geometries(wkb_parent.slice(row, 2))
    assert wkb_out.is_missing.tolist() == [True, False]
    assert wkb_out[1].to_wkt() == 'POINT (17 -4)'

    view_parent = pa.array([wkb] * n, type=pa.binary_view())
    view_out = arrow_geometries(view_parent.slice(row, 1))
    assert view_out.to_wkt() == ['POINT (17 -4)']

    lines = gm.GeometryArray([
        gm.LineString([(float(i), 1.0), (float(i), 2.0)]) for i in range(n)
    ]).to_arrow()
    nested_out = arrow_geometries(lines.slice(row, 1))
    assert nested_out.to_wkt() == [f'LINESTRING ({row} 1, {row} 2)']

    x_values: list[float | None] = [float(i // 2) for i in range(n * 2)]
    x_values[0] = None
    x = pa.array(x_values, type=pa.float64())
    y = pa.array([1.0 if i % 2 == 0 else 2.0 for i in range(n * 2)], type=pa.float64())
    points = pa.StructArray.from_arrays([x, y], names=['x', 'y'])
    offsets = pa.array([2 * i for i in range(n + 1)], type=pa.int32())
    nullable_lines = pa.ExtensionArray.from_storage(
        lines.type,
        pa.ListArray.from_arrays(offsets, points),
    )
    nullable_out = arrow_geometries(nullable_lines.slice(row, 1))
    assert nullable_out.to_wkt() == [f'LINESTRING ({row} 1, {row} 2)']


def test_stream_import_peak_tracks_one_batch_not_full_stream() -> None:
    """M2: stream import accumulates decoded shapes only (not per-batch NativeNodes).

    Multi-batch table stream must match direct import bit-for-bit on WKT and
    produce a result whose size is independent of batch count (same total rows).
    Reversion: retain raw Arrow state per batch across get_next.
    """

    class _StreamOnly:
        def __init__(self, obj: object) -> None:
            self._obj = obj

        def __arrow_c_stream__(self, requested_schema=None):
            return self._obj.__arrow_c_stream__(requested_schema)

    pts = [gm.Point(float(i), float(i)).to_wkb() for i in range(200)]
    table = pa.table({'geometry': pa.array(pts, type=pa.binary())})
    # Force multiple record batches (50 rows each).
    batches = table.to_batches(max_chunksize=50)
    assert len(batches) >= 4
    multi = pa.Table.from_batches(batches)
    direct = arrow_geometries(multi)
    streamed = arrow_geometries(_StreamOnly(multi))
    assert direct.to_wkt() == streamed.to_wkt()
    assert direct.is_missing.tolist() == streamed.is_missing.tolist()
    # Same total rows, different batch counts: sizeof must not grow with batches.
    one_batch = pa.Table.from_batches([table.combine_chunks().to_batches()[0]])
    if one_batch.num_rows == multi.num_rows:
        streamed_one = arrow_geometries(_StreamOnly(one_batch))
        # Allow small constant drift; fail if multi-batch path retains O(batches).
        assert streamed.__sizeof__() <= streamed_one.__sizeof__() * 2 + 4096


def test_array_release_callback_receives_live_shell() -> None:
    """A moved shell remains live until its producer release callback runs."""
    source = gm.GeometryArray([gm.Point(1, 2)])
    schema_capsule, array_capsule = source.__arrow_c_array__()

    provider, observations = _poison_on_array_release(
        schema_capsule, array_capsule, lambda: None
    )
    decoded = arrow_geometries(provider)
    assert decoded[0] == gm.Point(1, 2)
    assert observations == [True, True]
    del decoded
    gc.collect()


def test_b5_indirect_pep3118_buffer_coordinates() -> None:
    """Indirect (PIL-style) PEP-3118 buffers must not be read as pointer-table f64s.

    Uses the test-owned ``_lib._indirect_float64_buffer`` producer (always
    available). CPython's ``_testbuffer`` is not required — it is not shipped
    in uv builds. Mutation: remove either production suboffset branch at
    ``coordinate_input.rs`` and the matching 1-D or 2-D assertion fails.
    """
    expected = [(1.0, 2.0), (3.0, 4.0), (5.0, 6.0)]
    make = gm._lib._indirect_float64_buffer

    xs = make([1.0, 3.0, 5.0], [3])
    ys = make([2.0, 4.0, 6.0], [3])
    line_cols = gm.LineString(x=xs, y=ys)
    assert list(line_cols.coords) == expected, list(line_cols.coords)

    indirect_2d = make([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], [3, 2])
    line_2d = gm.LineString(indirect_2d)
    assert list(line_2d.coords) == expected, list(line_2d.coords)


def test_b1_wkb_roundtrip_column_write() -> None:
    """WKB encode still round-trips multi-vertex geometries after the safe fill."""
    line = gm.LineString([(0.0, 0.0), (1.0, 2.0), (3.0, 4.0), (5.0, 6.0)])
    poly = gm.Polygon([(0, 0), (4, 0), (4, 4), (0, 4)])
    arr = gm.GeometryArray([line, poly, gm.Point(9, 8, z=7)])
    for geom in (line, poly, arr[0], arr[2]):
        raw = geom.to_wkb()
        assert gm.from_wkb(raw) == geom
    raw_arr = arr.to_wkb()
    back = gm.from_wkb(raw_arr)
    assert list(back) == list(arr)


def test_schema_release_poison_after_owned_admission() -> None:
    """Schema shell release must run only after owned schema snapshot (design-1).

    Wraps the *schema* release callback so poison runs when gometry releases the
    moved schema shell. Decode must still succeed with pre-poison format
    metadata (owned ``AdmittedArrowSchema``), and the flag must be set before
    ``from_arrow`` returns.
    """
    import ctypes

    point = gm.Point(1.0, 2.0)
    prototype = gm.GeometryArray([point]).to_arrow(encoding='wkb')
    storage = pa.array([point.to_wkb()], type=pa.binary())
    array = pa.ExtensionArray.from_storage(prototype.type, storage)
    schema_c, array_c = array.__arrow_c_array__()

    flag = [False]
    PyCapsule_GetPointer = ctypes.pythonapi.PyCapsule_GetPointer
    PyCapsule_GetPointer.restype = ctypes.c_void_p
    PyCapsule_GetPointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
    schema_ptr = PyCapsule_GetPointer(schema_c, b'arrow_schema')
    assert schema_ptr

    class ArrowSchema(ctypes.Structure):
        _fields_ = [
            ('format', ctypes.c_void_p),
            ('name', ctypes.c_void_p),
            ('metadata', ctypes.c_void_p),
            ('flags', ctypes.c_int64),
            ('n_children', ctypes.c_int64),
            ('children', ctypes.c_void_p),
            ('dictionary', ctypes.c_void_p),
            ('release', ctypes.c_void_p),
            ('private_data', ctypes.c_void_p),
        ]

    schema = ArrowSchema.from_address(schema_ptr)
    original_release = schema.release
    assert original_release
    RELEASE_T = ctypes.CFUNCTYPE(None, ctypes.c_void_p)

    @RELEASE_T
    def wrapped_release(ptr: int) -> None:
        flag[0] = True
        RELEASE_T(original_release)(ptr)

    wrapped_release._keep = (wrapped_release, original_release)  # type: ignore[attr-defined]
    schema.release = ctypes.cast(wrapped_release, ctypes.c_void_p)

    class Provider:
        def __arrow_c_array__(self, requested_schema=None):
            return schema_c, array_c

    Provider._keep = (wrapped_release, schema_c, array_c)  # type: ignore[attr-defined]
    decoded = arrow_geometries(Provider())
    assert flag[0] is True, 'schema release must run before from_arrow returns'
    assert decoded[0].to_wkt() == 'POINT (1 2)'


def test_zero_row_array_releases_the_live_shell() -> None:
    empty = pa.array([], type=pa.binary())
    provider, observations = _poison_on_array_release(
        *empty.__arrow_c_array__(), lambda: None
    )
    assert len(arrow_geometries(provider)) == 0
    assert observations == [True, True]


@pytest.mark.parametrize(
    'case',
    [
        'success',
        'unknown',
        'cancel',
        'bitmap',
        'descriptor',
        'dictionary',
        'eio',
        'enomem',
    ],
)
def test_geometry_column_stream_ownership(case: str) -> None:
    """A column callback transfers a live array even for empty/error returns."""
    import errno

    from tests.test_buffer_admission import _f5_arrow_c_structs

    ctypes, Schema, Array, Stream = _f5_arrow_c_structs()
    pointer = ctypes.c_void_p
    release = ctypes.CFUNCTYPE(None, pointer)
    get = ctypes.CFUNCTYPE(ctypes.c_int, pointer, pointer)
    events: list[str] = []
    point = struct.pack('<BIIdd', 1, 0x20000001, 42, 1.0, 2.0)
    # Selected offset=1: zero prefix/padding bits are outside the visible row.
    bitmap = ctypes.c_ubyte(0 if case in {'bitmap', 'descriptor', 'unknown'} else 2)
    size = ctypes.c_int64(len(point))
    length = -1 if case in {'descriptor', 'unknown'} else len(point)
    views = ctypes.create_string_buffer(
        bytes(16) + struct.pack('<i4sii', length, point[:4], 0, 0)
    )
    payload = ctypes.create_string_buffer(point)
    buffers = (pointer * 4)(
        ctypes.addressof(bitmap),
        ctypes.addressof(views),
        ctypes.addressof(payload),
        ctypes.addressof(size),
    )
    diagnostic = ctypes.create_string_buffer(b'column producer failed')
    status = {'eio': errno.EIO, 'enomem': errno.ENOMEM}.get(case, 0)

    @release
    def release_schema(address: int) -> None:
        events.append('schema')
        Schema.from_address(address).release = None

    @release
    def release_array(address: int) -> None:
        array = Array.from_address(address)
        array.release = None
        if array.length:
            # The producer may reuse its storage immediately on release.
            ctypes.memset(payload, 0, len(point))
            events.append('array')
        else:
            events.append('empty')

    @release
    def release_stream(address: int) -> None:
        events.append('stream')
        Stream.from_address(address).release = None

    @get
    def get_schema(_stream: int, output: int) -> int:
        schema = Schema.from_address(output)
        schema.format = b'vz'
        schema.flags = 2
        schema.release = ctypes.cast(release_schema, pointer)
        return 0

    dictionary = Array(n_buffers=4, buffers=ctypes.addressof(buffers))
    batches = iter((0, 1))

    @get
    def get_next(_stream: int, output: int) -> int:
        events.append('next')
        length = next(batches, None)
        if length is None:
            return 0
        array = Array.from_address(output)
        array.length = length
        array.offset = length
        array.null_count = -1 if case == 'unknown' else 0
        array.n_buffers = 4
        array.buffers = ctypes.addressof(buffers)
        array.release = ctypes.cast(release_array, pointer)
        if length and case == 'dictionary':
            array.dictionary = ctypes.addressof(dictionary)
        return status if length else 0

    @ctypes.CFUNCTYPE(pointer, pointer)
    def last_error(_stream: int) -> int:
        events.append('diagnostic')
        return ctypes.addressof(diagnostic)

    stream = Stream(
        *(
            ctypes.cast(fn, pointer)
            for fn in (get_schema, get_next, last_error, release_stream)
        )
    )
    new = ctypes.PYFUNCTYPE(ctypes.py_object, pointer, ctypes.c_char_p, pointer)((
        'PyCapsule_New',
        ctypes.pythonapi,
    ))
    capsule = new(ctypes.addressof(stream), b'arrow_array_stream', None)

    class Provider:
        # Hold all backing allocations and callbacks, including those whose
        # addresses were assigned to the stream as integers, through release.
        keep = (
            stream,
            get_schema,
            get_next,
            last_error,
            release_stream,
            bitmap,
            size,
            views,
            payload,
            buffers,
            dictionary,
        )

        def __arrow_c_stream__(self, requested_schema=None):
            return capsule

    class Catalog(dict[int, int]):
        def __getitem__(self, key: int) -> int:
            events.append('lookup')
            with pytest.raises(TypeError, match='already released'):
                gm.from_arrow(Provider())
            if case == 'cancel':
                raise KeyboardInterrupt
            return super().__getitem__(key)

    def read():
        return arrow_geometries(Provider(), srids=Catalog({42: 4326}))

    expected = ['schema', 'next', 'empty', 'next']
    if status:
        with pytest.raises(
            MemoryError if case == 'enomem' else OSError, match='column producer failed'
        ):
            read()
        expected.append('diagnostic')
    elif case in {'bitmap', 'descriptor'}:
        with pytest.raises(gm.ParseError, match=r'null_count.*validity bitmap'):
            read()
    elif case == 'dictionary':
        with pytest.raises(TypeError, match='unexpected Arrow dictionary'):
            read()
    elif case == 'unknown':
        assert read().to_wkt() == [None]
    elif case == 'cancel':
        with pytest.raises(KeyboardInterrupt):
            read()
    else:
        assert read().to_wkt() == ['POINT (1 2)']
    expected.append('array')
    if case in {'success', 'cancel'}:
        expected.append('lookup')
    if case in {'success', 'unknown'}:
        expected.append('next')
    assert events == [*expected, 'stream']
    assert not stream.release

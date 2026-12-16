"""EWKT/EWKB SRIDs resolve through EPSG or a supplied source namespace.

SRID 0 is PostGIS unknown/unspecified → CRS-free (never a false EPSG:0).
Nonzero codes resolve at parse time (invalid or unmapped codes fail immediately).
"""

from __future__ import annotations

import struct

import gometry as gm
import pytest


def test_ewkt_srid_zero_is_crs_free() -> None:
    """Exact repro: SRID=0;POINT must not produce EPSG:0."""
    geom = gm.from_wkt('SRID=0;POINT (1 2)')
    assert geom.crs is None
    assert geom.to_wkt() == 'POINT (1 2)'
    # Case-insensitive prefix too.
    assert gm.from_wkt('srid=0;POINT (1 2)').crs is None
    assert gm.require('SRID=0;POINT (1 2)').crs is None


def test_ewkt_invalid_srid_rejected_at_parse() -> None:
    """Exact repro: SRID=999999 must fail at parse, not later."""
    with pytest.raises(gm.CRSError, match=r'999999|EPSG:999999|resolve'):
        gm.from_wkt('SRID=999999;POINT (1 2)')
    with pytest.raises(gm.CRSError):
        gm.require('SRID=999999;POINT (1 2)')


def test_ewkb_srid_zero_is_crs_free() -> None:
    """Exact repro: EWKB packet with SRID 0 → crs is None."""
    # little-endian point, EWKB SRID flag | type 1, srid=0, x=1, y=2
    ewkb = struct.pack('<BII2d', 1, 0x20000001, 0, 1.0, 2.0)
    geom = gm.from_wkb(ewkb)
    assert geom.crs is None
    assert geom.to_wkt() == 'POINT (1 2)'
    arr = gm.GeometryArray([ewkb])
    assert arr.crs is None
    assert arr[0].crs is None


def test_ewkb_invalid_srid_rejected_at_parse() -> None:
    ewkb = struct.pack('<BII2d', 1, 0x20000001, 999_999, 1.0, 2.0)
    with pytest.raises(gm.CRSError, match=r'999999|EPSG:999999|resolve'):
        gm.from_wkb(ewkb)


def test_valid_srid_positives_ewkt_ewkb() -> None:
    """No over-rejection: real SRIDs still attach on every lane."""
    geom = gm.from_wkt('SRID=4326;POINT (1 2)')
    assert geom.crs is not None
    assert geom.crs.to_authority() == ('EPSG', '4326')

    ewkb = struct.pack('<BII2d', 1, 0x20000001, 4326, 1.0, 2.0)
    from_ewkb = gm.from_wkb(ewkb)
    assert from_ewkb.crs is not None
    assert from_ewkb.crs.to_authority() == ('EPSG', '4326')
    assert from_ewkb.to_wkt() == 'POINT (1 2)'

    # Explicit crs= still fills SRID-less plain WKT/WKB.
    assert gm.from_wkt('POINT (0 0)', crs=4326).crs.to_authority() == ('EPSG', '4326')
    plain_wkb = gm.Point(0, 0).to_wkb()
    assert gm.from_wkb(plain_wkb, crs=4326).crs.to_authority() == ('EPSG', '4326')

    # Round-trip with automatic SRID selection keeps a valid EPSG.
    roundtrip = gm.from_wkb(
        gm.Point(1, 2, space=gm.Space(crs=4326)).to_wkb(srid='auto')
    )
    assert roundtrip.crs.to_authority() == ('EPSG', '4326')


def test_source_local_srid_namespace_is_exclusive_and_compares_frames() -> None:
    local = 910_001
    alias = 910_002
    with pytest.raises(gm.CRSError, match='supplied srids namespace'):
        gm.from_wkt(f'SRID={local};POINT (1 2)', srids={alias: 4326})
    with pytest.raises(gm.CRSError):
        gm.from_wkb(_ewkb_point(1.0, 2.0, local), srids={alias: 4326})

    mapped = gm.from_wkt(f'SRID={local};POINT (1 2)', srids={local: 'OGC:CRS84'})
    assert mapped.crs == gm.CRS('OGC:CRS84')
    mapped_wkb = gm.from_wkb(_ewkb_point(1.0, 2.0, local), srids={local: 4326})
    assert mapped_wkb.crs == gm.CRS('EPSG:4326')

    rows = gm.from_wkb(
        [_ewkb_point(1.0, 2.0, local), _ewkb_point(3.0, 4.0, alias)],
        srids={local: 4326, alias: 4326},
    )
    assert rows.crs == gm.CRS('EPSG:4326')
    assert rows.geometry_type == ['Point', 'Point']

    with pytest.raises(
        gm.CRSMismatchError, match='conflicts with the embedded EWKT SRID'
    ):
        gm.from_wkt(
            f'SRID={local};POINT (1 2)',
            crs=3857,
            srids={local: 4326},
        )
    assert gm.from_wkt('SRID=0;POINT (1 2)', srids={alias: 4326}).crs is None

    with pytest.raises(TypeError, match='srids must be a mapping'):
        gm.from_wkt('POINT (1 2)', srids=())
    # No wire ID was selected, so no namespace entry is inspected.
    assert gm.from_wkt('POINT (1 2)', srids={0: 4326}).crs is None


def test_geography_looks_up_only_selected_catalog_entries() -> None:
    local = 930_007
    seen: list[int] = []

    class Catalog(dict[int, int]):
        def keys(self):
            raise AssertionError('the operation must not scan the catalog')

        def __getitem__(self, code: int) -> int:
            seen.append(code)
            if code == 930_008:
                raise RuntimeError('catalog unavailable')
            return super().__getitem__(code)

    catalog = Catalog({local: 4326, 3857: 3857})
    encoded = _ewkb_point(1.0, 2.0, local)
    rows = gm.from_wkb(
        [encoded, None, encoded], srids=catalog, convention='postgis_geography'
    )
    assert rows.space.model == 'spherical'
    assert seen == [local]
    assert rows.to_wkb(srid=local, srids=catalog, convention='postgis_geography') == [
        encoded,
        None,
        encoded,
    ]
    assert seen == [local, local]
    with pytest.raises(RuntimeError, match='catalog unavailable'):
        gm.from_wkb(_ewkb_point(1.0, 2.0, 930_008), srids=catalog)
    with pytest.raises(gm.CRSError):
        gm.from_wkb(
            _ewkb_point(1.0, 2.0, 3857), srids=catalog, convention='postgis_geography'
        )


def test_writer_srid_namespace_checks_destination_without_reprojecting() -> None:
    local = 920_001
    point = gm.Point(1.0, 2.0, space=gm.Space(crs=4326))
    payload = point.to_wkb(srid=local, srids={local: 4326})
    assert gm.from_wkb(payload, srids={local: 4326}).crs == gm.CRS('EPSG:4326')
    text = point.to_wkt(srid=local, srids={local: 4326})
    assert gm.from_wkt(text, srids={local: 4326}).crs == gm.CRS('EPSG:4326')
    array = gm.GeometryArray([point, None, point])
    assert array.to_wkb(srid=local, srids={local: 4326})[1] is None
    assert array.to_wkt(srid=local, srids={local: 4326})[1] is None

    with pytest.raises(gm.CRSError, match='supplied srids namespace'):
        point.to_wkb(srid=local, srids={local + 1: 4326})
    with pytest.raises(gm.CRSMismatchError, match='output SRID'):
        point.to_wkt(srid=local, srids={local: 3857})
    with pytest.raises(gm.CRSError, match='CRS-free geometry'):
        gm.Point(1.0, 2.0).to_wkb(srid=local, srids={local: 4326})
    assert gm.from_wkb(point.to_wkb(srid=0, srids={}), crs=4326).crs == gm.CRS(
        'EPSG:4326'
    )


def test_arrow_wkb_inherits_srid_canonicalization() -> None:
    """Arrow / bulk WKB import uses the same reader (valid SRID + SRID 0)."""
    valid = gm.Point(1, 2, space=gm.Space(crs=4326)).to_wkb(srid='auto')
    zero = struct.pack('<BII2d', 1, 0x20000001, 0, 3.0, 4.0)
    # Homogeneous frames only — GeometryArray requires one shared CRS.
    from_valid = gm.from_wkb([valid, valid])
    assert from_valid.crs.to_authority() == ('EPSG', '4326')
    from_zero = gm.from_wkb([zero, zero])
    assert from_zero.crs is None
    assert from_zero[0].to_wkt() == 'POINT (3 4)'
    # Arrow capsule path: GeometryArray → to_arrow → from_arrow preserves CRS.
    native = gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326))])
    back = gm.from_arrow(native.to_arrow())
    assert back.crs.to_authority() == ('EPSG', '4326')


def _ewkb_point(x: float, y: float, srid: int) -> bytes:
    """Little-endian EWKB Point with embedded SRID."""
    return struct.pack('<BII2d', 1, 0x20000001, srid, x, y)


def test_wire_srid_is_resolved_on_its_own_row() -> None:
    unknown = _ewkb_point(1, 2, 999_999)
    for read, value, bad in (
        (gm.from_wkt, 'SRID=999999;POINT (1 2)', 'bad'),
        (gm.from_wkb, unknown, b'bad'),
    ):
        for namespace in (None, {}):
            data = [None, value, bad]
            stream = iter(data)
            for rows in (data, stream):
                with pytest.raises(gm.CRSError, match='999999') as caught:
                    read(rows, srids=namespace)
                assert caught.value.row == 1
            assert next(stream) == bad


def test_wire_readers_distinguish_omitted_and_unreferenced_space() -> None:
    for read, tagged, plain in (
        (gm.from_wkt, 'SRID=4326;POINT (1 2)', 'POINT (1 2)'),
        (gm.from_wkb, _ewkb_point(1, 2, 4326), _ewkb_point(1, 2, 0)),
    ):
        assert read(tagged).crs == gm.CRS(4326)
        assert read([None, plain], space=gm.Space()).space == gm.Space()
        for value in (tagged, [None, tagged], iter([None, tagged])):
            with pytest.raises(gm.CRSMismatchError) as mismatch:
                read(value, space=gm.Space())
            assert (mismatch.value.left, mismatch.value.right) == (None, 'EPSG:4326')
        for hints in ({'epoch': 2020}, {'model': 'chart'}):
            rows = iter([None, plain, tagged])
            with pytest.raises(gm.CRSError) as caught:
                read(rows, **hints)
            assert caught.value.row == 1
            assert next(rows) == tagged


def test_plain_arrow_wkb_checks_srid_in_logical_order_across_chunks() -> None:
    pa = pytest.importorskip('pyarrow')
    tagged = _ewkb_point(1, 2, 4326)
    data = pa.chunked_array([[None, None], [tagged, b'bad']], type=pa.binary())
    with pytest.raises(gm.CRSMismatchError) as mismatch:
        gm.from_wkb(data.slice(1), space=gm.Space())
    assert mismatch.value.row == 1
    with pytest.raises(gm.CRSError, match='supplied srids namespace') as unknown:
        gm.from_wkb(data, srids={})
    assert unknown.value.row == 2


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_implicit_wkb_admits_directed_sides_in_geographic_space(model) -> None:
    space = gm.Space(crs=4326, model=model)
    probe = gm.Point(179, 15, space=space)
    for ring, contains in (
        ('170 10,-170 10,-170 20,170 20,170 10', True),
        ('170 10,170 20,-170 20,-170 10,170 10', False),
    ):
        raw = gm.from_wkt(f'POLYGON (({ring}))').to_wkb()
        for read in (gm.from_wkb, gm.GeometryArray, gm.SpatialIndex, gm.require):
            polygon = read([None, raw], space=space)[1]
            assert gm.contains(polygon, probe) == contains

    collection = gm.from_wkt(
        'GEOMETRYCOLLECTION (POLYGON ((0 0,4 0,4 4,0 4,0 0), (1 1,1 2,2 2,2 1,1 1)))'
    ).to_wkb()
    expected = gm.from_wkb(collection, space=space)
    assert gm.GeometryArray([collection], space=space)[0] == expected
    assert gm.SpatialIndex([collection], space=space)[0] == expected


def test_planar_only_wire_kind_cannot_be_admitted_in_a_geographic_space() -> None:
    space = gm.Space(crs=4326, model='chart')
    for text in (
        'CIRCULARSTRING (1 0,0 1,-1 0)',
        'GEOMETRYCOLLECTION (CIRCULARSTRING EMPTY)',
    ):
        plain = gm.from_wkt(text)
        payload = plain.to_wkb()
        assert gm.GeometryArray([payload])[0] == plain
        for reader in (gm.GeometryArray, gm.SpatialIndex, gm.require, gm.from_wkb):
            with pytest.raises(gm.InvalidGeometryError, match='planar Space') as caught:
                reader([None, payload], space=space)
            assert caught.value.row == 1
        with pytest.raises(gm.InvalidGeometryError, match='planar Space'):
            gm.require(text, space=space)


def _ewkb_multi_point(parent: int | None, children: tuple[int | None, ...]) -> bytes:
    """EWKB MultiPoint with independently tagged nested members."""
    kind = 4 | (0x20000000 if parent is not None else 0)
    result = bytearray(struct.pack('<BI', 1, kind))
    if parent is not None:
        result.extend(struct.pack('<I', parent))
    result.extend(struct.pack('<I', len(children)))
    for index, srid in enumerate(children):
        result.extend(struct.pack('<BI', 1, 0x20000001 if srid is not None else 1))
        if srid is not None:
            result.extend(struct.pack('<I', srid))
        result.extend(struct.pack('<2d', float(index + 1), float(index + 2)))
    return bytes(result)


def test_scalar_wire_crs_reconciliation_policy() -> None:
    """Scalar WKT/WKB and require share wire CRS reconciliation semantics."""
    wire_cases = (
        (gm.from_wkt, gm.require, 'POINT (1 2)', 'SRID=4326;POINT (1 2)', 'EWKT'),
        (
            gm.from_wkb,
            gm.require,
            gm.Point(1, 2).to_wkb(),
            _ewkb_point(1.0, 2.0, 4326),
            'EWKB',
        ),
    )
    for from_wire, require, plain, embedded, source in wire_cases:
        assert from_wire(plain).crs is None
        assert require(plain).crs is None
        assert from_wire(plain, crs=4326).crs == gm.CRS('EPSG:4326')
        assert require(plain, crs=4326).crs == gm.CRS('EPSG:4326')

        for parse in (from_wire, require):
            assert parse(embedded, crs=4326).crs == gm.CRS('EPSG:4326')
            assert parse(embedded, crs='OGC:CRS84').crs == gm.CRS('OGC:CRS84')
            with pytest.raises(
                gm.CRSMismatchError,
                match=rf'crs argument .* conflicts with the embedded {source} SRID',
            ):
                parse(embedded, crs=3857)

        invalid = (
            'SRID=999999;POINT (1 2)'
            if source == 'EWKT'
            else _ewkb_point(1.0, 2.0, 999_999)
        )
        with pytest.raises(gm.CRSError):
            from_wire(invalid)
        with pytest.raises(gm.CRSError):
            require(invalid)

    alias_h_cases = (
        ('SRID=4979;POINT Z (1 2 3)', gm.from_wkt),
        (
            gm.Point(1, 2, z=3, space=gm.Space(crs=4979)).to_wkb(srid='auto'),
            gm.from_wkb,
        ),
    )
    for payload, from_wire in alias_h_cases:
        assert from_wire(payload, crs='OGC:CRS84h').crs == gm.CRS('OGC:CRS84h')
        assert gm.require(payload, crs='OGC:CRS84h').crs == gm.CRS('OGC:CRS84h')

    for parse, payload in (
        (gm.from_wkt, 'SRID=4326;POINT (1 2)'),
        (gm.from_wkb, _ewkb_point(1.0, 2.0, 4326)),
    ):
        geometry = parse(payload, epoch=2020.0)
        assert geometry.crs == gm.CRS('EPSG:4326')
        assert geometry.epoch == 2020.0


def test_bulk_mixed_distinct_srids_require_shared_crs() -> None:
    """Two distinct embedded SRIDs in one batch → SharedCrs (EWKB and EWKT)."""
    a = _ewkb_point(1.0, 2.0, 32634)
    b = _ewkb_point(3.0, 4.0, 4326)
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkb([a, b])
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkt(['SRID=32634;POINT (1 2)', 'SRID=4326;POINT (3 4)'])


def test_nested_local_srids_resolve_before_container_frame_comparison() -> None:
    first, second = 930_001, 930_002
    namespace = {first: 4326, second: 4326}
    for payload in (
        _ewkb_multi_point(first, (None, second)),
        _ewkb_multi_point(None, (first, second)),
    ):
        with pytest.raises(gm.ParseError, match='nested WKB SRID'):
            gm.from_wkb(payload)
        parsed = gm.from_wkb(payload, srids=namespace)
        assert parsed.crs == gm.CRS('EPSG:4326')
        assert parsed.geometry_type == 'MultiPoint'

    conflict = _ewkb_multi_point(first, (None, second))
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkb(conflict, srids={first: 4326, second: 3857})
    with pytest.raises(gm.CRSError, match='supplied srids namespace'):
        gm.from_wkb(conflict, srids={first: 4326})
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkb(iter([conflict]), srids={first: 4326, second: 3857})


def test_bulk_partial_embedded_srid_requires_shared_crs() -> None:
    """SRID-bearing row mixed with plain/SRID-0 row fails without explicit crs=."""
    tagged = _ewkb_point(1.0, 2.0, 32634)
    plain = gm.Point(3.0, 4.0).to_wkb()
    zero = _ewkb_point(5.0, 6.0, 0)
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkb([tagged, plain])
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkb([tagged, zero])
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkt(['SRID=32634;POINT (1 2)', 'POINT (3 4)'])
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkt(['SRID=32634;POINT (1 2)', 'SRID=0;POINT (3 4)'])


def test_bulk_explicit_crs_agrees_and_conflicts_with_embedded() -> None:
    """Explicit crs= agrees with embedded SRID, conflicts raise CRSMismatchError."""
    a = _ewkb_point(1.0, 2.0, 32634)
    b = _ewkb_point(3.0, 4.0, 32634)
    ok = gm.from_wkb([a, b], crs=32634)
    assert ok.crs.to_authority() == ('EPSG', '32634')
    # Plain rows under agreeing explicit crs= share the frame.
    plain = gm.Point(0.0, 0.0).to_wkb()
    mixed = gm.from_wkb([plain, a], crs=32634)
    assert mixed.crs.to_authority() == ('EPSG', '32634')
    with pytest.raises(
        gm.CRSMismatchError, match='conflicts with the embedded EWKB SRID'
    ):
        gm.from_wkb([a, b], crs=4326)
    with pytest.raises(
        gm.CRSMismatchError, match='conflicts with the embedded EWKT SRID'
    ):
        gm.from_wkt(
            ['SRID=32634;POINT (1 2)', 'SRID=32634;POINT (3 4)'],
            crs=4326,
        )


def test_bulk_srid_plus_epoch() -> None:
    """epoch= attaches to a uniform embedded-SRID batch; epoch without CRS fails."""
    a = _ewkb_point(1.0, 2.0, 4326)
    b = _ewkb_point(3.0, 4.0, 4326)
    arr = gm.from_wkb([a, b], epoch=2020.0)
    assert arr.crs.to_authority() == ('EPSG', '4326')
    assert arr.epoch == 2020.0
    assert [row.epoch for row in arr] == [2020.0, 2020.0]
    ewkt = gm.from_wkt(
        ['SRID=4326;POINT (1 2)', 'SRID=4326;POINT (3 4)'],
        epoch=2015.5,
    )
    assert ewkt.epoch == 2015.5
    # SRID 0 → CRS-free; epoch requires a CRS.
    zero = _ewkb_point(1.0, 2.0, 0)
    with pytest.raises(gm.CRSError, match='coordinate epoch requires a CRS'):
        gm.from_wkb([zero, zero], epoch=2020.0)
    # Scalar path still wires epoch with embedded SRID.
    scalar = gm.from_wkb(a, epoch=2010.0)
    assert scalar.crs.to_authority() == ('EPSG', '4326')
    assert scalar.epoch == 2010.0

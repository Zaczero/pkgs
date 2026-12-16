"""WKT/WKB/GeoJSON IO — roundtrips, feature helpers, parser strictness,
EWKB/SRID handling, and direct WKB helpers.
"""

import json
import math
import struct
from typing import Any, cast

import gometry as gm
import numpy as np
import pytest


def test_recursive_geometry_inputs_fail_at_a_bounded_depth() -> None:
    wkt = 'POINT (0 0)'
    wkb = gm.Point(0, 0).to_wkb()
    for _ in range(130):
        wkt = f'GEOMETRYCOLLECTION ({wkt})'
        wkb = b'\x01' + struct.pack('<II', 7, 1) + wkb

    with pytest.raises(gm.ParseError, match='nesting exceeds'):
        gm.from_wkt(wkt)
    with pytest.raises(gm.ParseError, match='nesting exceeds'):
        gm.from_wkb(wkb)

    coordinates: list[Any] = []
    coordinates.append(coordinates)
    with pytest.raises(gm.GeometryError, match='nesting exceeds'):
        gm.from_geojson({'type': 'Point', 'coordinates': coordinates})


def test_array_serialization_width_errors_keep_logical_rows() -> None:
    shape = gm.Point(0.0, 0.0)
    for _ in range(128):
        shape = gm.GeometryCollection([shape, shape])
    values = gm.GeometryArray([None, shape, None])

    for serialize in (values.to_wkb, values.to_wkt, values.to_geojson):
        with pytest.raises(OverflowError) as error:
            serialize()
        assert error.value.__notes__ == ['while processing array element 1']

    with pytest.raises(OverflowError) as error:
        gm.Features(values).to_geojson()
    assert error.value.__notes__ == ['while processing array element 1']

    with pytest.raises(OverflowError) as error:
        gm.Features([None, shape, None]).to_geojson()
    assert error.value.__notes__ == ['while processing array element 1']


def test_ingress_epoch_from_wkt_wkb_and_geojson() -> None:
    point = gm.Point(1, 2, space=gm.Space(crs=4326))
    wkt = gm.from_wkt('POINT (1 2)', crs=4326, epoch=2020.0)
    wkb = gm.from_wkb(point.to_wkb(), crs=4326, epoch=2020.0)
    geojson = gm.from_geojson(
        {'type': 'Point', 'coordinates': [1, 2]}, crs=4326, epoch=2020.0
    )
    assert wkt.epoch == 2020.0
    assert wkb.epoch == 2020.0
    assert geojson.epoch == 2020.0


def test_ingress_rejects_non_finite_epoch() -> None:
    with pytest.raises(gm.GeometryError, match='coordinate epoch must be a finite'):
        gm.from_wkt('POINT (1 2)', crs=4326, epoch=float('inf'))
    with pytest.raises(gm.GeometryError, match='coordinate epoch must be a finite'):
        gm.from_wkb(gm.Point(1, 2).to_wkb(), crs=4326, epoch=float('inf'))
    with pytest.raises(gm.GeometryError, match='coordinate epoch must be a finite'):
        gm.from_geojson(
            {'type': 'Point', 'coordinates': [1, 2]}, crs=4326, epoch=float('inf')
        )


def test_from_arrow_applies_crs_and_rejects_embedded_conflict() -> None:
    bare = gm.points([1.0, 2.0], [3.0, 4.0])
    recovered = gm.from_arrow(bare.to_arrow(), crs=4326)
    assert recovered.crs == gm.CRS('EPSG:4326')
    tagged = gm.points([1.0], [2.0], space=gm.Space(crs=3857)).to_arrow()
    with pytest.raises(gm.CRSMismatchError, match='conflicts with the embedded'):
        gm.from_arrow(tagged, crs=4326)


def test_from_wkb_crs_is_a_fallback_not_an_override() -> None:
    plain = gm.Point(1, 2).to_wkb()
    assert gm.from_wkb(plain, crs=4326).crs == gm.CRS('EPSG:4326')
    assert gm.from_wkb(plain).crs is None
    ewkb = gm.Point(1, 2, space=gm.Space(crs=4326)).to_wkb(srid='auto')
    assert gm.from_wkb(ewkb, crs=4326).crs == gm.CRS('EPSG:4326')
    assert gm.from_wkb(ewkb).crs == gm.CRS('EPSG:4326')
    with pytest.raises(ValueError, match='conflicts with the embedded EWKB SRID'):
        gm.from_wkb(ewkb, crs=3857)
    with pytest.raises(ValueError, match='conflicts with the embedded EWKT SRID'):
        gm.from_wkt('SRID=4326;POINT (1 2)', crs=3857)


def test_from_wkb_distinguishes_byte_buffers_from_object_row_arrays() -> None:
    point = gm.Point(1, 2)
    payload = point.to_wkb()
    unsigned_bytes = np.frombuffer(payload, dtype=np.uint8)
    signed_bytes = np.frombuffer(payload, dtype=np.int8)
    object_rows = np.array([payload, None], dtype=object)
    fixed_bytes_rows = np.array([payload], dtype=np.bytes_)

    assert gm.from_wkb(unsigned_bytes) == point
    assert gm.from_wkb(signed_bytes) == point
    assert gm.from_wkb(object_rows).to_wkt() == ['POINT (1 2)', None]
    # This particular payload survived S extraction, but the dtype cannot
    # distinguish a trailing coordinate byte from padding in general.
    with pytest.raises(TypeError, match='fixed-width NumPy S/V'):
        gm.from_wkb(fixed_bytes_rows)


def test_batch_wkt_wkb_plain_rows_share_explicit_frame() -> None:
    wkts = ['POINT (1 2)', 'POINT (3 4)']
    from_wkt = gm.from_wkt(wkts, crs=4326, epoch=2020.0)
    assert isinstance(from_wkt, gm.GeometryArray)
    assert from_wkt.crs == gm.CRS('EPSG:4326')
    assert from_wkt.epoch == 2020.0
    assert from_wkt.to_wkt() == wkts
    assert [row.crs for row in from_wkt] == [gm.CRS('EPSG:4326')] * 2
    assert [row.epoch for row in from_wkt] == [2020.0, 2020.0]
    wkbs = [gm.Point(1, 2).to_wkb(), gm.Point(3, 4).to_wkb()]
    from_wkb = gm.from_wkb(wkbs, crs=4326, epoch=2020.0)
    assert isinstance(from_wkb, gm.GeometryArray)
    assert from_wkb.crs == gm.CRS('EPSG:4326')
    assert from_wkb.epoch == 2020.0
    assert from_wkb.to_wkt() == wkts
    assert [row.crs for row in from_wkb] == [gm.CRS('EPSG:4326')] * 2
    assert [row.epoch for row in from_wkb] == [2020.0, 2020.0]


def test_batch_wkt_wkb_embedded_srid_still_reconciles_and_conflicts() -> None:
    ewkts = ['SRID=4326;POINT (1 2)', 'SRID=4326;POINT (3 4)']
    ewkt_array = gm.from_wkt(ewkts, crs=4326, epoch=2020.0)
    assert isinstance(ewkt_array, gm.GeometryArray)
    assert ewkt_array.crs == gm.CRS('EPSG:4326')
    assert ewkt_array.epoch == 2020.0
    assert ewkt_array.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']
    ewkbs = [
        gm.Point(1, 2, space=gm.Space(crs=4326)).to_wkb(srid='auto'),
        gm.Point(3, 4, space=gm.Space(crs=4326)).to_wkb(srid='auto'),
    ]
    ewkb_array = gm.from_wkb(ewkbs, crs=4326, epoch=2020.0)
    assert isinstance(ewkb_array, gm.GeometryArray)
    assert ewkb_array.crs == gm.CRS('EPSG:4326')
    assert ewkb_array.epoch == 2020.0
    assert ewkb_array.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']
    with pytest.raises(
        gm.CRSMismatchError, match='conflicts with the embedded EWKT SRID'
    ) as ewkt_error:
        gm.from_wkt(['POINT (0 0)', 'SRID=3857;POINT (1 2)'], crs=4326)
    assert 'array element 1' in ''.join(ewkt_error.value.__notes__)
    with pytest.raises(
        gm.CRSMismatchError, match='conflicts with the embedded EWKB SRID'
    ) as ewkb_error:
        gm.from_wkb(
            [
                gm.Point(0, 0).to_wkb(),
                gm.Point(1, 2, space=gm.Space(crs=3857)).to_wkb(srid='auto'),
            ],
            crs=4326,
        )
    assert 'array element 1' in ''.join(ewkb_error.value.__notes__)
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkt(['SRID=4326;POINT (0 0)', 'SRID=3857;POINT (1 2)'])
    with pytest.raises(gm.CRSMismatchError, match='requires one shared CRS'):
        gm.from_wkb([
            gm.Point(0, 0, space=gm.Space(crs=4326)).to_wkb(srid='auto'),
            gm.Point(1, 2, space=gm.Space(crs=3857)).to_wkb(srid='auto'),
        ])


@pytest.mark.parametrize(
    ('reader', 'rows'),
    [
        pytest.param(gm.from_wkt, ['POINT (0 0', 1], id='wkt'),
        pytest.param(gm.from_wkb, [b'\x01', 1], id='wkb'),
        pytest.param(
            gm.from_geojson,
            ['{"type":"Point","coordinates":[1]}', object()],
            id='geojson',
        ),
    ],
)
def test_concrete_bulk_parse_error_precedes_later_ownership_error(
    reader: Any, rows: list[Any]
) -> None:
    with pytest.raises(gm.ParseError) as parse_error:
        reader(rows)
    assert parse_error.value.__notes__ == ['while processing array element 0']


@pytest.mark.parametrize(
    ('reader', 'row'),
    [
        pytest.param(gm.from_wkt, 1, id='wkt'),
        pytest.param(gm.from_wkb, 1, id='wkb'),
        pytest.param(gm.from_geojson, object(), id='geojson'),
    ],
)
def test_concrete_bulk_acquisition_error_is_reported_at_row_zero(
    reader: Any, row: Any
) -> None:
    with pytest.raises(TypeError) as type_error:
        reader([row])
    assert type_error.value.__notes__ == ['while processing array element 0']


@pytest.mark.parametrize(
    ('reader', 'valid', 'invalid'),
    [
        pytest.param(
            gm.from_wkt,
            'POINT (1 2)',
            'POINT (1',
            id='wkt',
        ),
        pytest.param(
            gm.from_wkb,
            gm.Point(1, 2).to_wkb(),
            b'\x01',
            id='wkb',
        ),
        pytest.param(
            gm.from_geojson,
            {'type': 'Point', 'coordinates': [1, 2]},
            {'type': 'Point', 'coordinates': [1]},
            id='geojson',
        ),
    ],
)
def test_bulk_readers_stop_lazy_iterators_at_first_malformed_row(
    reader: Any, valid: Any, invalid: Any
) -> None:
    consumed_after_failure = False

    def rows():
        nonlocal consumed_after_failure
        yield valid
        yield invalid
        consumed_after_failure = True
        raise AssertionError('reader consumed a row after the malformed row')

    with pytest.raises(gm.ParseError):
        reader(rows())
    assert not consumed_after_failure


def test_wkb_point_z_empty_requires_all_present_ordinates_nan() -> None:
    nan = float('nan')
    empty_z = struct.pack('<BI3d', 1, 1001, nan, nan, nan)
    assert gm.from_wkb(empty_z).is_empty
    not_empty_z = struct.pack('<BI3d', 1, 1001, nan, nan, 1.0)
    with pytest.raises(gm.ParseError, match='finite'):
        gm.from_wkb(not_empty_z)


def test_geojson_legacy_wgs84_crs_member_is_ignored() -> None:
    for name in ('EPSG:4326', 'urn:ogc:def:crs:OGC:1.3:CRS84'):
        payload = {
            'type': 'Point',
            'coordinates': [1, 2],
            'crs': {'type': 'name', 'properties': {'name': name}},
        }
        point = gm.from_geojson(payload)
        assert point.to_wkt() == 'POINT (1 2)'
        assert point.crs == gm.CRS('OGC:CRS84')
        assert gm.from_geojson(json.dumps(payload)).to_wkt() == 'POINT (1 2)'


def test_geojson_legacy_crs_member_conflicts_with_crs() -> None:
    payload = {
        'type': 'Point',
        'coordinates': [1, 2],
        'crs': {'type': 'name', 'properties': {'name': 'EPSG:4326'}},
    }
    with pytest.raises(gm.ParseError, match='conflicts with crs='):
        gm.from_geojson(payload, crs='EPSG:4979')


def test_geojson_reader_rejects_non_wgs84_crs() -> None:
    with pytest.raises(gm.CRSError, match='WGS84'):
        gm.from_geojson({'type': 'Point', 'coordinates': [1, 2]}, crs=3857)
    assert gm.from_geojson(
        {'type': 'Point', 'coordinates': [1, 2]}, crs=4326
    ).crs == gm.CRS('EPSG:4326')
    assert gm.from_geojson({'type': 'Point', 'coordinates': [1, 2]}).crs == gm.CRS(
        'OGC:CRS84'
    )


def test_foreign_decoders_reject_already_decoded_geometries() -> None:
    point = gm.Point(1, 2)
    with pytest.raises(TypeError, match='already decoded'):
        gm.from_geojson(point)
    with pytest.raises(TypeError, match='already decoded'):
        gm.from_geojson([point])
    with pytest.raises(TypeError, match='already decoded'):
        gm.from_arrow(point)


def test_geojson_legacy_crs_member_conflicts_with_crs_none() -> None:
    payload = {
        'type': 'Point',
        'coordinates': [1, 2],
        'crs': {'type': 'name', 'properties': {'name': 'EPSG:4326'}},
    }
    with pytest.raises(gm.ParseError, match='conflicts with crs=None'):
        gm.from_geojson(payload, crs=None)


def test_geojson_rejects_invalid_polygon_rings() -> None:
    two_point = {'type': 'Polygon', 'coordinates': [[(0, 0), (1, 0)]]}
    unclosed = {'type': 'Polygon', 'coordinates': [[(0, 0), (1, 0), (1, 1), (0, 1)]]}
    with pytest.raises(gm.ParseError, match='requires at least 4 coordinates'):
        gm.from_geojson(two_point)
    with pytest.raises(gm.ParseError, match='explicitly closed'):
        gm.from_geojson(unclosed)


def test_m05_mixed_within_sequence_axes_rejected_uniform_constraint() -> None:
    """m05: within-sequence mixed XY/XYZ is cleanly rejected (no 0-elevation).

    Decision: DOCUMENT + reject, not promotion-with-NaN. gometry's CoordSeq is
    one set of columns with a finite-coordinate invariant — NaN is not a legal
    absent-Z sentinel, and filling 0 invents elevation. GeometryCollection
    members may still differ in axes (cross-member, not within-sequence).

    EXACT repro: ``{"type":"LineString","coordinates":[[0,0],[1,1,5]]}`` raises
    on dict/text/bytes/bulk/features. Uniform sequences still parse.
    """
    mixed = {'type': 'LineString', 'coordinates': [[0, 0], [1, 1, 5]]}
    text = json.dumps(mixed)
    match = r'dimensionally uniform|mixes XY and XYZ'
    for frontend in (mixed, text, text.encode()):
        with pytest.raises(gm.ParseError, match=match) as raised:
            gm.from_geojson(frontend)
        assert type(raised.value) is gm.ParseError
        # No silent acceptance that would invent Z=0.
        assert '0' not in str(raised.value) or 'mixes' in str(raised.value)

    # Bulk + features frontends.
    with pytest.raises(gm.ParseError, match=match):
        gm.from_geojson([mixed])
    feature = {
        'type': 'Feature',
        'geometry': mixed,
        'properties': {},
    }
    for frontend in (feature, json.dumps(feature), json.dumps(feature).encode()):
        with pytest.raises(gm.ParseError, match=match):
            gm.from_geojson(frontend, as_features=True)
        with pytest.raises(gm.ParseError, match=match):
            gm.from_geojson(frontend)

    # Positive: uniform XY and uniform XYZ sequences parse; no invented Z.
    xy = gm.from_geojson({
        'type': 'LineString',
        'coordinates': [[0, 0], [1, 1]],
    })
    assert xy.coordinate_axes == 'XY'
    assert xy.to_wkt() == 'LINESTRING (0 0, 1 1)'

    xyz = gm.from_geojson({
        'type': 'LineString',
        'coordinates': [[0, 0, 1], [1, 1, 5]],
    })
    assert xyz.coordinate_axes == 'XYZ'
    assert list(xyz.coords) == [(0.0, 0.0, 1.0), (1.0, 1.0, 5.0)]
    assert all(c[2] != 0.0 or c[2] == 1.0 for c in xyz.coords)  # no silent zeros

    # Cross-member (GeometryCollection) may still mix axes.
    gc = gm.from_geojson({
        'type': 'GeometryCollection',
        'geometries': [
            {'type': 'Point', 'coordinates': [0, 0]},
            {'type': 'Point', 'coordinates': [1, 1, 5]},
        ],
    })
    assert gc.coordinate_axes == 'XYZ'
    assert [p.coordinate_axes for p in gc.parts] == ['XY', 'XYZ']


def test_m04_geojson_ring_closure_compares_active_ordinates() -> None:
    """m04: RFC 7946 ring closure requires identical first/last positions.

    EXACT repro: first/last match in XY but differ in Z must be REJECTED.
    A properly closed XYZ (and XY) ring is still accepted. Covers dict/str/bytes.
    """
    z_mismatch = {
        'type': 'Polygon',
        'coordinates': [[[0, 0, 1], [1, 0, 1], [1, 1, 1], [0, 0, 2]]],
    }
    text = json.dumps(z_mismatch)
    for frontend in (z_mismatch, text, text.encode()):
        with pytest.raises(gm.ParseError, match='explicitly closed') as raised:
            gm.from_geojson(frontend)
        assert type(raised.value) is gm.ParseError

    # Positive: properly closed XYZ / XY rings still parse.
    closed_xyz = {
        'type': 'Polygon',
        'coordinates': [[[0, 0, 1], [1, 0, 1], [1, 1, 1], [0, 0, 1]]],
    }
    for frontend in (
        closed_xyz,
        json.dumps(closed_xyz),
        json.dumps(closed_xyz).encode(),
    ):
        g = gm.from_geojson(frontend)
        assert g.geometry_type == 'Polygon'
        assert g.coordinate_axes == 'XYZ'
        exterior = list(g.exterior.coords)
        assert exterior[0] == exterior[-1]

    closed_xy = {
        'type': 'Polygon',
        'coordinates': [[[0, 0], [1, 0], [1, 1], [0, 0]]],
    }
    assert gm.from_geojson(closed_xy).geometry_type == 'Polygon'


def test_to_geojson_requires_a_wgs84_frame() -> None:
    projected = gm.Point(500000.0, 4649776.0, space=gm.Space(crs=32633))
    with pytest.raises(ValueError, match='RFC 7946'):
        projected.to_geojson()
    with pytest.raises(ValueError, match='RFC 7946'):
        gm.GeometryArray([projected]).to_geojson()
    assert (
        json.loads(projected.to_space(gm.Space(crs=4326, model='planar')).to_geojson())[
            'type'
        ]
        == 'Point'
    )
    assert json.loads(gm.Point(1, 2).to_geojson())['type'] == 'Point'


def test_ewkt_roundtrip_preserves_crs() -> None:
    point = gm.Point(1, 2, space=gm.Space(crs=4326))
    ewkt = point.to_wkt(srid='auto')
    assert ewkt.startswith('SRID=4326;')
    recovered = gm.from_wkt(ewkt)
    assert recovered.crs == gm.CRS('EPSG:4326')
    assert gm.equals_exact(recovered, point)
    # PostGIS wire alias: CRS84 encodes as SRID 4326 (identity loss on bare decode).
    crs84 = gm.Point(0, 0, space=gm.Space(crs='OGC:CRS84'))
    ewkt84 = crs84.to_wkt(srid='auto')
    assert ewkt84.startswith('SRID=4326;')
    assert gm.from_wkt(ewkt84).crs == gm.CRS('EPSG:4326')
    restored = gm.from_wkt(ewkt84, crs='OGC:CRS84')
    assert restored.crs == gm.CRS('OGC:CRS84')
    assert gm.equals(restored, crs84)


def test_wkt_wkb_and_geojson_roundtrip() -> None:
    polygon = gm.from_wkt('POLYGON ((0 0, 2 0, 2 1, 0 0))', crs=4326)
    wkb = polygon.to_wkb(srid='auto')
    recovered = gm.from_wkb(wkb)
    assert recovered.crs == gm.CRS('EPSG:4326')
    assert recovered.to_wkt() == 'POLYGON ((0 0, 2 0, 2 1, 0 0))'
    assert gm.from_geojson(polygon.to_geojson()).to_wkt() == polygon.to_wkt()
    parsed = gm.from_wkt(['POINT Z (1 2 3)', 'LINESTRING Z (0 0 1, 1 1 2)'], crs=4979)
    assert isinstance(parsed, gm.GeometryArray)
    assert parsed.crs == gm.CRS('EPSG:4979')
    assert parsed.to_wkt() == [
        'POINT Z (1 2 3)',
        'LINESTRING Z (0 0 1, 1 1 2)',
    ]
    geojson = [json.loads(text) for text in parsed.to_geojson()]
    assert geojson[0]['coordinates'] == [1.0, 2.0, 3.0]
    assert geojson[1]['coordinates'] == [[0.0, 0.0, 1.0], [1.0, 1.0, 2.0]]
    geojson_texts = parsed.force_2d().to_geojson()
    geojson_recovered = gm.from_geojson(geojson_texts, crs=4326)
    assert isinstance(geojson_recovered, gm.GeometryArray)
    assert geojson_recovered.crs == gm.CRS('EPSG:4326')
    assert geojson_recovered.to_wkt() == ['POINT (1 2)', 'LINESTRING (0 0, 1 1)']
    geojson_mapping_recovered = gm.from_geojson(
        [
            {'type': 'Point', 'coordinates': [1, 2]},
            {'type': 'LineString', 'coordinates': [[0, 0], [1, 1]]},
        ],
        crs=4326,
    )
    mixed_geojson_recovered = gm.from_geojson(
        [
            {'type': 'Point', 'coordinates': [1, 2]},
            '{"type":"LineString","coordinates":[[0,0],[1,1]]}',
        ],
        crs=4326,
    )
    assert isinstance(geojson_mapping_recovered, gm.GeometryArray)
    assert isinstance(mixed_geojson_recovered, gm.GeometryArray)
    assert geojson_mapping_recovered.crs == gm.CRS('EPSG:4326')
    assert geojson_mapping_recovered.to_wkt() == [
        'POINT (1 2)',
        'LINESTRING (0 0, 1 1)',
    ]
    assert mixed_geojson_recovered.to_wkt() == ['POINT (1 2)', 'LINESTRING (0 0, 1 1)']
    with pytest.raises(gm.InvalidGeometryError, match='GeoJSON cannot represent M'):
        gm.GeometryArray([gm.Point(1, 2, m=3)]).to_geojson()
    with pytest.raises(TypeError, match='GeoJSON cannot represent M'):
        _ = gm.Point(1, 2, m=3).__geo_interface__


def _independent_wgs84_chart_fraction(
    parameter: float,
    start: tuple[float, float],
    end: tuple[float, float],
) -> float:
    intervals = 16_384
    semi_major = 6_378_137.0
    flattening = 1.0 / 298.257223563
    eccentricity_squared = flattening * (2.0 - flattening)
    longitude_rate = math.radians(end[0] - start[0])
    latitude_rate = math.radians(end[1] - start[1])

    def integrate(limit: float) -> float:
        step = limit / intervals
        total = 0.0
        for index in range(intervals + 1):
            fraction = index * step
            latitude = math.radians(start[1] + (end[1] - start[1]) * fraction)
            sine = math.sin(latitude)
            denominator = 1.0 - eccentricity_squared * sine * sine
            meridional_radius = (
                semi_major * (1.0 - eccentricity_squared) / denominator**1.5
            )
            prime_vertical_radius = semi_major / math.sqrt(denominator)
            northing_rate = meridional_radius * latitude_rate
            easting_rate = prime_vertical_radius * math.cos(latitude) * longitude_rate
            weight = 1.0 if index in (0, intervals) else 2.0 if index % 2 == 0 else 4.0
            total += weight * math.hypot(northing_rate, easting_rate)
        return step * total / 3.0

    # Integrate the stored linear lon/lat chart edge, not the endpoint geodesic.
    return integrate(parameter) / integrate(1.0)


def test_geojson_antimeridian_xyz_roundtrips_all_writer_paths() -> None:
    source_start = (144.0, -40.0)
    source_end = (216.0, 60.0)
    fraction = _independent_wgs84_chart_fraction(
        0.5,
        source_start,
        source_end,
    )
    expected_z = 20.0 + 100.0 * fraction
    assert abs(fraction - 0.5) > 1.0e-3

    probe = gm.LineString(
        [(144.0, -40.0), (-144.0, 60.0)],
        z=[20.0, 120.0],
        space=gm.Space(crs='OGC:CRS84', model='chart'),
    ).to_space(gm.Space(crs='OGC:CRS84', model='planar'))
    probe_seam_zs = [
        coordinate[2]
        for part in probe.parts
        for coordinate in part.coords
        if abs(coordinate[0]) == 180.0 and coordinate[1] == 10.0
    ]
    assert len(probe_seam_zs) == 2
    assert probe_seam_zs == pytest.approx([expected_z, expected_z], abs=2.0e-7)
    coowned_z = probe_seam_zs[0]

    source = gm.from_wkt(
        'POLYGON Z ('
        f'(135 -80 {coowned_z}, -135 -80 {coowned_z}, '
        f'-135 80 {coowned_z}, 135 80 {coowned_z}, '
        f'135 -80 {coowned_z}), '
        f'(144 -50 500, 144 -40 20, -144 60 120, '
        f'-144 -50 500, 144 -50 500))',
        space=gm.Space(crs='OGC:CRS84', model='chart'),
    ).to_space(gm.Space(crs='OGC:CRS84', model='planar'))

    array_text = gm.GeometryArray([source]).to_geojson()
    array_roundtrip = gm.from_geojson(array_text)
    assert isinstance(array_roundtrip, gm.GeometryArray)
    feature = gm.Feature(source).__geo_interface__
    features = gm.from_geojson(feature, as_features=True)
    roundtrips = [
        ('string', gm.from_geojson(source.to_geojson())),
        ('array', array_roundtrip[0]),
        ('interface', gm.from_geojson(source.__geo_interface__)),
        ('Feature', features.geometries[0]),
    ]
    for writer, geometry in roundtrips:
        assert geometry.coordinate_axes == 'XYZ', writer
        assert geometry.crs == gm.CRS('OGC:CRS84'), writer
        polygons = (
            [geometry] if geometry.geometry_type == 'Polygon' else list(geometry.parts)
        )
        seam_zs = [
            coordinate[2]
            for polygon in polygons
            for ring in (polygon.exterior, *polygon.interiors)
            for coordinate in ring.coords
            if abs(coordinate[0]) == 180.0 and coordinate[1] == 10.0
        ]
        assert len(seam_zs) >= 2, writer
        assert seam_zs == pytest.approx(
            [expected_z] * len(seam_zs),
            abs=2.0e-7,
        ), writer


def test_force_2d_prepares_geometry_for_each_coordinate_writer() -> None:
    line = gm.LineString([(0, 0), (1, 1)], z=[5, 6], m=[7, 8], space=gm.Space(crs=4326))
    flat = line.force_2d()
    assert flat.to_wkt() == 'LINESTRING (0 0, 1 1)'
    assert gm.from_wkb(flat.to_wkb()).coordinate_axes == 'XY'
    assert json.loads(flat.to_geojson())['coordinates'] == [
        [0.0, 0.0],
        [1.0, 1.0],
    ]
    assert gm.from_polyline(flat.to_polyline()).coordinate_axes == 'XY'
    assert gm.Feature(flat).__geo_interface__['geometry']['coordinates'] == [
        [0.0, 0.0],
        [1.0, 1.0],
    ]
    assert gm.Features([flat]).__geo_interface__['features'][0]['geometry'][
        'coordinates'
    ] == [[0.0, 0.0], [1.0, 1.0]]

    rows = gm.GeometryArray([line]).force_2d()
    assert rows.to_wkt() == ['LINESTRING (0 0, 1 1)']
    assert gm.from_wkb(rows.to_wkb()[0]).coordinate_axes == 'XY'
    assert json.loads(rows.to_geojson()[0])['coordinates'] == [
        [0.0, 0.0],
        [1.0, 1.0],
    ]
    assert rows.to_polyline() == [flat.to_polyline()]
    assert gm.from_arrow(rows.to_arrow())[0].coordinate_axes == 'XY'
    assert rows.to_numpy()[0].coordinate_axes == 'XY'


def test_removed_ordinate_selection_keywords_are_rejected() -> None:
    line = gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326))
    rows = gm.GeometryArray([line])
    for geometry in (line, rows):
        with pytest.raises(TypeError):
            geometry.to_wkt(output_dimension=2)
        with pytest.raises(TypeError):
            geometry.to_geojson(include_z=False)


@pytest.mark.parametrize(
    'geometry',
    [
        pytest.param(gm.Point(1, 2, m=3), id='scalar'),
        pytest.param(gm.GeometryArray([gm.Point(1, 2, m=3)]), id='array'),
    ],
)
def test_geo_interface_rejects_m(geometry: Any) -> None:
    with pytest.raises(TypeError, match=r'cannot represent M'):
        _ = geometry.__geo_interface__


def test_geo_interface_omits_unrepresentable_epoch_metadata() -> None:
    space = gm.Space(crs=4326, epoch=2020.0)
    point = gm.Point(1, 2, space=space)
    points = gm.GeometryArray([point], space=space)

    assert point.__geo_interface__ == {'type': 'Point', 'coordinates': [1.0, 2.0]}
    feature_collection = points.__geo_interface__
    assert feature_collection['features'][0]['geometry'] == point.__geo_interface__
    assert 'crs' not in feature_collection
    assert 'epoch' not in feature_collection


def test_geojson_feature_and_feature_collection_inputs() -> None:

    class GeoInterfaceObject:
        @property
        def __geo_interface__(self) -> dict[str, object]:
            return {'type': 'Point', 'coordinates': [1, 2]}

    feature = {
        'type': 'Feature',
        'properties': {'name': 'origin'},
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
    }
    collection = {
        'type': 'FeatureCollection',
        'features': [
            feature,
            {
                'type': 'Feature',
                'properties': {},
                'geometry': {'type': 'LineString', 'coordinates': [[0, 0], [1, 1]]},
            },
        ],
    }
    assert gm.from_geojson(feature, crs=4326).geometry.to_wkt() == 'POINT (1 2)'
    assert gm.from_geojson(json.dumps(feature)).geometry.to_wkt() == 'POINT (1 2)'
    assert gm.from_geojson(feature).geometry.to_wkt() == 'POINT (1 2)'
    with pytest.raises(TypeError, match='from_geo_interface'):
        gm.from_geojson(GeoInterfaceObject())
    mapping = GeoInterfaceObject().__geo_interface__
    assert gm.from_geojson(mapping).to_wkt() == 'POINT (1 2)'
    with pytest.raises(TypeError, match='already decoded'):
        gm.from_geojson(gm.Point(1, 2))
    geo_interface_array = gm.from_geojson(
        [mapping, {'type': 'Point', 'coordinates': [3, 4]}], crs=4326
    )
    assert isinstance(geo_interface_array, gm.GeometryArray)
    assert geo_interface_array.crs == gm.CRS('EPSG:4326')
    assert geo_interface_array.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']
    with pytest.raises(TypeError, match='array element 1'):
        gm.from_geojson([mapping, gm.Point(3, 4)], crs=4326)
    parsed = gm.from_geojson(collection)
    assert isinstance(parsed, gm.Features)
    assert parsed.geometries.crs == gm.CRS('OGC:CRS84')
    assert parsed.geometries.to_wkt() == ['POINT (1 2)', 'LINESTRING (0 0, 1 1)']
    with pytest.raises(ValueError, match='feature must have a geometry'):
        gm.from_geojson({'type': 'Feature'})
    with pytest.raises(ValueError, match='feature collection requires features'):
        gm.from_geojson({'type': 'FeatureCollection'})


def test_from_geojson_accepts_bytes_bytearray_and_iterables() -> None:
    point = b'{"type":"Point","coordinates":[1,2]}'
    assert gm.from_geojson(point).to_wkt() == 'POINT (1 2)'
    assert gm.from_geojson(bytearray(point)).to_wkt() == 'POINT (1 2)'
    rows = [
        b'{"type":"Point","coordinates":[1,2]}',
        b'{"type":"LineString","coordinates":[[0,0],[1,1]]}',
    ]
    parsed = gm.from_geojson(rows, crs=4326)
    assert isinstance(parsed, gm.GeometryArray)
    assert parsed.crs == gm.CRS('EPSG:4326')
    assert parsed.to_wkt() == ['POINT (1 2)', 'LINESTRING (0 0, 1 1)']
    parsed_bytearray = gm.from_geojson([bytearray(row) for row in rows], crs=4326)
    assert isinstance(parsed_bytearray, gm.GeometryArray)
    assert parsed_bytearray.to_wkt() == parsed.to_wkt()
    with pytest.raises(gm.ParseError, match='GeoJSON'):
        gm.from_geojson(b'\xff')


def test_bulk_binary_readers_snapshot_mutable_byte_rows() -> None:
    point = gm.Point(1, 2)
    wkb_storage = bytearray(point.to_wkb())
    wkb = gm.from_wkb([memoryview(wkb_storage)])
    wkb_storage[:] = b'\x01' * len(wkb_storage)
    assert wkb.to_wkt() == ['POINT (1 2)']

    geojson_storage = bytearray(b'{"type":"Point","coordinates":[3,4]}')
    geojson = gm.from_geojson([memoryview(geojson_storage)])
    geojson_storage[:] = b' ' * len(geojson_storage)
    assert geojson.to_wkt() == ['POINT (3 4)']


def test_geometry_array_stops_lazy_coercion_at_first_malformed_row() -> None:
    consumed_after_failure = False

    def rows():
        nonlocal consumed_after_failure
        yield gm.Point(1, 2).to_wkb()
        yield b'\x01'
        consumed_after_failure = True
        raise AssertionError('GeometryArray consumed a row after malformed WKB')

    with pytest.raises(gm.ParseError):
        gm.GeometryArray(rows())
    assert not consumed_after_failure


def test_geojson_duplicate_key_last_wins_all_frontends() -> None:
    """R18: recognized-member last-value-wins is identical on dict/str/bytes.

    Exact audit repro: shadowed non-string ``type`` then string ``type`` must
    yield Point on every frontend (previously str rejected while bytes accepted).
    """
    s = '{"type":123,"type":"Point","coordinates":[1,2]}'
    expected = 'POINT (1 2)'
    assert gm.from_geojson(s).to_wkt() == expected
    assert gm.from_geojson(s.encode()).to_wkt() == expected
    # Python dict cannot carry duplicate keys; json.loads last-wins matches.
    import json

    assert gm.from_geojson(json.loads(s)).to_wkt() == expected
    assert gm.from_geojson([s]).to_wkt() == [expected]

    # Shadowed coordinates / features / geometries / geometry also last-wins.
    assert (
        gm.from_geojson(
            '{"type":"Point","coordinates":[0,0],"coordinates":[1,2]}'
        ).to_wkt()
        == expected
    )
    assert (
        gm.from_geojson(
            b'{"type":"Point","coordinates":[0,0],"coordinates":[1,2]}'
        ).to_wkt()
        == expected
    )
    feat = (
        '{"type":"Feature","geometry":null,'
        '"geometry":{"type":"Point","coordinates":[1,2]},"properties":{}}'
    )
    assert gm.from_geojson(feat).geometry.to_wkt() == expected
    assert gm.from_geojson(feat.encode()).geometry.to_wkt() == expected

    # Last type wins when final value is invalid → reject everywhere.
    bad = '{"type":"Point","type":123,"coordinates":[1,2]}'
    for v in (bad, bad.encode()):
        with pytest.raises(gm.ParseError, match=r'type|string'):
            gm.from_geojson(v)


def test_m03_from_geojson_rejects_dual_defining_members() -> None:
    """m03: from_geojson shares from_geojson's RFC §7.1 defining-member check.

    EXACT repro: a Feature carrying both defining ``coordinates`` and
    ``geometry`` must be REJECTED on dict/str/bytes — not accepted by ignoring
    coordinates. A normal Feature still parses.
    """
    import json

    dual = {
        'type': 'Feature',
        'coordinates': [9, 9],
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
        'properties': {},
    }
    text = json.dumps(dual)
    for frontend in (dual, text, text.encode()):
        with pytest.raises(
            gm.ParseError,
            match=r'coordinates.*geometries|RFC 7946',
        ) as raised:
            gm.from_geojson(frontend, as_features=True)
        assert type(raised.value) is gm.ParseError
        # Parity with from_geojson.
        with pytest.raises(gm.ParseError, match=r'coordinates|RFC 7946'):
            gm.from_geojson(frontend)

    # Nested in a FeatureCollection (JSON path walks FeatureRowMeta).
    collection = {
        'type': 'FeatureCollection',
        'features': [dual],
    }
    for frontend in (
        collection,
        json.dumps(collection),
        json.dumps(collection).encode(),
    ):
        with pytest.raises(gm.ParseError, match=r'coordinates|RFC 7946'):
            gm.from_geojson(frontend, as_features=True)

    # Positive: a valid Feature still parses on all frontends.
    valid = {
        'type': 'Feature',
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
        'properties': {'k': 1},
    }
    for frontend in (valid, json.dumps(valid), json.dumps(valid).encode()):
        feats = gm.from_geojson(frontend, as_features=True)
        assert feats.geometries.to_wkt() == ['POINT (1 2)']
        assert feats.properties == ({'k': 1},)


def test_rfc7946_cross_type_defining_members_rejected() -> None:
    """R19: RFC 7946 §7.1 cross-type defining-member exclusions on all frontends."""
    import json

    cases = [
        {'type': 'FeatureCollection', 'features': [], 'coordinates': []},
        {
            'type': 'Feature',
            'geometry': {'type': 'Point', 'coordinates': [1, 2]},
            'properties': {},
            'geometries': [],
        },
        {'type': 'Point', 'coordinates': [1, 2], 'properties': {}},
        {'type': 'Point', 'coordinates': [1, 2], 'features': []},
        {'type': 'FeatureCollection', 'features': [], 'geometries': []},
        {'type': 'GeometryCollection', 'geometries': [], 'coordinates': []},
        {'type': 'Point', 'coordinates': [1, 2], 'geometry': None},
    ]
    for case in cases:
        text = json.dumps(case)
        for frontend in (case, text, text.encode()):
            with pytest.raises(gm.ParseError, match=r'RFC 7946|must not contain'):
                gm.from_geojson(frontend)

    # Arbitrary foreign members remain valid.
    foreign = {'type': 'Point', 'coordinates': [1, 2], 'title': 'ok', 'extra': 1}
    assert gm.from_geojson(foreign).to_wkt() == 'POINT (1 2)'
    assert gm.from_geojson(json.dumps(foreign)).to_wkt() == 'POINT (1 2)'
    assert gm.from_geojson(json.dumps(foreign).encode()).to_wkt() == 'POINT (1 2)'

    # Valid kinds still parse on all frontends.
    for kind, payload in [
        ('Point', {'type': 'Point', 'coordinates': [1, 2]}),
        (
            'Feature',
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'properties': {'k': 1},
            },
        ),
        (
            'FeatureCollection',
            {
                'type': 'FeatureCollection',
                'features': [
                    {
                        'type': 'Feature',
                        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                        'properties': {},
                    }
                ],
            },
        ),
        (
            'GeometryCollection',
            {
                'type': 'GeometryCollection',
                'geometries': [{'type': 'Point', 'coordinates': [1, 2]}],
            },
        ),
    ]:
        text = json.dumps(payload)
        for frontend in (payload, text, text.encode()):
            out = gm.from_geojson(frontend)
            if kind == 'FeatureCollection':
                assert out.geometries.to_wkt() == ['POINT (1 2)']
            elif kind == 'Feature':
                assert out.geometry.to_wkt() == 'POINT (1 2)'
            elif kind == 'GeometryCollection':
                assert 'POINT (1 2)' in out.to_wkt()
            else:
                assert out.to_wkt() == 'POINT (1 2)'


def test_geojson_text_rows_use_direct_coordinate_decoder() -> None:
    rows = [
        '{"coordinates":[[0,0],[1,1]],"type":"LineString"}',
        '{"coordinates":[[[0,0],[2,0],[2,2],[0,0]]],"type":"Polygon"}',
        # A shadowed coordinate member is ignored just as serde map decoding
        # ignored it before the direct seeded decoder was introduced.
        '{"coordinates":"shadowed","type":"Point","coordinates":[3,4,5]}',
        '{"type":"Feature","geometry":null}',
    ]
    parsed = gm.from_geojson(rows, crs=None)
    assert parsed.geometries.to_wkt()[:3] == [
        'LINESTRING (0 0, 1 1)',
        'POLYGON ((0 0, 2 0, 2 2, 0 0))',
        'POINT Z (3 4 5)',
    ]
    assert parsed.geometries.is_missing.tolist() == [False, False, False, True]


def test_from_geojson_rejects_non_json_feature_properties() -> None:

    class NotJson:
        pass

    feature = {
        'type': 'Feature',
        'properties': {'bad': NotJson()},
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
    }
    collection = {
        'type': 'FeatureCollection',
        'features': [
            feature,
            {
                'type': 'Feature',
                'properties': {'bad': NotJson()},
                'geometry': {'type': 'LineString', 'coordinates': [[0, 0], [1, 1]]},
            },
        ],
    }
    for value in (feature, collection):
        with pytest.raises(
            gm.ParseError, match='unsupported JSON value type NotJson'
        ) as exc_info:
            gm.from_geojson(value)
        assert exc_info.value.format == 'geojson'


def test_mixed_geometry_and_bytes_batch_coerces_per_item() -> None:
    """Characterization: mixed Geometry + WKB batches succeed via per-item coerce.

    Pure geometry and pure-bytes batches take specialized lanes; a mixed batch
    falls through to per-item ``coerce_geometry`` (not an error). Pin both
    lead-item orders so a first-item dispatch refactor cannot change the lane.
    """
    wkb = gm.Point(1, 2).to_wkb()
    geom = gm.Point(3, 4)
    bytes_first = gm.GeometryArray([wkb, geom])
    assert bytes_first.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']
    geom_first = gm.GeometryArray([geom, wkb])
    assert geom_first.to_wkt() == ['POINT (3 4)', 'POINT (1 2)']


def test_geometry_array_and_geometry_item_coercion_accept_wkb_and_geo_interface() -> (
    None
):

    class GeoInterfaceObject:
        def __init__(self, x: float, y: float) -> None:
            self.x = x
            self.y = y

        @property
        def __geo_interface__(self) -> dict[str, object]:
            return {'type': 'Point', 'coordinates': [self.x, self.y]}

    wkbs = [gm.Point(1, 2).to_wkb(), gm.Point(3, 4).to_wkb()]
    array = gm.GeometryArray(wkbs)
    assert array.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']
    from_wkb = gm.from_wkb(wkbs)
    assert isinstance(from_wkb, gm.GeometryArray)
    assert array.to_wkt() == from_wkb.to_wkt()
    framed = gm.GeometryArray(wkbs, space=gm.Space(crs=4326, epoch=2020.0))
    assert framed.crs == gm.CRS('EPSG:4326')
    assert framed.epoch == 2020.0
    assert [row.crs for row in framed] == [gm.CRS('EPSG:4326')] * 2
    assert [row.epoch for row in framed] == [2020.0, 2020.0]
    with pytest.raises(gm.ParseError, match='invalid WKB') as parse_error:
        gm.GeometryArray([wkbs[0], b'\x01\xff\xff\xff\xff'])
    assert parse_error.value.__notes__ == ['while processing array element 1']
    points = gm.GeometryArray([gm.Point(1, 2), gm.Point(3, 4)])
    assert points.to_wkt() == ['POINT (1 2)', 'POINT (3 4)']
    with pytest.raises(
        TypeError, match=r'GeometryArray\(\[geom\]\).*GeometryArray\(geom.parts\)'
    ):
        gm.GeometryArray(gm.Point(1, 2))
    multipart = gm.MultiPoint([(0, 0), (1, 1), (2, 2)])
    with pytest.raises(
        TypeError, match=r'GeometryArray\(\[geom\]\).*GeometryArray\(geom.parts\)'
    ):
        gm.GeometryArray(multipart)
    mixed = gm.GeometryArray([wkbs[0], gm.Point(3, 4), GeoInterfaceObject(5, 6)])
    assert mixed.to_wkt() == ['POINT (1 2)', 'POINT (3 4)', 'POINT (5 6)']
    inserted = gm.SpatialIndex()
    np.testing.assert_array_equal(
        inserted.insert([wkbs[0], gm.Point(3, 4), GeoInterfaceObject(5, 6)]),
        [0, 1, 2],
    )
    np.testing.assert_array_equal(gm.nearest(gm.Point(5, 6), list(mixed)), [2])
    left, right = gm.join(
        [wkbs[0], gm.Point(3, 4), GeoInterfaceObject(5, 6)],
        [gm.Point(1, 2)],
    )
    np.testing.assert_array_equal(left, [0])
    np.testing.assert_array_equal(right, [0])
    np.testing.assert_allclose(
        gm.GeometryArray([wkbs[0], gm.Point(3, 4), GeoInterfaceObject(5, 6)]).bounds,
        [[1, 2, 1, 2], [3, 4, 3, 4], [5, 6, 5, 6]],
    )
    view = gm.GeometryArray([
        wkbs[0],
        gm.Point(3, 4),
        GeoInterfaceObject(5, 6),
    ]).coords
    assert np.asarray(view, dtype=np.float64).tolist() == [
        [1.0, 2.0],
        [3.0, 4.0],
        [5.0, 6.0],
    ]
    indexed = gm.SpatialIndex(wkbs)
    np.testing.assert_array_equal(indexed.query(gm.Point(1, 2)), [0])
    geo_index = gm.SpatialIndex([GeoInterfaceObject(1, 2), GeoInterfaceObject(3, 4)])
    np.testing.assert_array_equal(geo_index.query(gm.Point(3, 4)), [1])
    hetero_index = gm.SpatialIndex([GeoInterfaceObject(1, 2), gm.Point(3, 4)])
    np.testing.assert_array_equal(hetero_index.query(gm.Point(1, 2)), [0])
    ewkbs = [
        gm.Point(1, 2, space=gm.Space(crs=4326)).to_wkb(srid='auto'),
        gm.Point(3, 4, space=gm.Space(crs=4326)).to_wkb(srid='auto'),
    ]
    reconciled = gm.GeometryArray(ewkbs)
    expected = gm.from_wkb(ewkbs)
    assert isinstance(expected, gm.GeometryArray)
    assert reconciled.crs == expected.crs == gm.CRS('EPSG:4326')
    assert reconciled.to_wkt() == expected.to_wkt()
    with pytest.raises(gm.CRSMismatchError):
        gm.GeometryArray([
            ewkbs[0],
            gm.Point(3, 4, space=gm.Space(crs=3857)).to_wkb(srid='auto'),
        ])


def test_geometry_array_accepts_direct_geojson_mapping_rows() -> None:
    rows = [
        {'type': 'Point', 'coordinates': [1, 2]},
        {'type': 'LineString', 'coordinates': [[0, 0], [1, 1]]},
        None,
    ]

    array = gm.GeometryArray(rows, space=gm.Space(crs=4326, epoch=2020.0))
    assert isinstance(array[0], gm.Point)
    assert isinstance(array[1], gm.LineString)
    assert array.to_wkt() == [
        'POINT (1 2)',
        'LINESTRING (0 0, 1 1)',
        None,
    ]
    assert array.crs == gm.CRS('EPSG:4326')
    assert array.epoch == 2020.0
    assert array.is_missing.tolist() == [False, False, True]
    assert array[0].crs == gm.CRS('EPSG:4326')
    assert array[1].epoch == 2020.0

    with pytest.raises(gm.ParseError, match='invalid __geo_interface__'):
        gm.GeometryArray([{'type': 'Point', 'coordinates': [1]}])


def test_from_geojson_text_fast_path_preserves_geojson_payloads() -> None:
    payload = {
        'type': 'FeatureCollection',
        'features': [
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'properties': {
                    'name': 'A',
                    'nested': {'items': [1, 2.5, None, 'x']},
                    'flag': True,
                },
                'id': 'point-a',
            },
            {
                'type': 'Feature',
                'geometry': {'type': 'LineString', 'coordinates': [[0, 0], [1, 1]]},
                'properties': {},
                'id': 42,
            },
            {
                'type': 'Feature',
                'geometry': {
                    'type': 'Polygon',
                    'coordinates': [[[0, 0], [1, 0], [1, 1], [0, 0]]],
                },
                'properties': None,
            },
        ],
    }
    parsed = gm.from_geojson(json.dumps(payload), as_features=True)
    assert parsed.geometries.to_wkt() == [
        'POINT (1 2)',
        'LINESTRING (0 0, 1 1)',
        'POLYGON ((0 0, 1 0, 1 1, 0 0))',
    ]
    expected_properties = {
        'name': 'A',
        'nested': {'items': (1, 2.5, None, 'x')},
        'flag': True,
    }
    assert parsed.properties == (
        expected_properties,
        {},
        None,
    )
    assert parsed.ids == ('point-a', 42, None)
    assert (
        gm.from_geojson(json.dumps(payload).encode(), as_features=True).properties
        == parsed.properties
    )
    assert (
        gm.from_geojson(bytearray(json.dumps(payload), 'utf-8'), as_features=True).ids
        == parsed.ids
    )

    single = gm.from_geojson(json.dumps(payload['features'][0]), as_features=True)
    assert single.geometries.to_wkt() == ['POINT (1 2)']
    assert single.properties == (expected_properties,)
    assert single.ids == ('point-a',)

    empty = gm.from_geojson(
        '{"type":"FeatureCollection","features":[]}', as_features=True
    )
    assert len(empty.geometries) == 0
    assert empty.properties == ()
    assert empty.ids == ()


def test_from_geojson_text_fast_path_errors_match_python_path() -> None:
    missing_geometry = '{"type":"Feature","properties":{}}'
    with pytest.raises(
        gm.ParseError, match='each feature must have a geometry'
    ) as missing:
        gm.from_geojson(missing_geometry, as_features=True)
    assert missing.value.format == 'geojson'

    with pytest.raises(gm.ParseError, match='unsupported GeoJSON') as bad_kind:
        gm.from_geojson('{"type":"Nonsense"}', as_features=True)
    assert bad_kind.value.format == 'geojson'

    with pytest.raises(
        gm.ParseError, match='feature collection features must be iterable'
    ):
        gm.from_geojson('{"type":"FeatureCollection","features":123}', as_features=True)
    with pytest.raises(gm.ParseError, match='properties must be a mapping'):
        gm.from_geojson(
            '{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},'
            '"properties":3}',
            as_features=True,
        )
    with pytest.raises(gm.ParseError, match='feature id'):
        gm.from_geojson(
            '{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},'
            '"id":true}',
            as_features=True,
        )
    with pytest.raises(
        gm.CRSError,
        match=r'^a coordinate epoch requires a CRS in the complete Space$',
    ):
        gm.from_geojson(missing_geometry, crs=None, epoch=2020.0, as_features=True)
    with pytest.raises(gm.CRSError, match='WGS84'):
        gm.from_geojson(missing_geometry, crs='EPSG:3857', as_features=True)
    with pytest.raises(gm.GeometryError, match='coordinate epoch must be a finite'):
        gm.from_geojson(missing_geometry, epoch=math.inf, as_features=True)


@pytest.mark.parametrize(
    'payload',
    [
        '{"type":"FeatureCollection","c\\u0072s":{"type":"name","properties":{"name":"EPSG:4326"}},"features":[]}',
        '[{"type":"Feature","c\\u0072s":{"type":"name","properties":{"name":"EPSG:4326"}},"geometry":{"type":"Point","coordinates":[1,2]}}]',
        '[{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2],"c\\u0072s":{"type":"name","properties":{"name":"EPSG:4326"}}}}]',
    ],
)
def test_from_geojson_single_pass_captures_escaped_legacy_crs(payload: str) -> None:
    with pytest.raises(gm.ParseError, match='conflicts with crs=None'):
        gm.from_geojson(payload, crs=None, as_features=True)

    # Backslashes in ordinary feature side data no longer trigger a second
    # whole-document parse; they remain ordinary JSON strings.
    clean = (
        '{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},'
        '"properties":{"path":"C:\\\\tiles\\\\a"}}'
    )
    assert gm.from_geojson(clean, as_features=True).properties == (
        {'path': 'C:\\tiles\\a'},
    )


def test_require_parses_wkt_wkb_and_geojson() -> None:
    wkt_point = gm.require('POINT (3 4)', crs=4326, axes='XY')
    assert wkt_point.to_wkt() == 'POINT (3 4)'
    wkb_point = gm.require(gm.Point(5, 6).to_wkb(), crs=4326, axes='XY')
    assert wkb_point.to_wkt() == 'POINT (5 6)'
    geojson_point = gm.require(
        {'type': 'Point', 'coordinates': [7, 8]}, crs=4326, axes='XY'
    )
    assert geojson_point.to_wkt() == 'POINT (7 8)'
    geojson_bytes = b'  {"type":"Point","coordinates":[9,10]}'
    assert gm.require(geojson_bytes).to_wkt() == 'POINT (9 10)'
    assert gm.require(memoryview(geojson_bytes)).to_wkt() == 'POINT (9 10)'
    # Well-formed EWKT routes to the WKT parser (not GeoJSON).
    assert gm.require('SRID=4326;POINT(1 2)').to_wkt() == 'POINT (1 2)'
    # Malformed SRID= (missing ';') is EWKT, not a confusing GeoJSON error.
    with pytest.raises(gm.ParseError, match='EWKT') as malformed_ewkt:
        gm.require('SRID=4326POINT(1 2)')
    assert 'GeoJSON' not in str(malformed_ewkt.value)


def test_require_checks_complete_space_without_relabelling_native_values() -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.0)
    point = gm.Point(1, 2, space=space)
    array = gm.GeometryArray([point, None], space=space)
    for value in (point, array, array[:0], array[1:]):
        assert gm.require(value, space=space).space == space
        assert gm.require(value, model='spherical', epoch=2020.0).space == space
        with pytest.raises(gm.GeometryError):
            gm.require(value, model='chart')
        with pytest.raises(gm.GeometryError):
            gm.require(value, epoch=2021.0)
    assert gm.require(array.parts, space=space).space == space
    with pytest.raises(gm.GeometryError):
        gm.require(array.parts, model='chart')
    with pytest.raises(TypeError):
        gm.require(point, space=space, model='spherical')
    with pytest.raises(gm.CRSMismatchError):
        gm.require(gm.Point(1, 2), space=space)
    with pytest.raises(gm.CRSMismatchError):
        gm.require(point, space=gm.Space(crs=3857))


def test_require_admits_raw_wkt_and_wkb_with_explicit_space() -> None:
    space = gm.Space(crs=4326, model='chart', epoch=2020.0)
    for value in ('POINT (1 2)', gm.Point(1, 2).to_wkb()):
        assert gm.require(value, space=space).space == space
    result = gm.require(['POINT (1 2)', None], space=space)
    assert result.space == space
    assert result.to_wkt() == ['POINT (1 2)', None]
    assert gm.require([None], space=space).space == space
    assert gm.require('POINT (1 2)', crs=4326, model='chart', epoch=2020).space == space
    with pytest.raises(gm.GeometryError):
        gm.require({'type': 'Point', 'coordinates': [1, 2]}, space=space)
    polygon = 'POLYGON ((0 0, 0 10, 10 10, 10 0, 0 0))'
    expected = gm.from_wkt(polygon, space=space)
    assert gm.equals_identical(gm.require(polygon, space=space), expected)
    assert gm.equals_identical(
        gm.require(gm.from_wkt(polygon).to_wkb(), space=space), expected
    )
    planar = gm.Space(crs=4326, epoch=2020.0)
    assert (
        gm.require({'type': 'Point', 'coordinates': [1, 2]}, space=planar).space
        == planar
    )


def test_require_checks_declared_crs_on_empty_parts() -> None:
    space = gm.Space(crs=4326)
    parts = gm.from_wkt('GEOMETRYCOLLECTION EMPTY', space=space).parts
    assert gm.require(parts, crs=4326).space == space
    assert gm.require(parts, space=space).space == space
    with pytest.raises(gm.CRSMismatchError):
        gm.require(parts, crs=3857)
    with pytest.raises(gm.CRSMismatchError):
        gm.require(parts, space=gm.Space(crs=3857))


def test_require_validates_arrays_and_general_iterables_atomically() -> None:
    points = gm.points([0, 1], [2, 3]).with_space(gm.Space(crs=4326))
    required = gm.require(points, crs=4326, axes='XY')
    assert isinstance(required, gm.GeometryArray)
    assert required.crs == gm.CRS('EPSG:4326')
    assert required.to_wkt() == ['POINT (0 2)', 'POINT (1 3)']

    values = (
        value
        for value in (
            'POINT (4 5)',
            gm.Point(6, 7).to_wkb(),
            {'type': 'Point', 'coordinates': [8, 9]},
            None,
        )
    )
    parsed = gm.require(values, crs=4326, axes='XY')
    assert isinstance(parsed, gm.GeometryArray)
    assert parsed.to_wkt() == ['POINT (4 5)', 'POINT (6 7)', 'POINT (8 9)', None]
    assert parsed.is_missing.tolist() == [False, False, False, True]

    source = [gm.Point(0, 0), gm.Polygon([(0, 0), (1, 1), (1, 0), (0, 1)])]
    with pytest.raises(gm.InvalidGeometryError, match='geometry 1 is invalid'):
        gm.require(source)
    assert source[0].crs is None


def test_require_streams_validation_before_reading_the_next_row() -> None:
    class InvalidThenExplodes:
        def __init__(self) -> None:
            self.read_rows = 0

        def __iter__(self):
            self.read_rows += 1
            yield gm.Polygon([(0, 0), (1, 1), (1, 0), (0, 1), (0, 0)])
            self.read_rows += 1
            raise AssertionError('require read past the first invalid row')

    source = InvalidThenExplodes()
    with pytest.raises(gm.InvalidGeometryError) as raised:
        gm.require(source)

    assert source.read_rows == 1
    error = raised.value
    assert error.row == 0
    assert error.path == '$'
    assert error.code == 'self_intersection'
    assert error.detail in str(error)


def test_require_validation_issue_is_structured_on_scalar_array_and_protocol() -> None:
    invalid = gm.Polygon([(0, 0), (1, 1), (1, 0), (0, 1), (0, 0)])

    with pytest.raises(gm.InvalidGeometryError) as scalar:
        gm.require(invalid)
    assert (scalar.value.row, scalar.value.code, scalar.value.path) == (
        None,
        'self_intersection',
        '$',
    )
    report = invalid.validate()
    assert (report.code, report.detail, report.path) == (
        'self_intersection',
        scalar.value.detail,
        '$',
    )

    with pytest.raises(gm.InvalidGeometryError) as array:
        gm.require(gm.GeometryArray([gm.Point(0, 0), invalid]))
    assert (array.value.row, array.value.code, array.value.path) == (
        1,
        'self_intersection',
        '$',
    )
    assert (array.value.detail, array.value.location) == (
        scalar.value.detail,
        scalar.value.location,
    )

    class ForeignGeometry:
        @property
        def __geo_interface__(self):
            return {
                'type': 'Polygon',
                'coordinates': [[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]],
            }

    with pytest.raises(gm.InvalidGeometryError) as protocol:
        gm.require(ForeignGeometry())
    assert (protocol.value.row, protocol.value.code, protocol.value.path) == (
        None,
        'self_intersection',
        '$',
    )
    assert (protocol.value.detail, protocol.value.location) == (
        scalar.value.detail,
        scalar.value.location,
    )

    grouped = gm.GeometryArray([gm.Point(0, 0), invalid]).parts
    with pytest.raises(gm.InvalidGeometryError) as groups:
        gm.require(grouped)
    assert (groups.value.row, groups.value.code, groups.value.path) == (
        1,
        'self_intersection',
        '$',
    )
    assert (groups.value.detail, groups.value.location) == (
        scalar.value.detail,
        scalar.value.location,
    )


def test_validate_boundary_helper_parses_and_enforces_storage_contracts() -> None:
    feature = {
        'type': 'Feature',
        'properties': {},
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
    }
    point = gm.require(feature, crs=4326, axes='XY')
    assert point.to_wkt() == 'POINT (1 2)'
    assert point.crs == gm.CRS('EPSG:4326')
    with pytest.raises(ValueError, match='expected CRS "EPSG:3857"'):
        gm.require(point, crs=3857)
    with pytest.raises(ValueError, match='expected axes'):
        gm.require(gm.Point(1, 2, z=3, space=gm.Space(crs=4326)), crs=4326, axes='XY')
    with pytest.raises(ValueError, match='self-intersection'):
        gm.require(gm.Polygon([(0, 0), (1, 1), (1, 0), (0, 1)]), axes='XY')


def test_v1_api_convenience_and_ewkb_helpers() -> None:
    point = gm.Point(21.0, 52.0, space=gm.Space(crs=4326))
    values = gm.GeometryArray([point, gm.Point(22.0, 52.0, space=gm.Space(crs=4326))])
    assigned = gm.GeometryArray(
        [
            gm.Point(1, 2, space=gm.Space(crs=4326)),
            gm.Point(3, 4, space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )
    assert point.to_wkt() == 'POINT (21 52)'
    assert point.coordinate_axes == 'XY'
    assert not point.has_z
    assert not point.has_m
    assert values.common_coordinate_axes == 'XY'
    assert not values.has_z.any()
    assert not values.has_m.any()
    np.testing.assert_allclose(
        values.bounds, [[21.0, 52.0, 21.0, 52.0], [22.0, 52.0, 22.0, 52.0]]
    )
    assert values.total_bounds == (21.0, 52.0, 22.0, 52.0)
    assert point.bounds == (21.0, 52.0, 21.0, 52.0)
    assert gm.box(0, 0, 2, 2).area == 4
    np.testing.assert_allclose(
        gm.GeometryArray([gm.Point(21.0, 52.0), gm.Point(22.0, 52.0)]).area,
        [0.0, 0.0],
    )
    assert gm.LineString([(0, 0), (3, 4)]).length == 5
    np.testing.assert_allclose(
        gm.GeometryArray([gm.LineString([(0, 0), (3, 4)]), gm.Point(0, 0)]).length,
        [5.0, 0.0],
    )
    assert gm.distance(gm.Point(0, 0), gm.Point(3, 4)) == 5
    np.testing.assert_allclose(
        gm.distance(gm.Point(0, 0), gm.points([0, 3], [0, 4])), [0.0, 5.0]
    )
    np.testing.assert_allclose(
        gm.distance(gm.points([0, 3], [0, 4]), gm.Point(0, 0)), [0.0, 5.0]
    )
    np.testing.assert_allclose(
        gm.distance(gm.points([0, 3], [0, 4]), gm.points([0, 0], [0, 0])), [0.0, 5.0]
    )
    np.testing.assert_allclose(
        gm.distance(gm.points([0, 3], [0, 4]), gm.Point(0, 0)), [0.0, 5.0]
    )
    np.testing.assert_allclose(
        gm.distance(gm.points([0, 3], [0, 4]), gm.points([0, 0], [0, 0])), [0.0, 5.0]
    )
    np.testing.assert_array_equal(
        gm.dwithin(gm.Point(0, 0), gm.points([0, 3], [0, 4]), 5), [True, True]
    )
    np.testing.assert_array_equal(
        gm.dwithin(gm.points([0, 3], [0, 4]), gm.Point(0, 0), 5), [True, True]
    )
    np.testing.assert_array_equal(
        gm.dwithin(gm.points([0, 3], [0, 4]), gm.points([0, 0], [0, 0]), 4.99),
        [True, False],
    )
    np.testing.assert_array_equal(
        gm.dwithin(gm.points([0, 3], [0, 4]), gm.Point(0, 0), 5), [True, True]
    )
    np.testing.assert_array_equal(
        gm.dwithin(gm.points([0, 3], [0, 4]), gm.points([0, 0], [0, 0]), 4.99),
        [True, False],
    )
    assert gm.dwithin(gm.Point(0, 0), gm.Point(3, 4), 4.99) is False
    collection = gm.GeometryCollection([
        gm.LineString([(0, 0), (0, 1)]),
        gm.Point(10, 0),
    ])
    assert gm.distance(collection, gm.Point(9, 0)) == 1.0
    assert gm.dwithin(collection, gm.Point(9, 0), 1.0) is True
    assert gm.dwithin(collection, gm.Point(9, 0), 0.99) is False
    far_point = gm.Point(1e200, 0)
    far_line = gm.LineString([(0, 0), (0, 1)])
    assert gm.dwithin(far_line, far_point, 5e199) is False
    assert gm.dwithin(far_line, far_point, 1.5e200) is True
    lines = gm.GeometryArray([
        gm.LineString([(0, 0), (1, 0)]),
        gm.LineString([(0, 0), (0, 2)]),
    ])
    targets = gm.GeometryArray([
        gm.LineString([(0, 1), (1, 1)]),
        gm.LineString([(1, 0), (1, 2)]),
    ])
    np.testing.assert_allclose(
        gm.hausdorff_distance(lines, targets, max_error=1e-12),
        [1.0, 1.0],
        rtol=0.0,
        atol=1e-12,
    )
    assert gm.frechet_distance(lines, targets) == pytest.approx([1.0, 1.0])
    with pytest.raises(ValueError, match='same length'):
        gm.distance(gm.points([0, 3], [0, 4]), gm.points([0], [0]))
    with pytest.raises(ValueError, match='same length'):
        gm.distance(gm.points([0, 3], [0, 4]), gm.points([0], [0]))
    with pytest.raises(ValueError, match='non-negative finite'):
        gm.dwithin(gm.points([0, 3], [0, 4]), gm.Point(0, 0), -1)
    assert point.area == 0.0
    np.testing.assert_allclose(values.area, [0.0, 0.0])
    assert (
        gm.LineString([(21.0, 52.0), (22.0, 52.0)], space=gm.Space(crs=4326)).length
        > 0.0
    )
    assert gm.distance(
        point, gm.Point(22.0, 52.0, space=gm.Space(crs=4326))
    ) == pytest.approx(68677.47478989759)
    assert gm.distance(point, gm.Point(22.0, 52.0, space=gm.Space(crs=4326))) > 60000
    np.testing.assert_array_equal(gm.dwithin(values, point, 100000.0), [True, True])
    np.testing.assert_array_equal(gm.dwithin(values, point, 1.0), [True, False])
    with pytest.raises(
        gm.CRSMismatchError, match='distance requires matching CRS metadata'
    ):
        gm.distance(
            gm.Point(0, 0, space=gm.Space(crs=3857)),
            gm.Point(0, 0, space=gm.Space(crs=32634)),
        )
    with pytest.raises(
        gm.CRSMismatchError, match='dwithin requires matching CRS metadata'
    ):
        gm.dwithin(
            gm.Point(0, 0, space=gm.Space(crs=3857)),
            gm.Point(0, 0, space=gm.Space(crs=32634)),
            1.0,
        )
    assert (
        gm.distance(
            point.with_space(point.space.__replace__(crs=None, epoch=None)),
            gm.Point(22.0, 52.0),
        )
        == 1.0
    )
    assert gm.require(point, crs=4326, axes='XY').to_wkt() == point.to_wkt()
    with pytest.raises(ValueError, match='unknown axes'):
        gm.require(point, axes=cast('Any', '2D'))
    assert gm.from_wkb(point.to_wkb(srid='auto')).crs == gm.CRS('EPSG:4326')
    assert gm.from_wkb(point.to_wkb(srid='auto')).to_wkt() == point.to_wkt()
    assert assigned.crs == gm.CRS('EPSG:4326')
    assert assigned[0].crs == gm.CRS('EPSG:4326')
    assert (
        gm.require(assigned, crs=4326).to_arrow().type.extension_name
        == 'geoarrow.point'
    )
    with pytest.raises(gm.CRSMismatchError):
        gm.GeometryArray([
            gm.Point(1, 2, space=gm.Space(crs=4326)),
            gm.Point(1, 2, space=gm.Space(crs=3857)),
        ])
    with pytest.raises(gm.CRSMismatchError):
        gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326)), gm.Point(1, 2)])
    with pytest.raises(gm.CRSMismatchError, match='expected CRS'):
        gm.require(point, crs=3857)
    with pytest.raises(ValueError, match='expected axes'):
        gm.require(point, axes='XYZ')


def test_constructors_emit_dimensional_wkt() -> None:
    assert (
        gm.LineString([(0, 0, 1, 2), (1, 1, 3, 4)]).to_wkt()
        == 'LINESTRING ZM (0 0 1 2, 1 1 3 4)'
    )
    assert (
        gm.Polygon([(0, 0, 1), (1, 0, 1), (0, 1, 1)]).to_wkt()
        == 'POLYGON Z ((0 0 1, 1 0 1, 0 1 1, 0 0 1))'
    )
    assert (
        gm.MultiPolygon([[[(0, 0, 1, 2), (1, 0, 1, 2), (0, 1, 1, 2)]]]).to_wkt()
        == 'MULTIPOLYGON ZM (((0 0 1 2, 1 0 1 2, 0 1 1 2, 0 0 1 2)))'
    )


def test_empty_geometry_collection_wkt_roundtrips() -> None:
    empty = gm.from_wkt('GEOMETRYCOLLECTION EMPTY')
    assert empty.geometry_type == 'GeometryCollection'
    assert empty.to_wkt() == 'GEOMETRYCOLLECTION EMPTY'
    assert empty.bounds is None
    assert empty.area == 0
    assert empty.length == 0
    assert empty.validate().is_valid
    assert len(empty.parts) == 0


def test_multi_geometries_and_collections_roundtrip_through_public_io() -> None:
    multipoint = gm.MultiPoint([(0, 0), (2, 2)], space=gm.Space(crs=4326))
    multiline = gm.MultiLineString(
        [[(0, 0), (1, 1)], [(2, 2), (3, 2)]], space=gm.Space(crs=4326)
    )
    multipolygon = gm.MultiPolygon(
        [
            gm.box(0, 0, 1, 1, space=gm.Space(crs=4326)),
            [[(2, 2), (4, 2), (4, 4), (2, 4)]],
        ],
        space=gm.Space(crs=4326),
    )
    collection = gm.GeometryCollection(
        [multipoint, multiline, multipolygon], space=gm.Space(crs=4326)
    )
    assert multipoint.geometry_type == 'MultiPoint'
    assert multiline.geometry_type == 'MultiLineString'
    assert multipolygon.geometry_type == 'MultiPolygon'
    assert collection.geometry_type == 'GeometryCollection'
    assert multipolygon.bounds == (0.0, 0.0, 4.0, 4.0)
    assert (
        multipolygon.with_space(
            multipolygon.space.__replace__(crs=None, epoch=None)
        ).area
        == 5
    )
    assert multiline.with_space(
        multiline.space.__replace__(crs=None, epoch=None)
    ).length == pytest.approx(math.sqrt(2) + 1)
    assert multipolygon.area > 0
    assert multiline.length > 0
    assert gm.contains(multipoint, gm.Point(2, 2, space=gm.Space(crs=4326)))
    assert gm.contains(multipolygon, gm.Point(3, 3, space=gm.Space(crs=4326)))
    assert gm.intersects(collection, gm.Point(3, 3, space=gm.Space(crs=4326)))
    assert [part.geometry_type for part in collection.parts] == [
        'MultiPoint',
        'MultiLineString',
        'MultiPolygon',
    ]
    assert len(collection.coords) == 16
    assert [ring.geometry_type for ring in list(multipolygon.boundary().parts)] == [
        'LineString',
        'LineString',
    ]
    for geometry in (multipoint, multiline, multipolygon, collection):
        assert gm.from_wkt(geometry.to_wkt()).to_wkt() == geometry.to_wkt()
        assert gm.from_wkb(geometry.to_wkb()).to_wkt() == geometry.to_wkt()
        assert gm.from_wkb(geometry.to_wkb(srid='auto')).crs == gm.CRS('EPSG:4326')
        assert (
            gm.from_geojson(geometry.to_geojson(), crs=4326).to_wkt()
            == geometry.to_wkt()
        )


def test_wkb_parser_is_strict_and_accepts_big_endian_input() -> None:
    big_endian_point = struct.pack('>BIdd', 0, 1, 1.0, 2.0)
    big_endian_ewkb_point = struct.pack('>BII', 0, 536870913, 4326) + struct.pack(
        '>dd', 1.0, 2.0
    )
    assert gm.from_wkb(big_endian_point).to_wkt() == 'POINT (1 2)'
    recovered = gm.from_wkb(big_endian_ewkb_point)
    assert recovered.crs == gm.CRS('EPSG:4326')
    assert recovered.to_wkt() == 'POINT (1 2)'
    with pytest.raises(ValueError, match='trailing bytes after WKB geometry'):
        gm.from_wkb(gm.Point(1, 2).to_wkb() + b'extra')
    nested_srid = struct.pack('<BIIBII', 1, 7, 1, 1, 536870913, 4326) + struct.pack(
        '<dd', 1.0, 2.0
    )
    # A member-only SRID under an SRID-less container ESTABLISHES the frame
    # (PostGIS payloads may stamp members only); sibling disagreement rejects.
    adopted = gm.from_wkb(nested_srid)
    assert adopted.crs == gm.CRS('EPSG:4326')
    conflicting_members = (
        struct.pack('<BII', 1, 7, 2)
        + struct.pack('<BII', 1, 536870913, 4326)
        + struct.pack('<dd', 1.0, 2.0)
        + struct.pack('<BII', 1, 536870913, 3857)
        + struct.pack('<dd', 3.0, 4.0)
    )
    with pytest.raises(gm.ParseError) as srid_conflict:
        gm.from_wkb(conflicting_members)
    assert str(srid_conflict.value) == (
        'invalid WKB: nested WKB SRID 3857 conflicts with enclosing SRID 4326 '
        'at GEOMETRYCOLLECTION member 1'
    )
    with pytest.raises(gm.ParseError) as unknown_type:
        gm.from_wkb(struct.pack('<BI', 1, 99))
    assert str(unknown_type.value) == ('invalid WKB: unsupported WKB geometry type 99')


def test_wkt_float_parse_bit_identical_to_std() -> None:
    import struct

    tokens = [
        '0',
        '-0.0',
        '1.2345678901234567',
        '-987654321.123456789',
        '1e308',
        '1e-308',
        '5.5e-17',
        '-2.5E+12',
        '3.141592653589793',
        '2.2250738585072014e-308',
    ]
    for token in tokens:
        std_bits = struct.unpack('>Q', struct.pack('>d', float(token)))[0]
        point = cast('gm.Point', gm.from_wkt(f'POINT Z ({token} {token} {token})'))
        assert struct.unpack('>Q', struct.pack('>d', point.x))[0] == std_bits, token
        assert struct.unpack('>Q', struct.pack('>d', point.y))[0] == std_bits, token
        assert struct.unpack('>Q', struct.pack('>d', point.z))[0] == std_bits, token


def test_wkt_parser_rejects_prefix_collisions_and_trailing_text() -> None:
    for value in ('POINTLESS (1 2)', 'POINT (1 2) trailing', 'POINT ZBAD (1 2 3)'):
        with pytest.raises(gm.ParseError, match='invalid WKT'):
            gm.from_wkt(value)


def test_quantize_then_serialize_rounds_coordinates() -> None:
    assert (
        gm.Point(1.234, 2.345, space=gm.Space(crs=4326)).quantize(1).to_wkt(srid='auto')
        == 'SRID=4326;POINT (1.2 2.3)'
    )


def test_quantize_results_serialize_identically_for_scalar_and_array() -> None:
    geom = gm.LineString(
        [(1.23456, 2.34567), (7.65432, 8.76543)], space=gm.Space(crs=4326)
    )
    array = gm.GeometryArray([
        geom,
        gm.Point(3.14159, 2.71828, space=gm.Space(crs=4326)),  # ruff: ignore[hardcoded-math-constant] — decimal values exercise serialization rounding
    ])
    for precision in (-2, -1, 0, 1, 2, 5, 22, 10**100):
        quantized = geom.quantize(precision)
        quantized_array = array.quantize(precision)
        assert quantized.to_wkt() == quantized_array.to_wkt()[0]
        assert quantized.to_wkb() == quantized_array.to_wkb()[0]


def test_serializer_methods_agree_across_scalar_and_array() -> None:
    geom = gm.LineString([(0, 0, 1), (3, 4, 5)], space=gm.Space(crs=4326))
    array = gm.GeometryArray([geom])
    assert geom.to_wkt() == 'LINESTRING Z (0 0 1, 3 4 5)'
    assert array.to_wkt() == [geom.to_wkt()]
    assert array.to_wkb() == [geom.to_wkb()]
    restored = gm.from_wkb(geom.to_wkb())
    assert isinstance(restored, gm.Geometry)
    assert restored.to_wkt() == geom.to_wkt()
    assert array.to_geojson() == [geom.to_geojson()]


def test_geojson_rejects_integer_coordinates_beyond_float64_exact_range() -> None:
    # 2^53+1 is not exactly representable as binary64 — reject, never round.
    # (Exact integers beyond 2^53, e.g. 2^53+2, are admitted; see
    # test_geojson_numeric_fidelity.py.)
    with pytest.raises(gm.ParseError, match='not exactly representable as f64'):
        gm.from_geojson({'type': 'Point', 'coordinates': [9007199254740993, 0]})


def test_polyline_codec_round_trips_google_vectors() -> None:
    canonical = '_p~iF~ps|U_ulLnnqC_mqNvxq`@'
    line = gm.from_polyline(canonical)
    assert line.to_wkt() == 'LINESTRING (-120.2 38.5, -120.95 40.7, -126.453 43.252)'
    assert line.crs == gm.CRS('OGC:CRS84')
    assert line.geometry_type == 'LineString'
    assert line.to_polyline() == canonical
    assert line.to_polyline() == canonical
    route = gm.LineString([(-120.2, 38.5), (-120.95, 40.7)], space=gm.Space(crs=4326))
    assert gm.equals(
        gm.from_polyline(route.to_polyline(precision=6), precision=6), route
    )
    singleton = gm.from_polyline('_p~iF~ps|U')
    assert singleton.geometry_type == 'Point'
    assert singleton.to_wkt() == 'POINT (-120.2 38.5)'
    assert singleton.crs == gm.CRS('OGC:CRS84')
    assert singleton.to_polyline() == '_p~iF~ps|U'
    half = gm.LineString([(-5e-06, 5e-06), (0, 0)])
    assert list(gm.from_polyline(half.to_polyline()).coords) == [
        (0.0, 1e-05),
        (0.0, 0.0),
    ]
    arrays = gm.from_polyline(['_p~iF~ps|U', canonical])
    assert arrays.geometry_type == ['Point', 'LineString']
    assert arrays.to_polyline() == ['_p~iF~ps|U', canonical]
    masked = gm.from_polyline(['_p~iF~ps|U', None], epoch=2020.0)
    assert masked.is_missing.tolist() == [False, True]
    assert masked.epoch == 2020.0
    assert masked[0].epoch == 2020.0
    framed_route = gm.LineString(
        [(-120.2, 38.5), (-120.95, 40.7)], space=gm.Space(crs=4326, epoch=2020.0)
    )
    restored_route = gm.from_polyline(framed_route.to_polyline(), epoch=2020.0)
    assert restored_route.crs == gm.CRS('OGC:CRS84')
    assert restored_route.epoch == 2020.0
    assert gm.equals(restored_route, framed_route)
    bare_route = gm.from_polyline(framed_route.to_polyline(), crs=None)
    assert bare_route.crs is None
    with pytest.raises(gm.CRSError, match='WGS84'):
        gm.from_polyline(framed_route.to_polyline(), crs=3857)
    assert gm.GeometryArray([framed_route]).to_polyline() == [
        framed_route.to_polyline()
    ]
    assert gm.from_wkt('LINESTRING EMPTY').to_polyline() == ''
    assert gm.from_polyline('').is_empty
    measured = gm.from_wkt('LINESTRING Z (0 0 1, 1 1 2)')
    with pytest.raises(gm.InvalidGeometryError, match='Z/M'):
        measured.to_polyline()
    with pytest.raises(gm.InvalidGeometryError, match='Z/M'):
        gm.from_wkt('LINESTRING M (0 0 1, 1 1 2)').to_polyline()
    assert gm.from_polyline(measured.force_2d().to_polyline()).to_wkt() == (
        'LINESTRING (0 0, 1 1)'
    )
    with pytest.raises(gm.CRSError, match=r'requires WGS84|EPSG:4326'):
        gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=3857)).to_polyline()
    assert gm.Point(0, 0).to_polyline() == '??'
    with pytest.raises(gm.GeometryTypeError, match='requires a LineString or Point'):
        gm.box(0, 0, 1, 1).to_polyline()
    with pytest.raises(gm.GeometryError, match='between 0 and 11'):
        gm.from_wkt('LINESTRING EMPTY').to_polyline(precision=12)
    with pytest.raises(gm.ParseError, match='invalid polyline character'):
        gm.from_polyline('!!!')
    with pytest.raises(gm.ParseError) as poly_ctrl:
        gm.from_polyline('\x01')
    # Python-style escapes (not Rust Debug '\u{1}'); echo the offending input.
    assert str(poly_ctrl.value) == 'invalid polyline character \'\\x01\' in "\\x01"'
    assert r'\u{' not in str(poly_ctrl.value)
    with pytest.raises(gm.ParseError, match='mid-value'):
        gm.from_polyline('_p~iF~ps|')
    with pytest.raises(gm.ParseError, match='between a latitude'):
        gm.from_polyline('_p~iF')
    with pytest.raises(gm.ParseError, match='invalid polyline character') as info:
        gm.from_polyline(['_p~iF~ps|U', '!!!'])
    assert 'array element 1' in ''.join(info.value.__notes__)
    for hostile in ['}~~~~~~~~~~~N?', '____________O?', '}~~~~~~~~~~~F?' * 3]:
        with pytest.raises(gm.ParseError, match=r'overflows|domain'):
            gm.from_polyline(hostile, precision=0)
    with pytest.raises(gm.InvalidGeometryError, match='outside the longitude/latitude'):
        gm.LineString([(181, 0), (0, 0)], space=gm.Space(crs=4326)).to_polyline()
    with pytest.raises(gm.InvalidGeometryError, match='outside the longitude/latitude'):
        gm.LineString([(0, 91), (1, 91)], space=gm.Space(crs=4326)).to_polyline()

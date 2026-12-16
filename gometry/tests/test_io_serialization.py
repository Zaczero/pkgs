"""R14-F I/O and serialization semantics — deterministic regression corpus.

Each case drives the public entry point named by the audit finding.
"""

from __future__ import annotations

import json
import math
import pickle
import struct

import gometry as gm
import numpy as np
import pytest

# ---------------------------------------------------------------------------
# A1 — uniform untrusted ring admission (WKT / WKB)
# ---------------------------------------------------------------------------


def _wkb_polygon_xy(points: list[tuple[float, float]]) -> bytes:
    """Little-endian WKB Polygon with one ring of the given XY vertices."""
    body = struct.pack('<BII', 1, 3, 1) + struct.pack('<I', len(points))
    for x, y in points:
        body += struct.pack('<dd', x, y)
    return body


@pytest.mark.parametrize(
    ('open_pts', 'closed_wkt'),
    [
        # 3 open corners — the path that previously diverged (WKT close / WKB reject).
        (
            [(0.0, 0.0), (1.0, 0.0), (0.0, 1.0)],
            'POLYGON ((0 0, 1 0, 0 1, 0 0))',
        ),
        # 4 open corners (quad).
        (
            [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)],
            'POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))',
        ),
    ],
)
def test_a1_wkt_and_wkb_silently_close_xy_open_rings(
    open_pts: list[tuple[float, float]],
    closed_wkt: str,
) -> None:
    """XY-open rings admit and close identically on WKT and WKB (≥3 corners)."""
    open_wkt = 'POLYGON((' + ', '.join(f'{x} {y}' for x, y in open_pts) + '))'
    wkt = gm.from_wkt(open_wkt)
    assert wkt.to_wkt() == closed_wkt
    assert wkt.is_valid

    wkb = gm.from_wkb(_wkb_polygon_xy(open_pts))
    assert wkb.to_wkt() == closed_wkt
    assert wkb.to_wkt() == wkt.to_wkt()
    assert wkb.is_valid


def test_a1_active_ordinate_unclosed_rings_reject_on_wkt_and_wkb() -> None:
    """XY-closed but Z-open rings reject (no invented closing Z)."""
    with pytest.raises(
        gm.ParseError, match=r'closed on all active ordinates|active ordinate'
    ):
        gm.from_wkt('POLYGON Z ((0 0 1, 1 0 2, 0 1 3, 0 0 9))')

    # WKB Polygon Z (type 1003), 4 verts, Z first!=last
    body = struct.pack('<BII', 1, 1003, 1) + struct.pack('<I', 4)
    for x, y, z in ((0.0, 0.0, 1.0), (1.0, 0.0, 2.0), (0.0, 1.0, 3.0), (0.0, 0.0, 9.0)):
        body += struct.pack('<ddd', x, y, z)
    with pytest.raises(
        gm.ParseError, match=r'closed on all active ordinates|active ordinate'
    ):
        gm.from_wkb(body)


# ---------------------------------------------------------------------------
# A3 — no fabricated Z/M on write of mixed-axis multiparts
# ---------------------------------------------------------------------------


def test_a3_mixed_axis_multilinestring_rejects_at_construction() -> None:
    """Construction rejects mixed axes (same policy as writers; G2 R14-G)."""
    ls2 = gm.LineString([(0, 0), (1, 1)])
    ls3 = gm.LineString([(0, 0, 5), (1, 1, 6)])
    with pytest.raises(gm.InvalidGeometryError, match=r'share one coordinate axes'):
        gm.MultiLineString([ls2, ls3])


# ---------------------------------------------------------------------------
# B1 — Feature serializers share RFC 7946 preparation; epoch contract
# ---------------------------------------------------------------------------


def test_b1_to_feature_rejects_out_of_range_lonlat() -> None:
    with pytest.raises(gm.InvalidGeometryError, match=r'outside the WGS84 domain'):
        gm.Feature(gm.Point(181, 91, space=gm.Space(crs=4326))).to_geojson()


def test_crs_free_geojson_rejects_out_of_domain_scalar() -> None:
    for coordinates in ((181.0, 0.0), (0.0, 91.0)):
        with pytest.raises(gm.InvalidGeometryError, match=r'outside the WGS84 domain'):
            gm.Point(*coordinates).to_geojson()


def test_crs_free_geojson_rejects_out_of_domain_array() -> None:
    with pytest.raises(gm.InvalidGeometryError, match=r'outside the WGS84 domain'):
        gm.GeometryArray([gm.Point(181.0, 0.0)]).to_geojson()


def test_crs_free_geojson_rejects_out_of_domain_feature_writers() -> None:
    point = gm.Point(181.0, 0.0)
    with pytest.raises(gm.InvalidGeometryError, match=r'outside the WGS84 domain'):
        gm.Feature(point).to_geojson()
    with pytest.raises(gm.InvalidGeometryError, match=r'outside the WGS84 domain'):
        gm.Features([point]).to_geojson()


def test_crs_free_geojson_round_trip_declares_crs84() -> None:
    point = gm.Point(21.0, 52.0)
    assert gm.from_geojson(point.to_geojson()).crs == gm.CRS('OGC:CRS84')

    array = gm.GeometryArray([point])
    decoded = gm.from_geojson(array.to_geojson())
    assert isinstance(decoded, gm.GeometryArray)
    assert decoded.crs == gm.CRS('OGC:CRS84')

    feature = gm.Feature(point).__geo_interface__
    assert gm.from_geojson(feature, as_features=True).geometries.crs == gm.CRS(
        'OGC:CRS84'
    )


def test_crs_free_planar_geojson_preserves_stored_edges() -> None:
    crossing = gm.LineString([(170.0, 0.0), (-170.0, 0.0)])
    array = gm.GeometryArray([crossing])
    expected = {'type': 'LineString', 'coordinates': [[170.0, 0.0], [-170.0, 0.0]]}
    assert json.loads(crossing.to_geojson()) == expected
    assert json.loads(array.to_geojson()[0]) == expected
    assert crossing.__geo_interface__ == expected
    assert array.__geo_interface__['features'][0]['geometry'] == expected
    assert gm.Feature(crossing).__geo_interface__['geometry'] == expected
    assert (
        gm.Features([crossing]).__geo_interface__['features'][0]['geometry'] == expected
    )


def test_geojson_preserves_planar_routes_across_nullable_gathered_rows() -> None:
    crossing = gm.LineString([(170.0, 10.0, 10.0), (-170.0, 10.0, 30.0)])
    expected = {
        'type': 'LineString',
        'coordinates': [[170.0, 10.0, 10.0], [-170.0, 10.0, 30.0]],
    }

    assert json.loads(crossing.to_geojson()) == expected
    assert crossing.__geo_interface__ == expected
    assert gm.Feature(crossing).__geo_interface__['geometry'] == expected

    rows = gm.GeometryArray([crossing, None, crossing])[[2, 1, 0, 2]]
    expected_rows = [expected, None, expected, expected]
    assert [
        json.loads(text) if text is not None else None for text in rows.to_geojson()
    ] == (expected_rows)
    assert [
        feature['geometry'] for feature in rows.__geo_interface__['features']
    ] == expected_rows
    assert [
        feature['geometry']
        for feature in gm.Features(rows).__geo_interface__['features']
    ] == expected_rows


def test_geojson_width_summary_counts_stored_coordinates() -> None:
    source = [(-170.0, 10.0)] * 50 + [(170.0, 10.0)]
    geometry = gm.LineString(source)

    encoded = json.loads(geometry.to_geojson())
    assert encoded['type'] == 'LineString'
    assert len(encoded['coordinates']) == len(source)


def test_b1_to_feature_preserves_planar_antimeridian_coordinates() -> None:
    poly = gm.from_wkt(
        'POLYGON((170 0, -170 0, -170 10, 170 10, 170 0))',
        crs=4326,
    )
    feature = gm.Feature(poly).__geo_interface__
    assert feature['geometry']['type'] == 'Polygon'
    assert len(feature['geometry']['coordinates']) == 1


def test_b1_to_feature_omits_epoch_without_a_permission_flag() -> None:
    """Feature serialization omits or gates coordinate epoch metadata."""
    point = gm.Point(0, 0, space=gm.Space(crs=4326, epoch=2020.0))
    feature_text = gm.Feature(point).to_geojson()
    feature = json.loads(feature_text)
    assert 'epoch' not in feature
    assert set(feature) >= {'type', 'geometry', 'properties'}
    decoded = gm.from_geojson(feature_text, as_features=True)
    assert decoded.geometries[0].epoch is None


@pytest.mark.parametrize(
    ('geometry', 'interface_error'),
    [
        pytest.param(gm.Point(1, 2, m=3), TypeError, id='m'),
        pytest.param(
            gm.from_wkt('MULTIPOINT (EMPTY, (0 0))'),
            gm.InvalidGeometryError,
            id='empty-multipart-member',
        ),
    ],
)
def test_to_geojson_and_geo_interface_reject_unrepresentable_states(
    geometry, interface_error
) -> None:
    """Wire and protocol exports both reject lossy representations."""
    with pytest.raises(gm.InvalidGeometryError):
        geometry.to_geojson()
    rows = gm.GeometryArray([None, geometry])
    for value in (geometry, rows, gm.Feature(geometry), gm.Features(rows)):
        with pytest.raises(interface_error):
            _ = value.__geo_interface__


@pytest.mark.parametrize(
    ('kind', 'wkt'),
    [
        ('MultiPoint', 'MULTIPOINT (EMPTY, (0 0))'),
        ('MultiLineString', 'MULTILINESTRING ((0 0,1 1),EMPTY)'),
        ('MultiPolygon', 'MULTIPOLYGON (EMPTY, ((0 0,1 0,0 1,0 0)))'),
    ],
)
def test_empty_member_diagnostic_names_the_unrepresentable_slot(
    kind: str, wkt: str
) -> None:
    direct = gm.from_wkt(wkt)
    for geometry in (direct, gm.GeometryCollection([direct])):
        assert geometry.coordinate_axes == 'XY'
        with pytest.raises(gm.InvalidGeometryError, match=f'empty {kind} member.*WKB'):
            geometry.to_geojson()
        with pytest.raises(gm.InvalidGeometryError, match=f'empty {kind} member.*WKB'):
            _ = geometry.__geo_interface__


def test_geojson_rejects_nonplanar_curve_models() -> None:
    crossing = gm.from_wkt(
        'LINESTRING (170 0, -170 0)',
        space=gm.Space(crs=4326, model='spherical'),
    )
    with pytest.raises(gm.GeometryError, match='compatible geometry models'):
        crossing.to_geojson()
    with pytest.raises(gm.GeometryError, match='compatible geometry models'):
        _ = crossing.__geo_interface__


@pytest.mark.parametrize(
    ('point', 'xyz', 'wire_error'),
    [
        (gm.Point(512, 300, z=2), [512, 300, 2], gm.InvalidGeometryError),
        (
            gm.Point(181, 2, z=3, space=gm.Space(crs=4326)),
            [181, 2, 3],
            gm.InvalidGeometryError,
        ),
        (
            gm.Point(500_000, 5_800_000, z=1, space=gm.Space(crs=32632, epoch=2025)),
            [500_000, 5_800_000, 1],
            gm.CRSError,
        ),
    ],
)
def test_geo_interface_preserves_nested_planar_coordinates(
    point, xyz, wire_error
) -> None:
    shape = gm.GeometryCollection([point])
    rows = gm.GeometryArray([shape, None])[[1, 0, 0]]
    feature = gm.Feature(shape, id='a', properties={'value': 2})
    features = gm.Features(
        rows, ids=[None, 'a', 'b'], properties=[None, {'value': 2}, {}]
    )
    expected = {
        'type': 'GeometryCollection',
        'geometries': [{'type': 'Point', 'coordinates': xyz}],
    }
    assert shape.__geo_interface__ == expected
    assert feature.__geo_interface__ == {
        'type': 'Feature',
        'id': 'a',
        'properties': {'value': 2},
        'geometry': expected,
    }
    assert features.__geo_interface__['features'][1] == feature.__geo_interface__
    for collection in (rows, features):
        mapping = collection.__geo_interface__
        assert set(mapping) == {'type', 'features'}
        assert [f['geometry'] for f in mapping['features']] == [
            None,
            expected,
            expected,
        ]
    for value in (shape, rows, feature, features):
        with pytest.raises(wire_error, match='WGS84'):
            value.to_geojson()


def test_geo_interface_preserves_xyz_winding_without_changing_geojson() -> None:
    shell = [[1, 1, 3], [1, 8, 4], [8, 1, 5], [1, 1, 3]]
    hole = [[2, 2, 6], [3, 2, 7], [2, 3, 8], [2, 2, 6]]
    polygon = gm.Polygon(shell, holes=[hole])
    expected = {'type': 'Polygon', 'coordinates': [shell, hole]}
    assert polygon.__geo_interface__ == expected
    assert gm.Feature(polygon).__geo_interface__['geometry'] == expected
    rows = gm.GeometryArray([polygon])
    for collection in (rows, gm.Features(rows)):
        assert collection.__geo_interface__['features'][0]['geometry'] == expected
    assert json.loads(polygon.to_geojson())['coordinates'] == [shell[::-1], hole[::-1]]


def test_geo_interface_reports_unrepresentable_row_before_properties() -> None:
    rows = gm.GeometryArray([gm.from_wkt('POINT Z EMPTY'), None])[[1, 0]]
    features = gm.Features(rows, properties=[{'bad': b'bytes'}, {}])
    for collection in (rows, features):
        with pytest.raises(gm.InvalidGeometryError, match='empty geometry') as error:
            _ = collection.__geo_interface__
        assert 'while processing array element 1' in error.value.__notes__


def test_geojson_writers_preserve_planar_polar_annulus_axes() -> None:
    longitudes = (0.0, 60.0, 120.0, 180.0, -120.0, -60.0)
    shell = [(longitude, 70.0, 5.0) for longitude in longitudes]
    hole = [(longitude, 80.0, 5.0) for longitude in longitudes]
    annulus = gm.Polygon(shell, holes=[hole], space=gm.Space(crs=4326))
    array = gm.GeometryArray([annulus])
    outputs = [
        annulus.to_geojson(),
        annulus.__geo_interface__,
        array.to_geojson()[0],
        array.__geo_interface__['features'][0]['geometry'],
        gm.Feature(annulus).__geo_interface__['geometry'],
        gm.Features([annulus]).__geo_interface__['features'][0]['geometry'],
    ]

    for output in outputs:
        serialized = json.loads(output) if isinstance(output, str) else output
        geometry = gm.from_geojson(serialized)
        coordinates = np.asarray(geometry.coords, dtype=np.float64).tolist()
        assert geometry.geometry_type in {'Polygon', 'MultiPolygon'}
        assert geometry.coordinate_axes == 'XYZ'
        assert len(coordinates) > 0
        assert all(row[2] == 5.0 for row in coordinates)


# ---------------------------------------------------------------------------
# B2 — GeoJSON default CRS84 matches GeoParquet absent-CRS default
# ---------------------------------------------------------------------------


def test_b2_from_geojson_default_is_crs84() -> None:
    g = gm.from_geojson('{"type":"Point","coordinates":[1.0,2.0]}')
    assert g.crs == gm.CRS('OGC:CRS84')


def test_b2_geojson_and_geoparquet_absent_crs_agree(tmp_path) -> None:
    pytest.importorskip('pyarrow')
    import pyarrow as pa
    import pyarrow.parquet as pq
    from gometry import _geoparquet as gp

    gj = gm.from_geojson('{"type":"Point","coordinates":[1.0,2.0]}')
    assert gj.crs == gm.CRS('OGC:CRS84')

    wkb = gm.Point(1.0, 2.0).to_wkb()
    table = pa.table({'geometry': [wkb]})
    meta = {
        'version': '1.1.0',
        'primary_column': 'geometry',
        'columns': {
            'geometry': {
                'encoding': 'WKB',
                'geometry_types': ['Point'],
                'bbox': [1.0, 2.0, 1.0, 2.0],
            }
        },
    }
    path = tmp_path / 'crs84.parquet'
    pq.write_table(
        table.replace_schema_metadata({b'geo': json.dumps(meta).encode()}),
        path,
    )
    geoms = gp.from_geoparquet(path).geometries
    assert geoms.crs == gm.CRS('OGC:CRS84')
    assert gm.equals(gj, geoms[0])
    assert gm.distance(gj, geoms[0]) == 0.0


# ---------------------------------------------------------------------------
# C1 — GeoArrow rejects {"crs": null}
# ---------------------------------------------------------------------------


def test_geoarrow_rejects_explicit_crs_null() -> None:
    pytest.importorskip('pyarrow')
    import pyarrow as pa

    coords = pa.array(
        [(1.0, 2.0)],
        type=pa.struct([('x', pa.float64()), ('y', pa.float64())]),
    )
    field = pa.field(
        'geometry',
        coords.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': b'{"crs": null}',
        },
    )
    batch = pa.RecordBatch.from_arrays([coords], schema=pa.schema([field]))
    with pytest.raises(gm.ParseError, match=r'crs must not be null'):
        gm.from_arrow(batch)


def test_spherical_edges_on_point_retain_declared_space() -> None:
    """Point-only storage retains its declared model even though it has no edges."""
    pytest.importorskip('pyarrow')
    import pyarrow as pa

    coords = pa.array(
        [(1.0, 2.0)],
        type=pa.struct([('x', pa.float64()), ('y', pa.float64())]),
    )
    field = pa.field(
        'geometry',
        coords.type,
        metadata={
            b'ARROW:extension:name': b'geoarrow.point',
            b'ARROW:extension:metadata': b'{"crs":"OGC:CRS84","edges":"spherical"}',
        },
    )
    batch = pa.RecordBatch.from_arrays([coords], schema=pa.schema([field]))
    geometries = gm.from_arrow(batch).geometries
    assert geometries.to_wkt() == ['POINT (1 2)']
    assert geometries.space.model == 'spherical'


def test_wkt_and_wkb_import_accept_a_complete_space() -> None:
    space = gm.Space(crs=4326, model='spherical')
    text = 'LINESTRING (1 2, 3 4)'
    planar = gm.from_wkt(text)

    from_text = gm.from_wkt(text, space=space)
    from_binary = gm.from_wkb(planar.to_wkb(), space=space)
    from_none_hints = gm.from_wkb(
        planar.to_wkb(), space=space, crs=None, epoch=None, model=None
    )
    assert from_text.space == space
    assert from_binary.space == space
    assert from_none_hints.space == space
    assert from_text == from_binary
    assert list(from_text.coords) == [(1.0, 2.0), (3.0, 4.0)]
    batch = gm.from_wkt([text, None], space=space)
    assert batch.space == space
    assert batch.is_missing.tolist() == [False, True]

    with pytest.raises(TypeError, match='space cannot be combined'):
        gm.from_wkt(text, space=space, model='spherical')


def test_geojson_import_accepts_only_planar_complete_space() -> None:
    text = '{"type":"Point","coordinates":[1,2]}'
    space = gm.Space(crs=4326)
    geometry = gm.from_geojson(text, space=space)
    assert geometry.space == space
    assert gm.from_geojson(text, space=space, crs=None, epoch=None).space == space

    with pytest.raises(TypeError, match='GeoJSON coordinates use Planar edges'):
        gm.from_geojson(text, space=gm.Space(crs=4326, model='spherical'))


def test_polyline_import_retains_explicit_curve_model() -> None:
    text = '_p~iF~ps|U_ulLnnqC_mqNvxq`@'
    space = gm.Space(crs=4326, model='chart')
    geometry = gm.from_polyline(text, space=space)
    assert (
        gm.from_polyline(text, space=space, crs=None, epoch=None, model=None).space
        == space
    )
    planar = gm.from_polyline(text)

    assert geometry.space == space
    assert list(geometry.coords) == list(planar.coords)


# ---------------------------------------------------------------------------
# C3 — 3D GeoParquet writes 6D bbox
# ---------------------------------------------------------------------------


def test_geoparquet_3d_bbox_is_six_numbers(tmp_path) -> None:
    pytest.importorskip('pyarrow')
    import pyarrow.parquet as pq
    from gometry import _geoparquet as gp

    arr = gm.GeometryArray([gm.Point(1, 2, z=3), gm.Point(4, 5, z=6)])
    path = tmp_path / 'z.parquet'
    gp.to_geoparquet(arr, path)
    geo = json.loads(pq.read_metadata(path).metadata[b'geo'])
    bbox = geo['columns']['geometry']['bbox']
    assert len(bbox) == 6
    assert bbox == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]


# ---------------------------------------------------------------------------
# C4 — dishonest geometry_types does not silent-misdecode
# ---------------------------------------------------------------------------


def test_dishonest_geometry_types_superset_rejected(tmp_path) -> None:
    pytest.importorskip('pyarrow')
    import pyarrow as pa
    import pyarrow.parquet as pq
    from gometry import _geoparquet as gp

    wkb_point = gm.Point(1.0, 2.0).to_wkb()
    wkb_line = gm.from_wkt('LINESTRING(0 0, 1 1)').to_wkb()
    table = pa.table({'geometry': [wkb_point, wkb_line]})
    meta = {
        'version': '1.1.0',
        'primary_column': 'geometry',
        'columns': {
            'geometry': {
                'encoding': 'WKB',
                # Lies: column also holds LineString
                'geometry_types': ['Point'],
                'crs': None,
                'bbox': [0.0, 0.0, 1.0, 2.0],
            }
        },
    }
    path = tmp_path / 'lie.parquet'
    pq.write_table(
        table.replace_schema_metadata({b'geo': json.dumps(meta).encode()}),
        path,
    )
    with pytest.raises(gm.ParseError, match=r'geometry_types|do not cover'):
        gp.from_geoparquet(path)


# ---------------------------------------------------------------------------
# D1 — srid='auto' without EPSG SRID raises
# ---------------------------------------------------------------------------


def test_auto_srid_crs_free_raises() -> None:
    with pytest.raises(gm.CRSError, match=r"srid='auto'|CRS-free"):
        gm.Point(1, 2).to_wkb(srid='auto')
    with pytest.raises(gm.CRSError, match=r"srid='auto'|CRS-free"):
        gm.Point(1, 2).to_wkt(srid='auto')


def test_auto_srid_epsg_still_embeds() -> None:
    wkb = gm.Point(1, 2, space=gm.Space(crs=4326)).to_wkb(srid='auto')
    assert int.from_bytes(wkb[1:5], 'little') & 0x2000_0000
    assert gm.from_wkb(wkb).crs == gm.CRS('EPSG:4326')


def test_explicit_srid_labels_the_wire_without_crs_discovery() -> None:
    point = gm.Point(1, 2)
    payload = point.to_wkb(srid=999999)
    assert payload[5:9] == (999999).to_bytes(4, 'little')
    assert point.to_wkt(srid=0).startswith('SRID=0;')

    with pytest.raises(TypeError, match='srid must be an integer'):
        point.to_wkb(srid=True)
    with pytest.raises(OverflowError, match='unsigned 32-bit range'):
        point.to_wkt(srid=1 << 32)


# ---------------------------------------------------------------------------
# D2 — polygons with holes + missing stay packed
# ---------------------------------------------------------------------------


def test_hole_polygons_with_missing_stay_packed() -> None:
    shell = [(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)]
    hole = [(1, 1), (2, 1), (2, 2), (1, 2), (1, 1)]
    poly = gm.Polygon(shell, [hole])
    g = json.loads(poly.to_geojson())
    fc = {
        'type': 'FeatureCollection',
        'features': [
            {'type': 'Feature', 'geometry': g, 'properties': {}},
            {'type': 'Feature', 'geometry': None, 'properties': {}},
            {'type': 'Feature', 'geometry': g, 'properties': {}},
        ],
    }
    arr = gm.from_geojson(fc).geometries
    # Packed polygon payload with both CSR levels.
    callable_, args = arr.__reduce__()
    assert callable_.__name__ == '_unpickle_packed_array_v2'
    assert len(args[4]) == 2
    assert arr.to_wkt()[1] is None
    assert arr.is_missing.tolist() == [False, True, False]


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('codec', ['wkb', 'wkt', 'geojson'])
def test_coordinate_serializers_reject_full_without_reclassifying_the_value(
    model: str, codec: str
) -> None:
    space = gm.Space(crs=4326, model=model)
    full = gm.Polygon.full(space=space)
    for value in (full, gm.GeometryArray([full]), gm.GeometryCollection([full])):
        with pytest.raises(gm.GeometryError, match='coordinate-free Full') as error:
            getattr(value, f'to_{codec}')()
        assert not isinstance(error.value, gm.InvalidGeometryError)
        assert not isinstance(error.value, gm.ParseError)
    assert not full.is_empty
    assert pickle.loads(pickle.dumps(full)) == full


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_geo_interface_rejects_full_as_unencodable_not_invalid(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    full = gm.Polygon.full(space=space)
    values = gm.GeometryArray([None, full], space=space)
    for export in (
        lambda: full.__geo_interface__,
        lambda: gm.Feature(full).__geo_interface__,
        lambda: gm.Features(values).__geo_interface__,
        lambda: values.__geo_interface__,
    ):
        with pytest.raises(gm.GeometryError, match='coordinate-free Full') as error:
            export()
        assert not isinstance(error.value, gm.InvalidGeometryError)


def test_geojson_array_full_admission_respects_selection_and_missing_rows() -> None:
    space = gm.Space(crs=4326, model='spherical')
    full = gm.Polygon.full(space=space)
    point = gm.Point(1, 2, space=space)
    values = gm.GeometryArray([full, None, full], space=space)
    nested = gm.GeometryArray([point, gm.GeometryCollection([full])], space=space)
    for selected in (values[[2, 0]], nested):
        with pytest.raises(gm.GeometryError, match='coordinate-free Full'):
            selected.to_geojson()
    hidden = values._with_missing([True, True, True])
    for collection in (hidden, gm.Features(hidden)):
        with pytest.raises(gm.GeometryError, match='compatible geometry models'):
            _ = collection.__geo_interface__
    with pytest.raises(gm.GeometryError, match='compatible geometry models') as error:
        hidden.to_geojson()
    assert not isinstance(error.value, gm.InvalidGeometryError)
    lines = gm.GeometryArray([
        gm.LineString([(0, 0), (1, 1)], space=space),
        gm.LineString([(2, 2), (3, 3)], space=space),
    ])
    for ordinary in (gm.GeometryArray([point], space=space), lines[::-1]):
        with pytest.raises(
            gm.GeometryError, match='compatible geometry models'
        ) as error:
            ordinary.to_geojson()
        assert not isinstance(error.value, gm.InvalidGeometryError)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_full_remains_inspectable_without_a_coordinate_encoding(model: str) -> None:
    full = gm.Polygon.full(space=gm.Space(crs=4326, model=model))
    assert str(full) == 'POLYGON FULL'
    assert format(full, '') == str(full)
    assert format(full, '.3f') == str(full)
    assert 'FULL' in repr(full)
    assert model in repr(full)
    assert 'FULL' in repr(gm.GeometryCollection([full]))
    assert bool(full)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('encoding', ['auto', 'wkb'])
def test_arrow_rejects_coordinate_free_full(model: str, encoding: str) -> None:
    pytest.importorskip('pyarrow')
    full = gm.Polygon.full(space=gm.Space(crs=4326, model=model))
    for value in (full, gm.GeometryArray([full])):
        with pytest.raises(gm.GeometryError, match='coordinate-free Full') as error:
            value.to_arrow(encoding=encoding)
        assert not isinstance(error.value, gm.InvalidGeometryError)
        assert not isinstance(error.value, gm.ParseError)


# ---------------------------------------------------------------------------
# D4 — from_polyline accepts CRS84 family
# ---------------------------------------------------------------------------


def test_from_polyline_accepts_crs84() -> None:
    encoded = gm.LineString([(1, 2), (3, 4)], space=gm.Space(crs=4326)).to_polyline()
    decoded = gm.from_polyline(encoded, crs='OGC:CRS84')
    assert decoded.crs == gm.CRS('OGC:CRS84')
    assert decoded.to_wkt() == 'LINESTRING (1 2, 3 4)'


@pytest.mark.parametrize(
    ('latitude', 'expected'),
    [
        pytest.param(math.nextafter(0.5, -math.inf), '??', id='positive-below'),
        pytest.param(0.5, 'A?', id='positive-half'),
        pytest.param(math.nextafter(0.5, math.inf), 'A?', id='positive-above'),
        pytest.param(math.nextafter(-0.5, -math.inf), '@?', id='negative-below'),
        pytest.param(-0.5, '??', id='negative-half'),
        pytest.param(math.nextafter(-0.5, math.inf), '??', id='negative-above'),
    ],
)
def test_polyline_rounding_matches_javascript_at_adjacent_half_values(
    latitude: float, expected: str
) -> None:
    assert gm.Point(0.0, latitude).to_polyline(precision=0) == expected


# ---------------------------------------------------------------------------
# Coordinate keyword predicates drain one-shot iterables once
# ---------------------------------------------------------------------------


def test_coordinate_predicates_drain_one_shot_iterators_once() -> None:
    poly = gm.from_wkt('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')
    result = gm.contains(poly, x=iter([0.5, 2.0]), y=iter([0.5, 2.0]))
    assert np.asarray(result).tolist() == [True, False]
    result_i = gm.intersects(poly, x=iter([0.5, 2.0]), y=iter([0.5, 2.0]))
    assert np.asarray(result_i).tolist() == [True, False]

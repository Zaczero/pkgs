"""Polars binary-Series storage and explicit conversion interop."""

from __future__ import annotations

import gometry as gm
import pytest
from gometry._polars import from_polars, to_polars

from tests._support import canon

pl = pytest.importorskip(
    'polars',
    reason=(
        'Polars integration is installed only on standard CPython cells; '
        'polars-runtime-32 has no CPython 3.14t wheel'
    ),
)


@pytest.fixture
def points() -> gm.GeometryArray:
    return gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        gm.box(0, 0, 1, 1, space=gm.Space(crs=4326)),
        gm.Point(2, 3, space=gm.Space(crs=4326)),
    ])


def test_to_polars_wkb(points: gm.GeometryArray) -> None:
    series = points.to_polars()
    assert series.dtype == pl.Binary
    assert len(series) == 3
    restored = from_polars(series)
    assert canon(restored) == canon(points)
    assert restored.crs == points.crs


def test_to_polars_validates_the_emitted_srid_in_a_supplied_namespace(
    points: gm.GeometryArray,
) -> None:
    series = points.to_polars(srids={4326: 4326})
    assert from_polars(series).crs == points.crs
    with pytest.raises(gm.CRSMismatchError, match='output SRID'):
        points.to_polars(srids={4326: 3857})
    with pytest.raises(gm.CRSError, match='supplied srids namespace'):
        points.to_polars(srids={4327: 4326})


def test_format_readers_normalize_nullable_polars_columns() -> None:
    point = gm.Point(1, 2, space=gm.Space(crs=4326))
    wkts = pl.Series('wkt', ['POINT (1 2)', None], dtype=pl.String)
    wkbs = pl.Series('wkb', [point.to_wkb(), None], dtype=pl.Binary)
    geojson = pl.Series(
        'geojson',
        ['{"type":"Point","coordinates":[1,2]}', None],
        dtype=pl.String,
    )
    polylines = pl.Series('polyline', [point.to_polyline(), None], dtype=pl.String)

    assert gm.from_wkt(wkts).to_wkt() == ['POINT (1 2)', None]
    assert gm.from_wkb(wkbs).to_wkt() == ['POINT (1 2)', None]
    assert gm.from_geojson(geojson).to_wkt() == ['POINT (1 2)', None]
    assert gm.from_polyline(polylines).to_wkt() == ['POINT (1 2)', None]


def test_to_polars_omits_coordinate_epoch_without_a_permission_flag(
    points: gm.GeometryArray,
) -> None:
    epoch_points = points.with_space(points.space.__replace__(epoch=2020.0))
    restored = from_polars(epoch_points.to_polars())
    assert canon(restored) == canon(points)
    assert restored.crs == points.crs
    assert restored.epoch is None


def test_crs84_encodes_via_wire_alias_and_other_crs_omits_srid() -> None:
    points = gm.GeometryArray(
        [gm.Point(1, 2, space=gm.Space(crs='OGC:CRS84'))],
        space=gm.Space(crs='OGC:CRS84'),
    )
    series = to_polars(points)
    decoded = from_polars(series)
    assert decoded.crs == gm.CRS('EPSG:4326')
    assert canon(decoded) == canon(
        gm.GeometryArray(
            [gm.Point(1, 2, space=gm.Space(crs=4326))], space=gm.Space(crs=4326)
        )
    )
    # Explicit alias restore at decode.
    restored = from_polars(series, crs='OGC:CRS84')
    assert restored.crs == gm.CRS('OGC:CRS84')
    assert canon(restored) == canon(points)

    custom_pts = gm.GeometryArray(
        [gm.Point(1, 2, z=3, m=4, space=gm.Space(crs='ESRI:102001')), None],
        space=gm.Space(crs='ESRI:102001'),
    )
    series = to_polars(custom_pts)
    assert series.to_list() == custom_pts.to_wkb()
    unframed = from_polars(series)
    assert unframed.crs is None
    back = from_polars(series, space=custom_pts.space)
    assert back.to_wkt() == custom_pts.to_wkt()
    assert back.crs == custom_pts.crs
    assert back.to_wkt() == ['POINT ZM (1 2 3 4)', None]
    with pytest.raises(gm.CRSError):
        custom_pts.to_wkb(srid='auto')


def test_to_polars_rejects_unencodable_full_region() -> None:
    space = gm.Space(crs=4326, model='spherical')
    values = gm.GeometryArray([gm.Polygon.full(space=space)], space=space)
    with pytest.raises(gm.GeometryError):
        values.to_polars()


def test_from_polars_forwards_source_srids_and_ring_convention() -> None:
    namespace = {99_991: 4326}
    encoded = gm.Point(1, 2, space=gm.Space(crs=4326)).to_wkb(
        srid=99_991, srids=namespace
    )
    series = pl.Series('geometry', [encoded], dtype=pl.Binary)

    restored = from_polars(series, srids=namespace)
    assert restored.crs == gm.CRS(4326)

    geography = from_polars(series, srids=namespace, convention='postgis_geography')
    assert geography.space.model == 'spherical'
    assert geography[0].coordinate_axes == 'XY'


def test_from_polars_applies_a_complete_space_without_separate_frame_hints() -> None:
    space = gm.Space(crs=4326, model='spherical')
    series = gm.GeometryArray([gm.Point(1, 2, space=space)], space=space).to_polars()

    restored = from_polars(series, space=space)

    assert restored.space == space
    with pytest.raises(TypeError, match='cannot be combined'):
        from_polars(series, space=space, crs=4326)


def test_missing_rows_round_trip_as_polars_nulls() -> None:
    values = gm.GeometryArray([gm.Point(0, 0), None, gm.Point(2, 3)])
    series = values.to_polars()
    assert series.null_count() == 1

    restored = gm.from_polars(series)
    assert restored.to_wkt() == values.to_wkt()
    assert restored.is_missing.tolist() == [False, True, False]


def test_feature_frame_preserves_empty_geometry_name() -> None:
    point = gm.Point(1, 2, space=gm.Space(crs=4326))
    features = gm.Features.from_columns([point], columns={'column_0': ['label']})
    frame = features.to_polars(geometry='')
    assert frame.columns == ['', 'column_0']
    assert gm.from_polars(frame[''])[0] == point
    assert frame['column_0'].to_list() == ['label']


def test_from_polars_rejects_non_binary_series() -> None:
    with pytest.raises((TypeError, ValueError), match=r'WKB|bytes|binary'):
        gm.from_polars(pl.Series('geometry', [1, 2, 3]))

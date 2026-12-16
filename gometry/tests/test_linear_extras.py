"""W5 linear & shape extras — line_interpolate, interpolate_m,
is_convex, extremes.
"""

import math

import gometry as gm
import numpy as np
import pytest


def test_line_interpolate_counts_distances_and_index_reuse() -> None:
    line = gm.LineString([(0, 0), (10, 0)], z=[0, 10], m=[10, 20])
    sampled = line.line_interpolate(count=3)
    assert [(p.x, p.z, p.m) for p in sampled] == [
        (0.0, 0.0, 10.0),
        (5.0, 5.0, 15.0),
        (10.0, 10.0, 20.0),
    ]
    assert [p.x for p in line.line_interpolate(count=1)] == [0.0]
    assert [p.x for p in line.line_interpolate([2.5, 99.0])] == [2.5, 10.0]
    points = line.line_interpolate([0.25, 0.75], normalized=True)
    assert [p.x for p in points] == [2.5, 7.5]
    assert line.line_interpolate(at=2.5).x == 2.5
    geographic = gm.LineString([(0, 0), (1, 0)], space=gm.Space(crs=4326))
    metre_points = geographic.line_interpolate([55000.0])
    assert metre_points.crs == gm.CRS('EPSG:4326')
    assert metre_points[0].x == pytest.approx(0.494, abs=0.01)
    rows = gm.GeometryArray([line, gm.LineString([(0, 0), (4, 0)])])
    assert [point.x for point in rows.line_interpolate(at=[2.5, 1.0])] == [2.5, 1.0]
    per_row = rows.line_interpolate(count=2)
    assert isinstance(per_row, gm.ListArray)
    assert [[p.x for p in part] for part in per_row] == [[0.0, 10.0], [0.0, 4.0]]
    varied = rows.line_interpolate(count=[2, 3])
    assert [[p.x for p in part] for part in varied] == [
        [0.0, 10.0],
        [0.0, 2.0, 4.0],
    ]
    assert [(p.z, p.m) for p in per_row[0]] == [(0.0, 10.0), (10.0, 20.0)]
    geographic_rows = gm.GeometryArray([geographic, geographic])
    geographic_groups = geographic_rows.line_interpolate(count=2)
    assert isinstance(geographic_groups, gm.ListArray)
    assert geographic_groups[0][0].x == pytest.approx(0.0)
    assert geographic_groups[0][1].x == pytest.approx(1.0, abs=0.01)
    mixed_missing = gm.GeometryArray([line, None, gm.LineString([(0, 0), (4, 0)])])
    missing_groups = mixed_missing.line_interpolate(count=2)
    assert [[p.x for p in missing_groups[row]] for row in (0, 2)] == [
        [0.0, 10.0],
        [0.0, 4.0],
    ]
    assert missing_groups[1] is None
    with pytest.raises(gm.GeometryError, match='exactly one'):
        line.line_interpolate()
    with pytest.raises(gm.GeometryError, match='exactly one'):
        line.line_interpolate([1.0], count=2)
    with pytest.raises(gm.GeometryError, match='count must be >= 1, got 0'):
        line.line_interpolate(count=0)
    with pytest.raises(gm.GeometryError, match='normalized applies to at'):
        line.line_interpolate(count=2, normalized=True)
    with pytest.raises(TypeError, match='LineString'):
        gm.box(0, 0, 1, 1).line_interpolate(count=2)


def test_line_interpolate_count_above_advisory_hint_keeps_exact_output_length() -> None:
    line = gm.LineString([(0, 0), (10, 0)])
    samples = line.line_interpolate(count=4097)
    assert len(samples) == 4097
    assert (samples[0].x, samples[-1].x) == (0.0, 10.0)

    packed = gm.GeometryArray([line]).line_interpolate(count=4097)
    assert len(packed) == 1
    assert len(packed[0]) == 4097
    assert (packed[0][0].x, packed[0][-1].x) == (0.0, 10.0)


def test_interpolate_m_runs_continuously_across_parts() -> None:
    line = gm.LineString([(0, 0), (10, 0)], z=[7, 8])
    measured = line.interpolate_m(0, 100)
    assert measured.to_wkt() == 'LINESTRING ZM (0 0 7 0, 10 0 8 100)'
    multi = gm.from_wkt('MULTILINESTRING ((0 0, 10 0), (20 0, 30 0))')
    measured_multi = multi.interpolate_m(10, 70)
    assert (
        measured_multi.to_wkt()
        == 'MULTILINESTRING M ((0 0 10, 10 0 40), (20 0 40, 30 0 70))'
    )
    assert measured.line_substring(25, 75, basis='m').to_wkt().startswith('LINESTRING')
    with pytest.raises(gm.InvalidGeometryError, match='overwrite=True'):
        measured.interpolate_m(0, 1)
    assert (
        measured.interpolate_m(0, 1, overwrite=True).to_wkt()
        == 'LINESTRING ZM (0 0 7 0, 10 0 8 1)'
    )
    with pytest.raises(gm.GeometryError, match='end_m >= start_m'):
        line.interpolate_m(5, 1)
    with pytest.raises(TypeError, match='LineString'):
        gm.box(0, 0, 1, 1).interpolate_m(0, 1)
    array = gm.GeometryArray([line]).interpolate_m(0, 100)
    assert gm.equals(array[0], measured)
    assert gm.equals(line.interpolate_m(0, 100), measured)


def test_distance_linear_referencing_keeps_zero_length_endpoint_vertices() -> None:
    line = gm.from_wkt('LINESTRING ZM (0 0 0 0, 0 0 10 1, 1 0 20 2, 1 0 30 3)')
    expected = 'LINESTRING ZM (0 0 0 0, 0 0 10 1, 1 0 20 2, 1 0 30 3)'

    assert line.line_interpolate(0.0).to_wkt() == 'POINT ZM (0 0 0 0)'
    assert line.line_interpolate(1.0).to_wkt() == 'POINT ZM (1 0 30 3)'
    assert line.line_substring(0.0, 1.0, normalized=True).to_wkt() == expected

    lines = gm.GeometryArray([line])
    assert lines.line_interpolate(0.0)[0].to_wkt() == 'POINT ZM (0 0 0 0)'
    assert lines.line_interpolate(1.0)[0].to_wkt() == 'POINT ZM (1 0 30 3)'
    assert lines.line_substring(0.0, 1.0, normalized=True)[0].to_wkt() == expected


def test_distance_substring_keeps_an_interior_zero_length_vertex_run() -> None:
    line = gm.from_wkt('LINESTRING ZM (0 0 0 0, 0.5 0 5 1, 0.5 0 10 2, 1 0 15 3)')

    assert line.line_substring(0.25, 0.75, normalized=True).to_wkt() == (
        'LINESTRING ZM (0.25 0 2.5 0.5, 0.5 0 5 1, 0.5 0 10 2, 0.75 0 12.5 2.5)'
    )
    assert line.line_interpolate(0.5, normalized=True).to_wkt() == (
        'POINT ZM (0.5 0 5 1)'
    )


def test_zero_total_normalized_linear_referencing_uses_stored_endpoints() -> None:
    line = gm.from_wkt('LINESTRING ZM (0 0 0 0, 0 0 5 1, 0 0 10 2)')

    assert line.line_interpolate(0.0, normalized=True).to_wkt() == (
        'POINT ZM (0 0 0 0)'
    )
    assert line.line_interpolate(1.0, normalized=True).to_wkt() == (
        'POINT ZM (0 0 10 2)'
    )
    assert line.line_substring(0.0, 1.0, normalized=True).to_wkt() == (
        'LINESTRING ZM (0 0 0 0, 0 0 5 1, 0 0 10 2)'
    )
    assert line.line_substring(1.0, 2.0, normalized=True).to_wkt() == (
        'POINT ZM (0 0 10 2)'
    )
    assert line.line_substring(-2.0, -1.0, normalized=True).to_wkt() == (
        'POINT ZM (0 0 0 0)'
    )
    with pytest.raises(gm.GeometryError, match='start <= end'):
        line.line_substring(1.0, 0.0, normalized=True)


def test_m_substring_keeps_zero_xy_vertices_in_scalar_and_array_routes() -> None:
    line = gm.from_wkt('LINESTRING ZM (0 0 0 0, 0 0 0 1, 1 0 1 2)')
    expected = 'LINESTRING ZM (0 0 0 0.25, 0 0 0 1, 0.5 0 0.5 1.5)'

    assert line.line_substring(0.25, 1.5, basis='m').to_wkt() == expected
    assert (
        gm.GeometryArray([line]).line_substring(0.25, 1.5, basis='m')[0].to_wkt()
        == expected
    )


def test_m_locate_keeps_first_wins_for_zero_xy_projection_ties() -> None:
    line = gm.from_wkt('LINESTRING ZM (0 0 0 0, 0 0 0 1, 1 0 1 2)')

    assert line.line_locate(gm.Point(0, 0), basis='m') == 0.0
    assert gm.GeometryArray([line]).line_locate(gm.Point(0, 0), basis='m')[0] == 0.0


def test_split_keeps_zero_xy_vertices_with_distinct_active_ordinates() -> None:
    line = gm.from_wkt('LINESTRING ZM (0 0 0 0, 0 0 0 1, 1 0 1 2)')
    expected = [
        'LINESTRING ZM (0 0 0 0, 0 0 0 1, 0.5 0 0.5 1.5)',
        'LINESTRING ZM (0.5 0 0.5 1.5, 1 0 1 2)',
    ]

    assert gm.split(line, gm.Point(0.5, 0)).to_wkt() == expected
    groups = gm.split(gm.GeometryArray([line]), gm.Point(0.5, 0))
    assert groups.offsets.tolist() == [0, 2]
    assert groups[0].to_wkt() == expected


def test_shapely_linear_interpolation_agrees_on_zero_length_z_endpoints() -> None:
    shapely = pytest.importorskip('shapely')
    reference = shapely.from_wkt('LINESTRING Z (0 0 0, 0 0 10, 1 0 20, 1 0 30)')
    line = gm.from_wkt('LINESTRING Z (0 0 0, 0 0 10, 1 0 20, 1 0 30)')

    for distance in (0.0, 1.0):
        expected = shapely.line_interpolate_point(reference, distance, normalized=True)
        actual = line.line_interpolate(distance, normalized=True)
        assert actual.z == expected.z


def test_is_convex_polygon_matrix() -> None:
    assert gm.box(0, 0, 1, 1).is_convex
    assert gm.Polygon([(0, 0), (0, 1), (1, 1), (1, 0), (0, 0)]).is_convex
    assert gm.Polygon([(0, 0), (1, 0), (2, 0), (2, 2), (0, 2), (0, 0)]).is_convex
    assert not gm.Polygon([(0, 0), (2, 0), (1, 0.5), (2, 2), (0, 2), (0, 0)]).is_convex
    holed = gm.Polygon(
        [(0, 0), (3, 0), (3, 3), (0, 3), (0, 0)],
        holes=[[(1, 1), (2, 1), (2, 2), (1, 2), (1, 1)]],
    )
    assert not holed.is_convex
    assert gm.from_wkt('POLYGON EMPTY').is_convex
    assert gm.Polygon([
        (0, 0),
        (1, 0),
        (1, 0),
        (1, 1),
        (1, 1),
        (0, 1),
        (0, 1),
        (0, 0),
    ]).is_convex
    assert gm.from_wkt('POLYGON ((0 0, 1 0, 1 1, 0 1, 0 1, 0 0))').is_convex
    pts = [
        (math.cos(2 * math.pi * i / 5), math.sin(2 * math.pi * i / 5)) for i in range(5)
    ]
    star = gm.Polygon([pts[i] for i in (0, 2, 4, 1, 3, 0)])
    assert not star.is_convex
    assert not gm.from_wkt('MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)))').is_convex
    assert not gm.Point(5, 5).is_convex
    assert gm.box(0, 0, 1, 1).is_convex
    np.testing.assert_array_equal(
        gm.GeometryArray([gm.box(0, 0, 1, 1), holed, gm.Point(5, 5)]).is_convex,
        [True, False, False],
    )


def test_is_convex_missing_rows_skip_nan_placeholders() -> None:
    convex = gm.box(0, 0, 1, 1)
    np.testing.assert_array_equal(
        gm.GeometryArray([convex, None, convex]).is_convex,
        [True, False, True],
    )

    points = gm.GeometryArray([gm.Point(0, 0), None, gm.Point(1, 1)])
    np.testing.assert_array_equal(points.is_convex, [False, False, False])
    lines = gm.GeometryArray([
        gm.LineString([(0, 0), (1, 1)]),
        None,
        gm.LineString([(2, 2), (3, 3)]),
    ])
    np.testing.assert_array_equal(lines.is_convex, [False, False, False])

    empty = gm.from_wkt('POLYGON EMPTY')
    mixed = gm.GeometryArray([convex, None, empty, gm.Point(5, 5)])
    np.testing.assert_array_equal(mixed.is_convex, [True, False, True, False])


def test_extremes_picks_first_tied_vertex_and_carries_zm() -> None:
    geom = gm.MultiPoint([(0, 1), (2, 3), (0, 3), (2, 1)])
    extremes = geom.extremes()
    assert isinstance(extremes, gm.Extremes)
    west, south, east, north = extremes
    assert (west.x, west.y) == (0.0, 1.0)
    assert (south.x, south.y) == (0.0, 1.0)
    assert (east.x, east.y) == (2.0, 3.0)
    assert (north.x, north.y) == (2.0, 3.0)
    lifted = gm.LineString(
        [(0, 0), (1, 1)], z=[5, 6], space=gm.Space(crs=3857)
    ).extremes()
    assert lifted.west.z == 5.0 and lifted.west.crs == gm.CRS('EPSG:3857')
    # An empty geometry has no extremes: `None`, like `bounds`.
    assert gm.from_wkt('POINT EMPTY').extremes() is None
    rows = gm.GeometryArray([gm.Point(1, 2), gm.box(0, 0, 5, 5)]).extremes()
    assert isinstance(rows, gm.Extremes)
    west, south, east, north = rows
    assert all(isinstance(column, gm.GeometryArray) for column in rows)
    assert north[1].y == 5.0 and west[0].x == 1.0
    assert gm.Point(1, 2).extremes().west.x == 1.0
    degraded = gm.GeometryArray([
        gm.Point(1, 2),
        gm.from_wkt('POINT EMPTY'),
        None,
    ]).extremes()
    assert degraded.east[1].is_empty
    assert all(column[2] is None for column in degraded)
    assert degraded.south[0].y == 2.0


def test_cross_track_distance_signs_and_gates() -> None:
    start, end = (
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        gm.Point(1, 0, space=gm.Space(crs=4326)),
    )
    left = gm.cross_track_distance(
        gm.Point(0.5, 0.1, space=gm.Space(crs=4326)), start, end
    )
    assert left == pytest.approx(11120, rel=0.01)
    assert gm.cross_track_distance(
        gm.Point(0.5, -0.1, space=gm.Space(crs=4326)), start, end
    ) == pytest.approx(-left, rel=1e-09)
    assert gm.cross_track_distance(
        gm.Point(0.5, 0.1, space=gm.Space(crs=4326)), end, start
    ) == pytest.approx(-left, rel=1e-09)
    assert (
        gm.cross_track_distance(gm.Point(0.5, 0, space=gm.Space(crs=4326)), start, end)
        == 0.0
    )
    with pytest.raises(gm.InvalidGeometryError, match='geographic measuring surface'):
        gm.cross_track_distance(gm.Point(0.5, 0.1), gm.Point(0, 0), gm.Point(1, 0))
    with pytest.raises(gm.InvalidGeometryError, match='unique great circle'):
        gm.cross_track_distance(
            gm.Point(0.5, 0.1, space=gm.Space(crs=4326)), start, start
        )
    with pytest.raises(gm.CRSMismatchError):
        gm.cross_track_distance(
            gm.Point(0.5, 0.1, space=gm.Space(crs=4326)), gm.Point(0, 0), end
        )


def test_cross_track_selected_surface_extended_circle_and_missing_rows() -> None:
    space = gm.Space(crs=4326)
    start = gm.Point(0, 0, space=space)
    end = gm.Point(1, 0, space=space)
    north = gm.Point(90, 30, z=7, space=space)
    south = gm.Point(90, -30, z=9, space=space)
    rows = gm.GeometryArray([north, None, south])

    # Meridional WGS 84 arc (Geod inverse), not a mean-radius latitude arc.
    wgs84 = 3_320_113.397940383
    result = gm.cross_track_distance(rows, start, end)
    assert result[0] == pytest.approx(wgs84, abs=1e-6)
    assert math.isnan(result[1])
    assert result[2] == pytest.approx(-wgs84, abs=1e-6)
    # The foot is 90° east, outside the short defining arc; its Z is irrelevant.
    for radius in (1.0, 2.0):
        spherical = gm.cross_track_distance(rows, start, end, metric=gm.Sphere(radius))
        assert spherical[0] == pytest.approx(radius * math.pi / 6, abs=1e-12)
        assert math.isnan(spherical[1])
        assert spherical[2] == pytest.approx(-radius * math.pi / 6, abs=1e-12)
        assert gm.cross_track_distance(
            north, end, start, metric=gm.Sphere(radius)
        ) == pytest.approx(-radius * math.pi / 6, abs=1e-12)


def test_rhumb_trio_matches_rhumbsolve_oracles() -> None:
    jfk = gm.Point(-73.8, 40.6, space=gm.Space(crs=4326))
    lhr = gm.Point(-0.5, 51.6, space=gm.Space(crs=4326))
    assert gm.distance(jfk, lhr, path='rhumb') == pytest.approx(
        5771083.383328027, abs=0.0001
    )
    assert gm.bearing(jfk, lhr, path='rhumb') == pytest.approx(
        77.768389710256, abs=1e-09
    )
    jfk_exact = gm.Point(-73.778888888889, 40.639722222222, space=gm.Space(crs=4326))
    sin = gm.Point(103.989444444444, 1.359166666667, space=gm.Space(crs=4326))
    assert gm.distance(jfk_exact, sin, path='rhumb') == pytest.approx(
        18523563.04237743, abs=0.001
    )
    assert gm.bearing(jfk_exact, sin, path='rhumb') == pytest.approx(
        103.582833003411, abs=1e-09
    )
    east = gm.Point(170.0, 15.0, space=gm.Space(crs=4326))
    west = gm.Point(-170.0, 15.0, space=gm.Space(crs=4326))
    assert gm.distance(east, west, path='rhumb') == pytest.approx(
        2151009.774334714, abs=0.0001
    )
    assert gm.bearing(east, west, path='rhumb') == pytest.approx(90.0, abs=1e-09)
    assert gm.bearing(west, east, path='rhumb') == pytest.approx(270.0, abs=1e-09)
    end = jfk.destination(51.0, 5500000.0, path='rhumb')
    assert (end.y, end.x) == (
        pytest.approx(71.688899882813, abs=1e-08),
        pytest.approx(0.255519824423, abs=1e-08),
    )
    end = gm.Point(-10, 45, space=gm.Space(crs=4326)).destination(
        90.0, 1000000.0, path='rhumb'
    )
    assert (end.y, end.x) == (
        pytest.approx(45.0, abs=1e-12),
        pytest.approx(2.682817246984, abs=1e-08),
    )
    end = gm.Point(170, -45, space=gm.Space(crs=4326)).destination(
        0.0, 1000000.0, path='rhumb'
    )
    assert (end.y, end.x) == (
        pytest.approx(-35.994607984102956, abs=1e-08),
        pytest.approx(170.0, abs=0),
    )
    end = gm.Point(40, 88, space=gm.Space(crs=4326)).destination(
        80.0, 500000.0, path='rhumb'
    )
    assert (end.y, end.x) == (
        pytest.approx(88.77734535586033, abs=1e-08),
        pytest.approx(-160.06955185679547, abs=1e-07),
    )
    end = gm.Point(179, 10, space=gm.Space(crs=4326)).destination(
        90.0, 500000.0, path='rhumb'
    )
    assert (end.y, end.x) == (
        pytest.approx(10.0, abs=1e-12),
        pytest.approx(-176.43959412525237, abs=1e-08),
    )
    tagged = gm.Point(0, 0, z=5.0, m=7.0, space=gm.Space(crs=4326)).destination(
        90.0, 1000.0, path='rhumb'
    )
    assert tagged.crs == gm.CRS('EPSG:4326')
    assert (tagged.z, tagged.m) == (5.0, 7.0)


@pytest.mark.parametrize(
    ('inverse_flattening', 'expected_distance', 'expected_bearing'),
    [
        (100, 4_634_483.786754464, 34.22682289662967),
        (50, 4_583_188.841661974, 34.70512218237928),
    ],
)
def test_rhumb_uses_wider_admitted_oblate_ellipsoid(
    inverse_flattening: int, expected_distance: float, expected_bearing: float
) -> None:
    radius = 6_378_137.0
    space = gm.Space(crs=f'+proj=longlat +a=6378137 +rf={inverse_flattening} +type=crs')
    origin = gm.Point(0, 0, space=space)
    east = gm.Point(10, 0, space=space)
    north = gm.Point(0, 40, space=space)

    assert gm.distance(origin, east, path='rhumb') == pytest.approx(
        radius * math.radians(10), rel=0, abs=1e-6
    )
    assert gm.bearing(origin, east, path='rhumb') == pytest.approx(
        90.0, rel=0, abs=1e-10
    )
    assert gm.distance(origin, north, path='rhumb') == pytest.approx(
        gm.distance(origin, north), rel=0, abs=1e-6
    )
    oblique = gm.Point(25, 35, space=space)
    distance = gm.distance(origin, oblique, path='rhumb')
    bearing = gm.bearing(origin, oblique, path='rhumb')
    # Integrate the ellipsoid's meridional radius independently, then combine
    # it with the closed-form isometric-latitude difference. The values agree
    # at 64- and 128-point Gauss-Legendre quadrature; 10 µm accommodates the
    # admitted binary64 meridian backend at these wider flattenings.
    assert distance == pytest.approx(expected_distance, rel=0, abs=1e-5)
    assert bearing == pytest.approx(expected_bearing, rel=0, abs=1e-10)
    endpoint = origin.destination(bearing, distance, path='rhumb')
    assert endpoint.x == pytest.approx(oblique.x, rel=0, abs=1e-8)
    assert endpoint.y == pytest.approx(oblique.y, rel=0, abs=1e-8)
    midpoint = gm.point_between(origin, oblique, 0.5, normalized=True, path='rhumb')
    assert gm.distance(origin, midpoint, path='rhumb') == pytest.approx(
        distance / 2, rel=0, abs=1e-5
    )


def test_rhumb_trio_error_gates() -> None:
    with pytest.raises(gm.InvalidGeometryError, match='crosses a pole'):
        gm.Point(0, 89, space=gm.Space(crs=4326)).destination(
            0.0, 200000.0, path='rhumb'
        )
    with pytest.raises(gm.InvalidGeometryError, match='geographic measuring surface'):
        gm.distance(gm.Point(0, 0), gm.Point(1, 1), path='rhumb')
    with pytest.raises(gm.InvalidGeometryError, match='geographic measuring surface'):
        gm.bearing(
            gm.Point(0, 0, space=gm.Space(crs=3857)),
            gm.Point(1, 1, space=gm.Space(crs=3857)),
            path='rhumb',
        )
    with pytest.raises(gm.CRSMismatchError, match="distance\\(path='rhumb'\\)"):
        gm.distance(
            gm.Point(0, 0, space=gm.Space(crs=4326)),
            gm.Point(1, 1, space=gm.Space(crs=3857)),
            path='rhumb',
        )
    with pytest.raises(gm.GeometryError, match='non-negative'):
        gm.Point(0, 0, space=gm.Space(crs=4326)).destination(90.0, -1.0, path='rhumb')
    with pytest.raises(gm.GeometryError, match='bearing'):
        gm.Point(0, 0, space=gm.Space(crs=4326)).destination(
            float('nan'), 1.0, path='rhumb'
        )
    # The last distance that stops short of the pole and the first that
    # reaches it with an east component still to spend.
    reach = 57599025.01538029
    short = gm.Point(0, 0, space=gm.Space(crs=4326)).destination(
        80.0, math.nextafter(reach, 0.0), path='rhumb'
    )
    assert 89.9999999 < short.y < 90.0
    with pytest.raises(gm.InvalidGeometryError, match='crosses a pole'):
        gm.Point(0, 0, space=gm.Space(crs=4326)).destination(80.0, reach, path='rhumb')
    arrival = gm.Point(7, 0, space=gm.Space(crs=4326)).destination(
        0.0, 10001965.729311671, path='rhumb'
    )
    assert arrival.x == 7.0
    assert arrival.y == pytest.approx(90.0, abs=1e-09)


@pytest.mark.parametrize('metric', [None, gm.Sphere(6371000)])
def test_rhumb_from_pole_follows_destination_meridian(metric: gm.Sphere | None) -> None:
    space = gm.Space(crs=4326, model='spherical')
    pole = gm.Point(0, 90, space=space)
    end = gm.Point(30, 70, space=space)
    mid = gm.point_between(pole, end, 0.5, normalized=True, path='rhumb', metric=metric)
    assert mid.x == pytest.approx(30)
    assert gm.distance(mid, end, metric=metric) == pytest.approx(
        gm.distance(pole, end, metric=metric) / 2, abs=1e-6
    )
    route = gm.LineString([(0, 90), (30, 70)], space=space)
    sampled = route.segmentize(1_200_000, path='rhumb', metric=metric)
    np.testing.assert_allclose(sampled.coords, [(0, 90), (30, mid.y), (30, 70)])


def test_rhumb_pole_endpoints_and_slope_continuity() -> None:
    pole = gm.Point(0, 90, space=gm.Space(crs=4326))
    assert (
        gm.distance(pole, gm.Point(10, 90, space=gm.Space(crs=4326)), path='rhumb')
        == 0.0
    )
    expected = gm.distance(
        pole, gm.Point(0, 80, space=gm.Space(crs=4326)), path='rhumb'
    )
    assert gm.distance(
        pole, gm.Point(180, 80, space=gm.Space(crs=4326)), path='rhumb'
    ) == pytest.approx(expected, abs=1e-06)
    assert (
        gm.bearing(pole, gm.Point(180, 80, space=gm.Space(crs=4326)), path='rhumb')
        == 180.0
    )
    assert (
        gm.bearing(
            gm.Point(10, 89, space=gm.Space(crs=4326)),
            gm.Point(20, 90, space=gm.Space(crs=4326)),
            path='rhumb',
        )
        == 0.0
    )
    p = gm.Point(0, 89.999, space=gm.Space(crs=4326))
    q1 = gm.Point(0.01, 89.99957238483734, space=gm.Space(crs=4326))
    q2 = gm.Point(0.01, 89.99957353075293, space=gm.Space(crs=4326))
    assert gm.distance(p, q1, path='rhumb') == pytest.approx(63.931941671, abs=0.001)
    assert gm.distance(p, q2, path='rhumb') == pytest.approx(64.059933538, abs=0.001)


def test_interpolate_m_stations_by_geographic_chart_edge_length() -> None:
    line = gm.LineString([(0, 0), (0, 60), (120, 60)], space=gm.Space(crs=4326))
    geographic = [point[2] for point in line.interpolate_m(0, 100).coords]
    planar = [
        point[2] for point in line.interpolate_m(0, 100, metric='cartesian').coords
    ]
    # Independent WGS 84 values: the meridian's GeographicLib inverse is
    # 6,654,072.819490512 m; the 120-degree parallel uses N*cos(60°)*Δλ =
    # 6,696,000.188692336 m. A shortest geodesic chord for that parallel is
    # substantially shorter and gives a different station.
    expected_m = 49.84296951343965
    assert geographic[1] == pytest.approx(expected_m, rel=0.0, abs=5e-13)
    assert planar[1] == pytest.approx(100.0 / 3.0, rel=0.0, abs=1e-13)
    xy = [(p[0], p[1]) for p in line.interpolate_m(0, 100).coords]
    assert xy == [(0.0, 0.0), (0.0, 60.0), (120.0, 60.0)]
    mixed_edge_rows = gm.GeometryArray([line, line])
    mixed_rows = gm.from_wkt([line.to_wkt(), line.to_wkt()], crs=4326)
    for rows in (mixed_edge_rows, mixed_rows):
        measured_rows = rows.interpolate_m(0.0, 100.0)
        for measured in measured_rows:
            assert list(measured.coords)[1][2] == pytest.approx(
                expected_m, rel=0.0, abs=5e-13
            )
    free = list(gm.LineString([(0, 0), (10, 0)]).interpolate_m(0, 100).coords)
    assert (free[0][2], free[-1][2]) == (0.0, 100.0)


def test_w4b_interpolate_m_endpoint_exact_and_multipart_prefix() -> None:
    """W4B-topology: one-pass segment lengths keep final vertex at end_m
    exactly and multipart gaps consume no measure (PostGIS ST_AddMeasure).
    """
    line = gm.LineString([(0.0, 0.0), (5.0, 0.0), (10.0, 0.0), (10.0, 10.0)])
    measured = line.interpolate_m(0.0, 100.0)
    # XYM coords are (x, y, m).
    coords = list(measured.coords)
    assert coords[0][2] == 0.0
    assert coords[-1][2] == 100.0
    # Vertex at (10,0) is 10 units of 20 total length → measure 50.
    assert coords[2][2] == pytest.approx(50.0)
    multi = gm.from_wkt('MULTILINESTRING ((0 0, 10 0), (100 0, 110 0))')
    mm = multi.interpolate_m(0.0, 200.0)
    # Two equal-length parts of 10: measures continuous across the gap.
    parts = list(mm.parts)
    p0 = list(parts[0].coords)
    p1 = list(parts[1].coords)
    assert p0[0][2] == 0.0
    assert p0[-1][2] == pytest.approx(100.0)
    assert p1[0][2] == pytest.approx(100.0)
    assert p1[-1][2] == 200.0


def test_extent_accessors_answer_none_uniformly_on_an_empty_scalar() -> None:
    """Every scalar extent accessor describes what is THERE, or `None`."""
    empty = gm.from_wkt('POLYGON EMPTY')
    assert empty.bounds is None
    assert empty.min_z is None
    assert empty.extremes() is None

    point = gm.Point(0, 0)
    assert point.bounds == (0.0, 0.0, 0.0, 0.0)
    assert point.extremes() is not None

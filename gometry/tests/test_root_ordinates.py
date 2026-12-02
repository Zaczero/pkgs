from __future__ import annotations

import struct
from itertools import pairwise
from math import isclose

import gometry as gm
import pytest

CRS_CASES = (
    'OGC:CRS84',
    '+proj=longlat +a=7000000 +rf=150 +type=crs',
)
# Independent 8192-panel Simpson results for the WGS84 chart edge (0°, 10°)→(120°, 70°).
OBLIQUE_WGS84_HALF_CHART_PARAMETER = 0.57396247625753438
OBLIQUE_WGS84_HALF_ARCLENGTH_PARAMETER = 0.42925274533794278


def _chart_length(
    start: tuple[float, float],
    end: tuple[float, float],
    parameter: float,
    crs: str,
) -> float:
    pieces = 8
    coordinates = [
        (
            start[0] + (end[0] - start[0]) * parameter * index / pieces,
            start[1] + (end[1] - start[1]) * parameter * index / pieces,
        )
        for index in range(pieces + 1)
    ]
    wkt = 'LINESTRING (' + ','.join(f'{x:.17g} {y:.17g}' for x, y in coordinates) + ')'
    return gm.from_wkt(wkt, crs=crs, model='chart').length


def _assert_root_sample(
    shape: gm.Geometry,
    *,
    start: tuple[float, float, float, float],
    end: tuple[float, float, float, float],
    parameter: float,
    crs: str,
) -> None:
    if isinstance(shape, gm.Point):
        coordinates = [(shape.x, shape.y, shape.z, shape.m)]
    elif isinstance(shape, gm.Polygon):
        coordinates = list(shape.exterior.coords)
    elif isinstance(shape, gm.LineString):
        coordinates = list(shape.coords)
    else:
        raise TypeError(f'expected a point, polygon, or linestring, got {shape!r}')
    y = start[1] + (end[1] - start[1]) * parameter
    point = next(
        coordinate
        for coordinate in coordinates
        if isclose(coordinate[1], y, rel_tol=0.0, abs_tol=1e-13)
    )
    fraction = _chart_length(start[:2], end[:2], parameter, crs) / _chart_length(
        start[:2], end[:2], 1.0, crs
    )
    expected_z = start[2] + (end[2] - start[2]) * fraction
    expected_m = start[3] + (end[3] - start[3]) * fraction
    assert isclose(point[2], expected_z, rel_tol=0.0, abs_tol=2e-8)
    assert isclose(point[3], expected_m, rel_tol=0.0, abs_tol=2e-7)


def _assert_source_point_ordinates(
    point: gm.Point,
    *,
    start: tuple[float, float, float, float],
    end: tuple[float, float, float, float],
    crs: str,
) -> None:
    parameter = (point.y - start[1]) / (end[1] - start[1])
    fraction = _chart_length(start[:2], end[:2], parameter, crs) / _chart_length(
        start[:2], end[:2], 1.0, crs
    )
    expected_z = start[2] + (end[2] - start[2]) * fraction
    expected_m = start[3] + (end[3] - start[3]) * fraction
    assert isclose(point.z, expected_z, rel_tol=0.0, abs_tol=2e-8)
    assert isclose(point.m, expected_m, rel_tol=0.0, abs_tol=2e-7)


def _planar_source(crs: str) -> tuple[gm.LineString, gm.Point]:
    return (
        gm.from_wkt(
            'LINESTRING ZM (0 0 10 100, 120 60 210 500)', crs=crs, model='planar'
        ),
        gm.from_wkt('POINT ZM (60 31 7 9)', crs=crs, model='planar'),
    )


def _assert_planar_source_witness(point: gm.Point) -> None:
    assert isclose(point.x, 60.4, rel_tol=0.0, abs_tol=1e-13)
    assert isclose(point.y, 30.2, rel_tol=0.0, abs_tol=1e-13)
    parameter = point.x / 120.0
    assert point.z == pytest.approx(10.0 + 200.0 * parameter, abs=1e-12)
    assert point.m == pytest.approx(100.0 + 400.0 * parameter, abs=1e-12)


def test_planar_hulls_and_degenerate_rectangles_keep_source_records() -> None:
    for crs in CRS_CASES:
        space = gm.Space(crs=crs, model='planar')
        source = gm.from_wkt(
            'LINESTRING ZM (0 0 10 100, 180 60 210 500)',
            crs=crs,
            model='planar',
        )
        source_records = {
            (0.0, 0.0, 10.0, 100.0),
            (180.0, 60.0, 210.0, 500.0),
        }
        results = (
            source.convex_hull(),
            source.minimum_rotated_rectangle(),
            *gm.GeometryArray([source, source], space=space).convex_hull(),
            *gm.GeometryArray(
                [source, source], space=space
            ).minimum_rotated_rectangle(),
        )
        for result in results:
            coordinates = (
                list(result.exterior.coords)
                if isinstance(result, gm.Polygon)
                else list(result.coords)
            )
            assert result.coordinate_axes == 'XYZM'
            assert set(coordinates) == source_records

        lines = gm.GeometryArray([source, None, source], space=space)[[2, 1, 0]]
        for operation in (lines.convex_hull(), lines.minimum_rotated_rectangle()):
            assert operation[1] is None
            for index in (0, 2):
                coordinates = list(operation[index].coords)
                assert operation[index].coordinate_axes == 'XYZM'
                assert set(coordinates) == source_records


def test_planar_hulls_keep_literal_seam_spelling_and_source_fields() -> None:
    for crs in CRS_CASES:
        source = gm.from_wkt(
            'LINESTRING ZM (170 1 10 100, -170 60 210 500)',
            crs=crs,
            model='planar',
        )
        source_records = {
            (170.0, 1.0, 10.0, 100.0),
            (-170.0, 60.0, 210.0, 500.0),
        }

        results = (
            source.convex_hull(),
            source.minimum_rotated_rectangle(),
            *gm.GeometryArray(
                [source, source], space=gm.Space(crs=crs, model='planar')
            ).convex_hull(),
            *gm.GeometryArray(
                [source, source], space=gm.Space(crs=crs, model='planar')
            ).minimum_rotated_rectangle(),
        )
        for result in results:
            coordinates = (
                list(result.exterior.coords)
                if isinstance(result, gm.Polygon)
                else list(result.coords)
            )
            assert result.coordinate_axes == 'XYZM'
            assert set(coordinates) == source_records


def test_planar_point_hull_retains_its_source_site_records() -> None:
    for crs in CRS_CASES:
        space = gm.Space(crs=crs, model='planar')
        source = gm.from_wkt(
            'MULTIPOINT ZM ((0 0 10 100), (120 60 210 500), (-120 10 40 160))',
            crs=crs,
            model='planar',
        )
        source_records = {
            (0.0, 0.0, 10.0, 100.0),
            (120.0, 60.0, 210.0, 500.0),
            (-120.0, 10.0, 40.0, 160.0),
        }
        hull = source.convex_hull()
        assert hull.coordinate_axes == 'XYZM'
        assert set(hull.exterior.coords) == source_records

        packed = gm.GeometryArray([source, source], space=space).convex_hull()
        for result in packed:
            assert result.coordinate_axes == 'XYZM'
            assert set(result.exterior.coords) == source_records

        gathered = gm.GeometryArray([source, None, source], space=space)[[2, 1, 0]]
        results = gathered.convex_hull()
        assert results[1] is None
        for index in (0, 2):
            assert results[index].coordinate_axes == 'XYZM'
            assert set(results[index].exterior.coords) == source_records


def test_planar_nearest_points_scalar_keeps_xy_and_resolves_source_roots() -> None:
    for crs in CRS_CASES:
        source, query = _planar_source(crs)
        planar_left, planar_right = gm.nearest_points(source, query, metric='cartesian')

        _assert_planar_source_witness(planar_left)
        assert (planar_right.x, planar_right.y, planar_right.z, planar_right.m) == (
            60.0,
            31.0,
            7.0,
            9.0,
        )
        planar_line = gm.shortest_line(source, query, metric='cartesian')
        assert tuple(planar_line.coords[0]) == (
            planar_left.x,
            planar_left.y,
            planar_left.z,
            planar_left.m,
        )
        assert tuple(planar_line.coords[-1]) == (
            planar_right.x,
            planar_right.y,
            planar_right.z,
            planar_right.m,
        )


def test_chart_nearest_points_keep_source_roots_under_the_geographic_metric() -> None:
    for crs in CRS_CASES:
        source = gm.from_wkt(
            'LINESTRING ZM (0 0 10 100, 120 60 210 500)',
            crs=crs,
            model='chart',
        )
        query = gm.from_wkt(
            'POINT ZM (60 31 7 9)',
            crs=crs,
            model='chart',
        )
        left, right = gm.nearest_points(source, query)

        _assert_source_point_ordinates(
            left,
            start=(0.0, 0.0, 10.0, 100.0),
            end=(120.0, 60.0, 210.0, 500.0),
            crs=crs,
        )
        assert (right.x, right.y, right.z, right.m) == (60.0, 31.0, 7.0, 9.0)


def test_planar_nearest_points_fixed_left_array_keeps_source_roots() -> None:
    for crs in CRS_CASES:
        source, query = _planar_source(crs)
        source_rows = gm.GeometryArray(
            [source, None, source, source], space=gm.Space(crs=crs, model='planar')
        )[[3, 1, 0]]
        left, right = gm.nearest_points(source_rows, query, metric='cartesian')

        assert left[1] is None
        assert right[1] is None
        for index in (0, 2):
            _assert_planar_source_witness(left[index])
            assert (right[index].x, right[index].y, right[index].z, right[index].m) == (
                60.0,
                31.0,
                7.0,
                9.0,
            )


def test_planar_nearest_points_fixed_right_array_keeps_source_roots() -> None:
    for crs in CRS_CASES:
        source, query = _planar_source(crs)
        source_rows = gm.GeometryArray(
            [source, None, source, source], space=gm.Space(crs=crs, model='planar')
        )[[3, 1, 0]]
        left, right = gm.nearest_points(query, source_rows, metric='cartesian')

        assert left[1] is None
        assert right[1] is None
        for index in (0, 2):
            assert (left[index].x, left[index].y, left[index].z, left[index].m) == (
                60.0,
                31.0,
                7.0,
                9.0,
            )
            _assert_planar_source_witness(right[index])


def test_planar_nearest_points_paired_arrays_keep_source_roots() -> None:
    for crs in CRS_CASES:
        source, query = _planar_source(crs)
        source_rows = gm.GeometryArray(
            [source, None, source, source], space=gm.Space(crs=crs, model='planar')
        )[[3, 1, 0]]
        query_rows = gm.GeometryArray(
            [query, query, query], space=gm.Space(crs=crs, model='planar')
        )
        left, right = gm.nearest_points(source_rows, query_rows, metric='cartesian')

        assert left[1] is None
        assert right[1] is None
        for index in (0, 2):
            _assert_planar_source_witness(left[index])
            assert (right[index].x, right[index].y, right[index].z, right[index].m) == (
                60.0,
                31.0,
                7.0,
                9.0,
            )


def _assert_shortest_line_route(
    line: gm.LineString,
    *,
    crs: str,
    start: tuple[float, float, float, float],
    end: tuple[float, float, float, float],
) -> None:
    pyproj = pytest.importorskip('pyproj')
    geod = pyproj.CRS.from_user_input(crs).get_geod()
    distance = geod.inv(*start[:2], *end[:2])[2]
    coordinates = list(line.coords)
    assert len(coordinates) >= 2
    assert geod.inv(*start[:2], *coordinates[0][:2])[2] == pytest.approx(
        0.0, rel=0.0, abs=1e-7
    )
    assert geod.inv(*end[:2], *coordinates[-1][:2])[2] == pytest.approx(
        0.0, rel=0.0, abs=1e-7
    )
    assert coordinates[0][2:] == start[2:]
    assert coordinates[-1][2:] == end[2:]
    for coordinate in coordinates:
        progress = geod.inv(*start[:2], *coordinate[:2])[2]
        remaining = geod.inv(*coordinate[:2], *end[:2])[2]
        assert progress + remaining == pytest.approx(distance, rel=0.0, abs=1e-4)
        fraction = progress / distance
        assert coordinate[2] == pytest.approx(
            start[2] + (end[2] - start[2]) * fraction, rel=0.0, abs=2e-8
        )
        assert coordinate[3] == pytest.approx(
            start[3] + (end[3] - start[3]) * fraction, rel=0.0, abs=2e-7
        )
    for left, right in pairwise(coordinates):
        delta = (right[0] - left[0] + 180.0) % 360.0 - 180.0
        midpoint = (left[0] + delta * 0.5, (left[1] + right[1]) * 0.5)
        progress = geod.inv(*start[:2], *midpoint)[2]
        remaining = geod.inv(*midpoint, *end[:2])[2]
        # Triangle excess allows for polyline realization, while rejecting the
        # continental-scale detour of the affine endpoint chord.
        assert progress + remaining <= distance + 1.0


def test_shortest_line_samples_follow_the_physical_metric_route_for_all_pair_forms() -> (
    None
):
    start = (0.0, 0.0, 10.0, 100.0)
    end = (180.0, 60.0, 210.0, 500.0)

    for crs in CRS_CASES:
        left = gm.from_wkt('POINT ZM (0 0 10 100)', crs=crs, model='chart')
        right = gm.from_wkt('POINT ZM (180 60 210 500)', crs=crs, model='chart')
        left_rows = gm.GeometryArray(
            [left, None, left], space=gm.Space(crs=crs, model='chart')
        )
        right_rows = gm.GeometryArray(
            [right, None, right], space=gm.Space(crs=crs, model='chart')
        )

        for unit in (None, 'meters'):
            scalar = gm.shortest_line(left, right, unit=unit)
            _assert_shortest_line_route(
                scalar,
                crs=crs,
                start=start,
                end=end,
            )

            arrays = (
                gm.shortest_line(left_rows, right, unit=unit),
                gm.shortest_line(left, right_rows, unit=unit),
                gm.shortest_line(left_rows, right_rows, unit=unit),
            )
            for result in arrays:
                assert len(result) == 3
                assert result[1] is None
                for index in (0, 2):
                    _assert_shortest_line_route(
                        result[index],
                        crs=crs,
                        start=start,
                        end=end,
                    )
        wrap_start = (170.0, 1.0, 10.0, 100.0)
        wrap_end = (190.0, 60.0, 210.0, 500.0)
        wrapped_line = gm.shortest_line(
            gm.from_wkt('POINT ZM (170 1 10 100)', crs=crs, model='chart'),
            gm.from_wkt('POINT ZM (-170 60 210 500)', crs=crs, model='chart'),
        )
        _assert_shortest_line_route(
            wrapped_line,
            crs=crs,
            start=wrap_start,
            end=wrap_end,
        )


def test_oblique_wgs84_lrs_and_substring_use_independent_chart_arclength() -> None:
    line = gm.from_wkt(
        'LINESTRING ZM (0 10 10 100, 120 70 210 500)',
        crs='OGC:CRS84',
        model='chart',
    )
    fraction = OBLIQUE_WGS84_HALF_CHART_PARAMETER
    expected_z = 124.79249525150688
    expected_m = 329.5849905030137

    point = line.line_interpolate(fraction, normalized=True)
    assert isclose(point.x, 60.0, rel_tol=0.0, abs_tol=2e-12)
    assert isclose(point.y, 40.0, rel_tol=0.0, abs_tol=2e-12)
    assert isclose(point.z, expected_z, rel_tol=0.0, abs_tol=2e-8)
    assert isclose(point.m, expected_m, rel_tol=0.0, abs_tol=2e-7)

    substring = line.line_substring(0.0, fraction, normalized=True)
    endpoint = list(substring.coords)[-1]
    assert isclose(endpoint[0], 60.0, rel_tol=0.0, abs_tol=2e-12)
    assert isclose(endpoint[1], 40.0, rel_tol=0.0, abs_tol=2e-12)
    assert isclose(endpoint[2], expected_z, rel_tol=0.0, abs_tol=2e-8)
    assert isclose(endpoint[3], expected_m, rel_tol=0.0, abs_tol=2e-7)


def test_oblique_wgs84_intersection_uses_original_root_arclength() -> None:
    source = gm.from_wkt(
        'LINESTRING ZM (0 10 10 100, 120 70 210 500)',
        crs='OGC:CRS84',
        model='chart',
    )
    crossing = gm.from_wkt(
        'LINESTRING (60 0, 60 80)',
        crs='OGC:CRS84',
        model='chart',
    )
    intersection = gm.intersection(source, crossing)
    assert isinstance(intersection, gm.Point)
    assert isclose(intersection.x, 60.0, rel_tol=0.0, abs_tol=2e-12)
    assert isclose(intersection.y, 40.0, rel_tol=0.0, abs_tol=2e-12)
    assert isclose(intersection.z, 124.79249525150688, rel_tol=0.0, abs_tol=2e-8)
    assert isclose(intersection.m, 329.5849905030137, rel_tol=0.0, abs_tol=2e-7)


@pytest.mark.parametrize(
    ('z', 'm', 'expected_ordinates'),
    [
        pytest.param([10.0, 210.0], None, (110.0,), id='xyz'),
        pytest.param(None, [100.0, 500.0], (300.0,), id='xym'),
        pytest.param([10.0, 210.0], [100.0, 500.0], (110.0, 300.0), id='xyzm'),
    ],
)
@pytest.mark.parametrize('array', [False, True], ids=['scalar', 'array'])
@pytest.mark.parametrize('fractional', [False, True], ids=['max-length', 'fraction'])
def test_oblique_wgs84_segmentize_uses_independent_chart_arclength(
    z: list[float] | None,
    m: list[float] | None,
    expected_ordinates: tuple[float, ...],
    array: bool,
    fractional: bool,
) -> None:
    line = gm.LineString(
        [(0.0, 10.0), (120.0, 70.0)],
        z=z,
        m=m,
        space=gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.0),
    )
    target = gm.GeometryArray([line, None], space=line.space) if array else line
    result = (
        target.segmentize(fraction=0.5)
        if fractional
        else target.segmentize(line.length * 0.5001)
    )
    assert result.crs == line.crs
    assert result.epoch == line.epoch
    if isinstance(result, gm.GeometryArray):
        assert result.is_missing.tolist() == [False, True]
        result = result[0]
    assert isinstance(result, gm.LineString)
    assert result.coordinate_axes == line.coordinate_axes
    segmented = list(result.coords)
    assert len(segmented) == 3
    for actual, source in zip(
        (segmented[0], segmented[-1]), (line.coords[0], line.coords[-1]), strict=True
    ):
        assert struct.pack(f'{len(actual)}d', *actual) == struct.pack(
            f'{len(source)}d', *source
        )
    midpoint_parameter = OBLIQUE_WGS84_HALF_ARCLENGTH_PARAMETER
    midpoint = segmented[1]
    assert isclose(midpoint[0], 120.0 * midpoint_parameter, rel_tol=0.0, abs_tol=2e-8)
    assert isclose(
        midpoint[1], 10.0 + 60.0 * midpoint_parameter, rel_tol=0.0, abs_tol=2e-8
    )
    for actual, expected in zip(midpoint[2:], expected_ordinates, strict=True):
        assert isclose(actual, expected, rel_tol=0.0, abs_tol=2e-8)

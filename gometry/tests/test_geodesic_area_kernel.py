"""Focused semantic guards for geographic area and source-curve scaling."""

from __future__ import annotations

import math

import gometry as gm
import numpy as np
import pytest

from tests._support import chart_zone_area


@pytest.mark.parametrize(('latitude', 'angle'), [(89.99999, 90), (89.99999999, 45)])
def test_spherical_polar_triangles_retain_the_selected_area(
    latitude: float, angle: int
) -> None:
    space = gm.Space(crs=4326, model='spherical')
    radius = 6_371_000
    sphere = gm.Sphere(radius)
    leg = math.radians(90 - latitude)
    # Solid angle from the scalar triple product of the three unit normals.
    sine, cosine = math.sin(leg), math.cos(leg)
    opening = math.radians(angle)
    solid = 2 * math.atan2(
        sine**2 * math.sin(opening), (1 + cosine) ** 2 + sine**2 * math.cos(opening)
    )
    area = solid * radius**2
    # Over these metre-scale triangles both principal radii are effectively
    # the WGS84 polar curvature radius, not the sphere's radius.
    polar_radius = 6378137 / (1 - 1 / 298.257223563)
    for sign in (-1, 1):
        y = sign * latitude
        points = [(0, y), (sign * angle, y), (0, sign * 90)]
        triangle = gm.Polygon(points, space=space)
        assert gm.area(triangle, metric=sphere) == pytest.approx(area, rel=1e-12)
        assert triangle.area == pytest.approx(solid * polar_radius**2, rel=1e-8)
        complement = gm.Polygon(points[::-1], space=space)
        assert gm.area(complement, metric=sphere) == pytest.approx(
            4 * math.pi * radius**2 - area, abs=0.1
        )
        if angle == 90:
            # A full turn must retain the small area even in the south,
            # where the intermediate integral includes a whole surface.
            cap = gm.Polygon(
                [(0, y), (sign * 90, y), (180, y), (-sign * 90, y)], space=space
            )
            assert gm.area(cap, metric=sphere) == pytest.approx(4 * area, rel=1e-12)
    if angle == 90:
        delta = 90 - latitude
        rotated = gm.Polygon([(0, 0), (delta, 0), (0, delta)], space=space)
        assert gm.area(rotated, metric=sphere) == pytest.approx(area, rel=1e-12)


def test_spherical_tiny_triangle_scales_before_unit_area_underflows() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    delta = 1e-160
    triangle = gm.Polygon([(0, 0), (delta, 0), (0, delta)], space=space)
    expected = (math.pi / 180) ** 2 / 2

    assert gm.area(triangle, metric=gm.Sphere(1e160)) == pytest.approx(
        expected, rel=1e-12
    )
    values = gm.area(gm.GeometryArray([triangle, None]), metric=gm.Sphere(1e160))
    assert values[0] == pytest.approx(expected, rel=1e-12)
    assert math.isnan(values[1])


def test_chart_area_is_ellipsoidal_and_keeps_holes() -> None:
    shell = [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0), (0.0, 0.0)]
    # Chart boundaries keep the polygon interior on the left, including holes.
    hole = [(1.0, 1.0), (1.0, 3.0), (3.0, 3.0), (3.0, 1.0), (1.0, 1.0)]
    space = gm.Space(crs=4326, model='chart')
    polygon = gm.Polygon(shell, holes=[hole], space=space)
    assert polygon.is_valid
    assert gm.covers(polygon, gm.Point(0.5, 0.5, space=space))
    assert not gm.covers(polygon, gm.Point(2.0, 2.0, space=space))

    shell_area = chart_zone_area(
        0.0, 4.0, 0.0, 4.0, semi_major=6378137.0, flattening=1.0 / 298.257223563
    )
    expected = 147_584_819_008.449_501_378_451_988_766_978_276_231_871_241_968_190_528_449_191_370_78

    assert polygon.area == pytest.approx(expected, rel=1e-13, abs=1e-7)
    assert polygon.area < shell_area
    assert polygon.area != pytest.approx(12.0, rel=1e-6)


def test_chart_area_integrates_original_endpoints_before_shell_hole_rounding() -> None:
    slanted = gm.Polygon(
        [
            (13.0, 52.5),
            (13.001, 52.501),
            (13.001, 52.5010000001),
            (13.0, 52.5000000001),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    donut = gm.Polygon(
        [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0)],
        holes=[
            [
                (1e-12, 1e-12),
                (1e-12, 4.0 - 1e-12),
                (4.0 - 1e-12, 4.0 - 1e-12),
                (4.0 - 1e-12, 1e-12),
            ]
        ],
        space=gm.Space(crs=4326, model='chart'),
    )

    assert donut.is_valid
    assert slanted.area == pytest.approx(0.0007556885474199303, rel=1e-14, abs=0.0)
    assert donut.area == pytest.approx(0.1967593223485717, rel=1e-14, abs=0.0)

    values = gm.GeometryArray([slanted, donut], space=gm.Space(crs=4326, model='chart'))
    np.testing.assert_allclose(
        values.area,
        [0.0007556885474199303, 0.1967593223485717],
        rtol=1e-14,
        atol=0.0,
    )
    collection_area = gm.GeometryCollection(
        [slanted, donut], space=gm.Space(crs=4326, model='chart')
    ).area
    assert collection_area == pytest.approx(
        0.0007556885474199303 + 0.1967593223485717,
        rel=1e-14,
        abs=0.0,
    )


def test_chart_area_keeps_the_fifth_moment_after_an_exact_zero_prefix() -> None:
    points = [(0.0, 0.0)]
    for index, weight in enumerate((1.0, 4.0, 6.0, 4.0, 1.0)):
        low = index / 8.0
        high = low + 1.0 / 256.0
        width = weight / 256.0
        rectangle = [
            (0.0, low),
            (width, low),
            (width, high),
            (0.0, high),
            (0.0, low),
        ]
        if index % 2:
            rectangle.reverse()
        points.extend(rectangle)
        points.append((0.0, 0.0))

    polygon = gm.Polygon(points, space=gm.Space(crs=4326, model='chart'))
    expected = 3.129_371_369_696_864_181_844_455_016_408_56e-6
    assert polygon.area == pytest.approx(expected, rel=1e-12, abs=0.0)


def test_chart_area_uses_stable_phase_at_both_physical_poles() -> None:
    north_inside = math.nextafter(90.0, 0.0)
    south_inside = math.nextafter(-90.0, 0.0)
    north = gm.Polygon(
        [(13.0, north_inside), (13.01, north_inside), (13.01, 90.0), (13.0, 90.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    south = gm.Polygon(
        [(13.0, -90.0), (13.01, -90.0), (13.01, south_inside), (13.0, south_inside)],
        space=gm.Space(crs=4326, model='chart'),
    )

    expected = 2.198_605_450_772_230_784_075_320_676_741_271_294_1e-22
    assert north.area == pytest.approx(expected, rel=1e-14, abs=0.0)
    assert south.area == pytest.approx(expected, rel=1e-14, abs=0.0)

    values = gm.GeometryArray([north, south], space=gm.Space(crs=4326, model='chart'))
    np.testing.assert_allclose(values.area, [expected, expected], rtol=1e-14, atol=0.0)


def test_chart_area_scales_a_finite_result_after_the_combined_scale_overflows() -> None:
    crs = '+proj=longlat +a=1e153 +b=1e153 +type=crs'
    width = 1.2964554952662327e-149
    polygon = gm.Polygon(
        [(0.0, 0.0), (width, 0.0), (width, width), (0.0, width)],
        space=gm.Space(crs=crs),
    )
    expected = 51_200.000_000_000_01

    assert polygon.area == pytest.approx(expected, rel=1e-14, abs=0.0)


def test_geographic_box_uses_four_corners_and_zone_area() -> None:
    polygon = gm.box(-45.0, 70.0, 45.0, 80.0, space=gm.Space(crs=4326, model='chart'))
    assert np.asarray(polygon.coords, dtype=np.float64).tolist() == [
        [-45.0, 70.0],
        [45.0, 70.0],
        [45.0, 80.0],
        [-45.0, 80.0],
        [-45.0, 70.0],
    ]
    expected = chart_zone_area(
        -45.0,
        45.0,
        70.0,
        80.0,
        semi_major=6_378_137.0,
        flattening=1.0 / 298.257223563,
    )
    assert polygon.area == pytest.approx(expected, rel=1e-13)


def test_full_world_box_uses_minimal_valid_chart_band() -> None:
    band = gm.box(-180.0, 70.0, 180.0, 80.0, space=gm.Space(crs=4326, model='chart'))
    assert np.asarray(band.coords, dtype=np.float64).tolist() == [
        [-180.0, 70.0],
        [-60.0, 70.0],
        [60.0, 70.0],
        [-180.0, 70.0],
        [-180.0, 80.0],
        [60.0, 80.0],
        [-60.0, 80.0],
        [-180.0, 80.0],
        [-180.0, 70.0],
    ]
    assert band.is_valid is True
    expected = chart_zone_area(
        -180.0,
        180.0,
        70.0,
        80.0,
        semi_major=6_378_137.0,
        flattening=1.0 / 298.257223563,
    )
    assert band.area == pytest.approx(expected, rel=1e-13)


def test_chart_area_preserves_empty_and_missing_rows() -> None:
    polygon = gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=4326, model='chart'))
    values = gm.GeometryArray(
        [
            polygon,
            gm.GeometryCollection([], space=gm.Space(crs=4326, model='chart')),
            None,
        ],
        space=gm.Space(crs=4326, model='chart'),
    )

    np.testing.assert_allclose(values.area[:1], [polygon.area])
    assert values.area[1] == 0.0
    assert np.isnan(values.area[2])


def test_chart_measures_keep_input_selected_half_period_edges() -> None:
    space = gm.Space(crs=4326, model='chart')
    line = gm.LineString([(0.0, 0.0), (180.0, 0.0)], space=space)
    polygon = gm.Polygon(
        [(0.0, 10.0), (180.0, 10.0), (180.0, 40.0), (0.0, 40.0)],
        space=space,
    )

    expected_length = math.pi * 6_378_137.0
    expected_area = chart_zone_area(
        0.0,
        180.0,
        10.0,
        40.0,
        semi_major=6_378_137.0,
        flattening=1.0 / 298.257223563,
    )
    for source in (line, line.reverse()):
        # Equatorial arclength is a times longitude angle; allow conversion
        # and reduction rounding, independently of the implementation's answer.
        assert source.length == pytest.approx(expected_length, rel=32 * math.ulp(1.0))
    for source in (polygon, polygon.reverse()):
        assert source.area == pytest.approx(expected_area, rel=1e-13)
    np.testing.assert_allclose(
        gm.GeometryArray([line, line.reverse()]).length,
        [expected_length, expected_length],
        rtol=32 * math.ulp(1.0),
        atol=0.0,
    )
    np.testing.assert_allclose(
        gm.GeometryArray([polygon, polygon.reverse()]).area,
        [expected_area, expected_area],
        rtol=1e-13,
        atol=0.0,
    )


def _wgs84_zone(width: float, south: float, north: float) -> float:
    return chart_zone_area(
        0.0,
        width,
        south,
        north,
        semi_major=6_378_137.0,
        flattening=1.0 / 298.257223563,
    )


def test_directed_full_turn_crossing_the_equator_selects_a_measurable_region() -> None:
    space = gm.Space(crs=4326, model='chart')
    points = [(0.0, 10.0), (120.0, -5.0), (-120.0, 10.0)]
    north = gm.Polygon(points, space=space)
    south = gm.Polygon(points[::-1], space=space)
    # Two affine 120-degree edges sweep the same latitude range in opposite
    # directions; integrate the independent zone formula along either edge.
    nodes, weights = np.polynomial.legendre.leggauss(16)
    sloped = (
        math.fsum(
            float(w) * _wgs84_zone(120.0, (float(t) + 1.0) * 7.5 - 5.0, 90.0)
            for t, w in zip(nodes, weights, strict=True)
        )
        / 2.0
    )
    expected = _wgs84_zone(120.0, 10.0, 90.0) + 2.0 * sloped
    for polygon, selects_north in ((north, True), (south, False)):
        assert polygon.is_valid
        assert gm.covers(polygon, gm.Point(5.0, 75.0, space=space)) == selects_north
        assert gm.covers(polygon, gm.Point(5.0, -75.0, space=space)) != selects_north
    assert north.area == pytest.approx(expected, rel=1e-13)
    assert south.area == pytest.approx(
        _wgs84_zone(360.0, -90.0, 90.0) - expected, rel=1e-13
    )


@pytest.mark.parametrize(
    'reverse', [False, True], ids=['positive-turn', 'negative-turn']
)
def test_multiturn_chart_diagnostic_measure_does_not_establish_occupied_support(
    reverse: bool,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    points = [
        (0.0, 20.0),
        (120.0, -20.0),
        (240.0, 20.0),
        (360.0, -20.0),
        (480.0, 20.0),
        (600.0, -20.0),
        (0.0, 20.0),
    ]
    polygon = gm.Polygon(points[::-1] if reverse else points, space=space)
    valid = gm.box(0.0, 0.0, 1.0, 1.0, space=space)
    assert not polygon.is_valid
    # Every affine edge is latitude-symmetric: closing at physical north
    # gives half the surface per turn. This is stored arithmetic, not Full.
    expected = _wgs84_zone(360.0, -90.0, 90.0)
    assert polygon.area == pytest.approx(expected, rel=1e-13)
    assert polygon.length > 2.0 * math.pi * 6_378_137.0
    rows = gm.GeometryArray([valid, polygon])
    assert rows.area[1] == pytest.approx(expected, rel=1e-13)
    assert rows.length[1] == pytest.approx(polygon.length, rel=1e-13)

    collection = gm.GeometryCollection([polygon], space=space)
    with pytest.raises(gm.InvalidGeometryError, match='single-sheet region'):
        _ = collection.area
    with pytest.raises(gm.InvalidGeometryError, match='single-sheet region') as err:
        _ = gm.GeometryArray([valid, collection]).area
    assert err.value.__notes__ == ['while processing array element 1']


@pytest.mark.parametrize(
    ('invalid_coordinate', 'expected_detail'),
    [
        ((10.0, 91.0), r'invalid longitude/latitude \(10, 91\)'),
        ((10.0, -91.0), r'invalid longitude/latitude \(10, -91\)'),
    ],
    ids=['later-north-out-of-range-latitude', 'later-south-out-of-range-latitude'],
)
def test_multiturn_diagnostic_measure_still_rejects_invalid_coordinates(
    invalid_coordinate: tuple[float, float],
    expected_detail: str,
) -> None:
    shell = [
        (0.0, 20.0),
        (120.0, -20.0),
        (240.0, 20.0),
        (360.0, -20.0),
        (480.0, 20.0),
        (600.0, -20.0),
        (0.0, 20.0),
    ]
    hole = [
        (1.0, 1.0),
        (2.0, 1.0),
        invalid_coordinate,
        (1.0, 2.0),
        (1.0, 1.0),
    ]
    polygon = gm.Polygon(
        shell, holes=[hole], space=gm.Space(crs='OGC:CRS84', model='chart')
    )
    valid = gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs='OGC:CRS84', model='chart'))

    with pytest.raises(
        gm.InvalidGeometryError,
        match=expected_detail,
    ) as scalar:
        _ = polygon.area
    assert 'geographic shape, ring 1, coordinate 2' in str(scalar.value)

    rows = gm.GeometryArray(
        [valid, polygon], space=gm.Space(crs='OGC:CRS84', model='chart')
    )
    with pytest.raises(
        gm.InvalidGeometryError,
        match=expected_detail,
    ) as array:
        _ = rows.area
    assert array.value.__notes__ == ['while processing array element 1']


def test_full_turn_area_keeps_the_selected_side_with_an_equatorial_start() -> None:
    points = [(0.0, 0.0), (90.0, -80.0), (180.0, -80.0), (270.0, -80.0)]
    space = gm.Space(crs=4326, model='chart')
    north = gm.Polygon(points, space=space)
    # Reverse the raw traversal while leaving the equatorial start in place.
    south = gm.Polygon([points[0], *points[:0:-1]], space=space)
    bounded_south_area = 54_138_230_010_739.305
    full = _wgs84_zone(360.0, -90.0, 90.0)
    for polygon, expected, latitude in (
        (north, full - bounded_south_area, 85.0),
        (south, bounded_south_area, -85.0),
    ):
        assert polygon.is_valid
        assert gm.covers(polygon, gm.Point(45.0, latitude, space=space))
        assert not gm.covers(polygon, gm.Point(45.0, -latitude, space=space))
        assert polygon.area == pytest.approx(expected, rel=1e-14)
        assert polygon.reverse().area == pytest.approx(expected, rel=1e-14)


def test_chart_area_and_length_conserve_chart_edge_refinement_and_overlay() -> None:
    original_line = gm.LineString(
        [(-10.0, 70.0), (10.0, 80.0)], space=gm.Space(crs=4326, model='chart')
    )
    refined_line = gm.LineString(
        [(-10.0, 70.0), (0.0, 75.0), (10.0, 80.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert refined_line.length == pytest.approx(original_line.length, rel=1e-14)

    original_polygon = gm.Polygon(
        [(0.0, 10.0), (30.0, 10.0), (15.0, 50.0)],
        space=gm.Space(crs=4326, model='chart'),
    )
    refined_polygon = gm.Polygon(
        [
            (0.0, 10.0),
            (15.0, 10.0),
            (30.0, 10.0),
            (22.5, 30.0),
            (15.0, 50.0),
            (7.5, 30.0),
        ],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert refined_polygon.area == pytest.approx(original_polygon.area, rel=1e-14)
    assert refined_polygon.length == pytest.approx(original_polygon.length, rel=1e-14)

    left = gm.box(0.0, 0.0, 2.0, 2.0, space=gm.Space(crs=4326, model='chart'))
    right = gm.box(1.0, 0.0, 3.0, 2.0, space=gm.Space(crs=4326, model='chart'))
    intersection = gm.intersection(left, right)
    union = gm.union(left, right)
    symmetric_difference = gm.symmetric_difference(left, right)
    assert left.area + right.area == pytest.approx(
        intersection.area + union.area, rel=1e-13
    )
    assert symmetric_difference.area == pytest.approx(
        left.area + right.area - 2.0 * intersection.area, rel=1e-13
    )

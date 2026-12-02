"""Geodesic distance BVH path (≥64 segments) — internal + pyproj cross-check."""

from __future__ import annotations

import itertools
import math

import gometry as gm
import pytest

pyproj = pytest.importorskip('pyproj', reason='pyproj is an optional oracle dependency')
Geod = pyproj.Geod

GEOD = Geod(ellps='WGS84')
MIN_BVH_SEGMENTS = 64
# Q8's documented chart-edge search gap, 4e-11 times the WGS 84 semi-major axis.
WITNESS_GAP_METERS = 4e-11 * 6_378_137.0


def _assert_point_witness(
    query: tuple[float, float],
    actual: gm.Point,
    expected: tuple[float, float],
) -> None:
    reference = GEOD.inv(*query, *expected)[2]
    attained = GEOD.inv(*query, actual.x, actual.y)[2]
    rounding_floor = 32.0 * math.ulp(max(reference, attained, 1.0))
    gap = attained - reference
    assert gap <= WITNESS_GAP_METERS + rounding_floor, (
        f'witness objective gap {gap} m exceeds the Q8 gap '
        f'{WITNESS_GAP_METERS} m plus rounding {rounding_floor} m'
    )


def _assert_geodesic_distance(actual: float, expected: float, label: str) -> None:
    rounding_floor = 32.0 * math.ulp(max(abs(actual), abs(expected), 1.0))
    error = abs(actual - expected)
    assert error <= WITNESS_GAP_METERS + rounding_floor, (
        f'{label}: distance error {error} m exceeds the Q8 gap '
        f'{WITNESS_GAP_METERS} m plus rounding {rounding_floor} m'
    )


def _chart_edge_dense_line(
    start: tuple[float, float], end: tuple[float, float], count: int
) -> gm.LineString:
    base = gm.LineString([start, end], space=gm.Space(crs=4326, model='chart'))
    coords = [
        next(
            iter((base).line_interpolate(index / (count - 1), normalized=True).coords)
        )[:2]
        for index in range(count)
    ]
    return gm.LineString(coords, space=gm.Space(crs=4326, model='chart'))


def _wavy_dense_line(
    start_lon: float,
    start_lat: float,
    count: int,
    *,
    width: float = 4.0,
    amplitude: float = 0.25,
) -> gm.LineString:
    coords = []
    for index in range(count):
        t = index / (count - 1)
        lon = start_lon + t * width
        lat = start_lat + math.sin(t * math.tau) * amplitude
        coords.append((lon, lat))
    return gm.LineString(coords, space=gm.Space(crs=4326, model='chart'))


def _dense_ring_line(
    cx: float, cy: float, radius: float, vertices: int
) -> gm.LineString:
    ring = []
    for index in range(vertices):
        angle = index / vertices * math.tau
        ring.append((cx + radius * math.cos(angle), cy + radius * math.sin(angle)))
    ring.append(ring[0])
    return gm.LineString(ring, space=gm.Space(crs=4326, model='chart'))


def _subsample_line(line: gm.LineString, stride: int) -> gm.LineString:
    coords = list(line.coords)
    sampled = coords[::stride]
    if sampled[-1] != coords[-1]:
        sampled.append(coords[-1])
    return gm.LineString(sampled, space=line.space)


def test_geographic_distance_dense_chart_line_matches_coarse_same_shape() -> None:
    """A subsampled chart-edge line retains the dense line's support."""
    dense = _chart_edge_dense_line((0.0, 0.0), (10.0, 0.0), 96)
    coarse = _subsample_line(dense, stride=12)
    probe = gm.Point(5.0, 0.5, space=gm.Space(crs=4326, model='chart'))
    assert len(list(dense.coords)) >= MIN_BVH_SEGMENTS
    assert gm.distance(probe, dense) == pytest.approx(
        gm.distance(probe, coarse), rel=1e-08
    )


def test_geodesic_distance_two_dense_lines_is_commutative() -> None:
    left = _wavy_dense_line(-2.0, 1.0, 65, width=1.0, amplitude=0.1)
    right = _wavy_dense_line(-2.0, 0.0, 65, width=1.0, amplitude=0.1)
    assert len(list(left.coords)) - 1 >= MIN_BVH_SEGMENTS
    forward = gm.distance(left, right)
    reverse = gm.distance(right, left)
    assert forward == reverse
    assert math.isfinite(forward)


def test_geodesic_distance_dense_ring_line_matches_coarser_circle() -> None:
    probe = gm.Point(5.0, 0.0, space=gm.Space(crs=4326, model='chart'))
    dense = _dense_ring_line(0.0, 0.0, 2.0, 96)
    coarse = _dense_ring_line(0.0, 0.0, 2.0, 24)
    assert gm.distance(probe, dense) == pytest.approx(
        gm.distance(probe, coarse), rel=0.01
    )


def test_geographic_distance_dense_chart_line_matches_pyproj_segment_oracle() -> None:
    """Point-to-wavy-line distance matches a pyproj Geod segment minimum."""
    line = _wavy_dense_line(-2.0, 0.0, 72)
    probe = gm.Point(0.0, 0.5, space=gm.Space(crs=4326, model='chart'))
    gometry_dist = gm.distance(probe, line)
    assert len(line.coords) - 1 >= MIN_BVH_SEGMENTS

    def distance_to_segment(start, end):
        def distance_at(fraction):
            lon = start[0] + fraction * (end[0] - start[0])
            lat = start[1] + fraction * (end[1] - start[1])
            return GEOD.inv(probe.x, probe.y, lon, lat)[2]

        # Each short, local affine segment in this fixture has at most one
        # interior minimum. Include both ends for the monotone segments.
        lo, hi = 0.0, 1.0
        for _ in range(42):
            first = (2.0 * lo + hi) / 3.0
            second = (lo + 2.0 * hi) / 3.0
            if distance_at(first) <= distance_at(second):
                hi = second
            else:
                lo = first
        return min(distance_at(0.0), distance_at(1.0), distance_at((lo + hi) / 2))

    best = min(
        distance_to_segment(start, end)
        for start, end in itertools.pairwise(line.coords)
    )
    _assert_geodesic_distance(gometry_dist, best, 'continuous Chart minimum')
    left, right = gm.nearest_points(probe, line)
    assert left.to_wkt() == probe.to_wkt()
    assert abs(gm.distance(left, right) - gometry_dist) <= 1e-9
    azimuth, _, witness_distance = GEOD.inv(left.x, left.y, right.x, right.y)
    assert abs(witness_distance - gometry_dist) <= 1e-9
    start, end = next(
        (start, end)
        for start, end in itertools.pairwise(line.coords)
        if start[0] <= right.x <= end[0]
    )
    fraction = (right.x - start[0]) / (end[0] - start[0])
    assert right.y == pytest.approx(
        start[1] + fraction * (end[1] - start[1]), rel=0.0, abs=1e-12
    )

    connector = gm.shortest_line(probe, line)
    assert connector.space == line.space
    records = list(connector.coords)
    assert records[0] == (left.x, left.y)
    assert records[-1] == (right.x, right.y)
    # This oblique geodesic's midpoint is about 17 cm off the affine chord.
    # Require actual refinement, but not a particular number of stations.
    assert len(records) > 2
    for record in records[1:-1]:
        station = GEOD.inv(left.x, left.y, *record)[2]
        expected = GEOD.fwd(left.x, left.y, azimuth, station)[:2]
        assert GEOD.inv(*record, *expected)[2] <= WITNESS_GAP_METERS
    assert connector.length >= gometry_dist - 1e-9
    _assert_geodesic_distance(connector.length, best, 'refined Chart connector')


@pytest.mark.parametrize(
    ('start', 'end', 'probe'),
    [
        ((179.0, 0.0), (-179.0, 0.0), (180.0, 1.0)),
        ((179.0, -1.0), (-179.0, -1.0), (0.0, 0.0)),
    ],
    ids=['antimeridian-seam', 'near-antipodal-probe'],
)
def test_dense_seam_and_long_chart_edges_match_coarse_twins(
    start: tuple[float, float],
    end: tuple[float, float],
    probe: tuple[float, float],
) -> None:
    dense = _chart_edge_dense_line(start, end, 65)
    coarse = _subsample_line(dense, stride=8)
    point = gm.Point(*probe, space=gm.Space(crs=4326, model='chart'))
    assert len(list(dense.coords)) - 1 >= MIN_BVH_SEGMENTS
    expected = gm.distance(point, coarse)
    actual = gm.distance(point, dense)
    assert actual == pytest.approx(expected, rel=1e-8)
    assert gm.dwithin(point, dense, math.nextafter(max(expected, actual), math.inf))


def test_geodesic_dwithin_dense_ring_line_near_and_far() -> None:
    target = _dense_ring_line(0.0, 0.0, 0.5, 72)
    near = gm.Point(0.0, 0.0, space=gm.Space(crs=4326, model='chart'))
    far = gm.Point(10.0, 10.0, space=gm.Space(crs=4326, model='chart'))
    assert gm.dwithin(near, target, 100000.0)
    assert not gm.dwithin(far, target, 100000.0)


def test_geodesic_polygon_distance_and_dwithin_measure_filled_support() -> None:
    target = gm.box(-1.0, -1.0, 1.0, 1.0, space=gm.Space(crs=4326, model='chart'))
    inside = gm.Point(0.0, 0.0, space=gm.Space(crs=4326, model='chart'))
    outside = gm.Point(3.0, 0.0, space=gm.Space(crs=4326, model='chart'))
    expected = 222_638.98158654713
    assert gm.intersects(inside, target)
    assert gm.distance(inside, target) == 0.0
    assert gm.dwithin(inside, target, 0.0)
    assert not gm.intersects(outside, target)
    assert not gm.dwithin(outside, target, 0.0)
    _assert_geodesic_distance(gm.distance(outside, target), expected, 'outside polygon')
    assert not gm.dwithin(outside, target, expected - 0.01)
    assert gm.dwithin(outside, target, expected + 0.01)


def test_geodesic_polygon_nearest_points_and_shortest_line_return_chart_witnesses() -> (
    None
):
    target = gm.box(-1.0, -1.0, 1.0, 1.0, space=gm.Space(crs=4326, model='chart'))
    inside = gm.Point(0.0, 0.0, space=gm.Space(crs=4326, model='chart'))
    outside = gm.Point(3.0, 0.0, space=gm.Space(crs=4326, model='chart'))

    left, right = gm.nearest_points(outside, target)
    assert left.to_wkt() == outside.to_wkt()
    assert right.x == 1.0
    _assert_point_witness((outside.x, outside.y), right, (1.0, 0.0))
    shortest = gm.shortest_line(outside, target)
    assert list(shortest.coords) == [
        next(iter(left.coords)),
        next(iter(right.coords)),
    ]
    inside_left, inside_right = gm.nearest_points(inside, target)
    assert inside_left.to_wkt() == inside.to_wkt()
    assert inside_right.to_wkt() == inside.to_wkt()


def test_shortest_line_retains_witnesses_and_does_not_undercut_distance() -> None:
    first = gm.LineString(
        [(10.0, 20.0), (10.004, 20.003)], space=gm.Space(crs=4326, model='chart')
    )
    second = gm.LineString(
        [(10.0008, 19.9992), (10.0048, 20.0022)],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert first.length < 1000.0
    assert second.length < 1000.0

    left, right = gm.nearest_points(first, second)
    exact = GEOD.inv(left.x, left.y, right.x, right.y)[2]
    distance = gm.distance(first, second)
    shortest = gm.shortest_line(first, second)

    assert distance == pytest.approx(exact, abs=1e-9)
    assert shortest.length >= distance - 1e-9
    coordinates = list(shortest.coords)
    assert coordinates[0][:2] == pytest.approx((left.x, left.y), abs=1e-12)
    assert coordinates[-1][:2] == pytest.approx((right.x, right.y), abs=1e-12)


def test_geodesic_point_distance_to_polygon_hole_uses_hole_boundary() -> None:
    polygon_with_hole = gm.Polygon(
        [(-2, -2), (2, -2), (2, 2), (-2, 2), (-2, -2)],
        holes=[[(-1, -1), (-1, 1), (1, 1), (1, -1), (-1, -1)]],
        space=gm.Space(crs=4326, model='chart'),
    )
    hole_probe = gm.Point(0.0, 0.0, space=gm.Space(crs=4326, model='chart'))
    hole_distance = gm.distance(hole_probe, polygon_with_hole)
    _assert_geodesic_distance(
        hole_distance, 110574.38855779878, 'point to hole boundary'
    )
    assert not gm.dwithin(hole_probe, polygon_with_hole, 0.0)
    assert gm.dwithin(hole_probe, polygon_with_hole, hole_distance + 0.01)


def test_packed_geodesic_point_columns_measure_polygons() -> None:
    space = gm.Space(crs=4326, model='chart')
    target = gm.box(-1.0, -1.0, 1.0, 1.0, space=space)
    expected = 222_638.98158654713
    points = gm.points([0.0, 3.0], [0.0, 0.0], space=space)
    distances = gm.distance(points, target)
    assert distances[0] == 0.0
    _assert_geodesic_distance(distances[1], expected, 'packed point to polygon')
    assert gm.intersects(points, target).tolist() == [True, False]
    assert gm.dwithin(points, target, [0.0, 0.0]).tolist() == [True, False]
    assert gm.dwithin(points, target, [0.0, expected - 0.01]).tolist() == [True, False]


def test_geodesic_polygon_arrays_broadcast_against_a_point() -> None:
    space = gm.Space(crs=4326, model='chart')
    inside = gm.Point(0.0, 0.0, space=space)
    polygons = gm.GeometryArray(
        [
            gm.box(-1.0, -1.0, 1.0, 1.0, space=space),
            gm.box(4.0, -1.0, 6.0, 1.0, space=space),
        ],
        space=space,
    )
    expected = GEOD.inv(0.0, 0.0, 4.0, 0.0)[2]
    distances = gm.distance(polygons, inside)
    assert distances[0] == 0.0
    _assert_geodesic_distance(distances[1], expected, 'polygon array to point')
    assert gm.intersects(polygons, inside).tolist() == [True, False]
    assert gm.dwithin(polygons, inside, [0.0, 0.0]).tolist() == [True, False]
    assert gm.dwithin(polygons, inside, [0.0, expected - 0.01]).tolist() == [
        True,
        False,
    ]

    nearest_left, nearest_right = gm.nearest_points(polygons, inside)
    assert nearest_left[0].to_wkt() == inside.to_wkt()
    assert nearest_right[0].to_wkt() == inside.to_wkt()
    assert nearest_left[1].x == 4.0
    _assert_point_witness((inside.x, inside.y), nearest_left[1], (4.0, 0.0))
    assert nearest_right[1].to_wkt() == inside.to_wkt()
    lines = gm.shortest_line(polygons, inside)
    assert lines[0].to_wkt() == 'LINESTRING (0 0, 0 0)'
    assert list(lines[1].coords) == [
        next(iter(nearest_left[1].coords)),
        next(iter(nearest_right[1].coords)),
    ]


def test_fixed_polygon_nearest_and_shortest_line_broadcast_over_packed_points() -> None:
    space = gm.Space(crs=4326, model='chart')
    target = gm.box(-1.0, -1.0, 1.0, 1.0, space=space)
    points = gm.points([0.0, 3.0], [0.0, 0.0], space=space)
    inside = gm.Point(0.0, 0.0, space=space)
    outside = gm.Point(3.0, 0.0, space=space)
    assert gm.intersects(points, target).tolist() == [True, False]
    assert gm.dwithin(points, target, [0.0, 0.0]).tolist() == [True, False]
    nearest_left, nearest_right = gm.nearest_points(points, target)
    assert nearest_left[0].to_wkt() == inside.to_wkt()
    assert nearest_right[0].to_wkt() == inside.to_wkt()
    assert nearest_left[1].to_wkt() == outside.to_wkt()
    assert nearest_right[1].x == 1.0
    _assert_point_witness((outside.x, outside.y), nearest_right[1], (1.0, 0.0))
    lines = gm.shortest_line(points, target)
    assert lines[0].to_wkt() == 'LINESTRING (0 0, 0 0)'
    assert list(lines[1].coords) == [
        next(iter(nearest_left[1].coords)),
        next(iter(nearest_right[1].coords)),
    ]


def test_chart_hausdorff_measures_filled_rectangle_against_boundary() -> None:
    space = gm.Space(crs='+proj=longlat +R=1 +type=crs', model='chart')
    filled = gm.box(-1.0, -1.0, 1.0, 1.0, space=space)
    boundary = filled.boundary()
    max_error = 1e-6
    expected = math.pi / 180.0

    # Every rectangle point reaches a top or bottom edge along a meridian in at
    # most one degree. The center is one degree from every side, so the upper
    # bound is attained by an interior source point.
    actual = gm.hausdorff_distance(filled, boundary, max_error=max_error)
    assert actual >= expected - max_error
    assert actual <= expected + max_error

    empty_target = gm.from_wkt('POLYGON EMPTY', space=space)
    assert gm.hausdorff_distance(empty_target, empty_target) == math.inf


def test_packed_geodesic_polygon_dwithin_still_validates_latitudes() -> None:
    space = gm.Space(crs=4326, model='chart')
    inside = gm.Point(0.0, 0.0, space=space)
    with pytest.raises(gm.GeometryError, match='invalid longitude/latitude'):
        gm.dwithin(gm.points([0.0], [95.0], space=space), inside, [math.inf])


def test_planar_polygon_distance_contract_is_unchanged() -> None:
    planar = gm.Space(crs=4326, model='planar')
    target = gm.box(-1.0, -1.0, 1.0, 1.0, space=planar)
    inside = gm.Point(0.0, 0.0, space=planar)
    assert gm.distance(inside, target, metric='cartesian') == 0.0
    assert gm.dwithin(inside, target, 0.0, metric='cartesian')


def test_dwithin_infinity_keeps_missing_and_empty_rows() -> None:
    """An infinite threshold does not drop non-live or empty array rows."""
    rows = gm.GeometryArray([
        gm.Point(0.0, 0.0),
        None,
        gm.from_wkt('POINT EMPTY'),
    ])
    result = gm.dwithin(rows, gm.Point(1.0, 1.0), math.inf)
    assert result.tolist() == [True, False, False]
    assert gm.dwithin(gm.from_wkt('POINT EMPTY'), gm.Point(1.0, 1.0), math.inf) is False

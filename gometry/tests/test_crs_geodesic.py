"""CRS behavior — geodesic distances, chart-edge measures, transforms,
best-UTM selection, runtime config, cache info, and PROJ authority metadata.
"""

import math
import operator
from collections.abc import Callable
from fractions import Fraction
from itertools import pairwise
from typing import Literal, cast

import gometry as gm
import numpy as np
import pytest

from tests._support import (
    EAST_DEGREE_SOUTH_LATITUDE_CRS,
    WEST_RADIAN_SOUTH_GRAD_CRS,
    chart_parallel_length,
    chart_rectangle_perimeter,
    chart_zone_area,
)

shapely = pytest.importorskip(
    'shapely', reason='shapely is an optional oracle dependency'
)
pyproj = pytest.importorskip('pyproj', reason='pyproj is an optional oracle dependency')
Geod = pyproj.Geod

GEOD = Geod(ellps='WGS84')
GRAD_CRS = """GEOGCRS["WGS 84 grad",
 DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],
 PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],
 CS[ellipsoidal,2],
 AXIS["Longitude",east,ORDER[1],ANGLEUNIT["grad",0.015707963267948967]],
 AXIS["Latitude",north,ORDER[2],ANGLEUNIT["grad",0.015707963267948967]]]"""
LONG_PARALLEL_WEST = -0.463_147_336_714_631_5
LONG_PARALLEL_EAST = 6.463_147_336_714_631_5
LONG_PARALLEL_SOUTH = 39.0
LONG_PARALLEL_NORTH = 39.2


def _assert_offset_boundary_accuracy(
    offset: gm.LineString | gm.MultiLineString,
    footprint: gm.Geometry,
    metric: gm.Sphere | None,
    tolerance: float,
) -> None:
    """Compare sampled degree-Chart chords with an independent buffer rendering."""
    parts = [offset] if isinstance(offset, gm.LineString) else list(offset)
    samples = []
    for part in parts:
        coordinates = list(part.coords)
        for first, last in pairwise(coordinates):
            longitude_delta = last[0] - first[0]
            if abs(longitude_delta) > 180.0:
                longitude_delta -= math.copysign(360.0, longitude_delta)
            samples.extend(
                (
                    first[0] + fraction * longitude_delta,
                    first[1] + fraction * (last[1] - first[1]),
                )
                for fraction in (0.0, 0.25, 0.5, 0.75)
            )
        if coordinates:
            samples.append(coordinates[-1][:2])
    assert samples
    points = gm.points(
        [point[0] for point in samples],
        [point[1] for point in samples],
        space=offset.space,
    )
    # Independent renderings can each deviate by the requested positional
    # target; their literal chords need not coincide exactly.
    near_boundary = gm.dwithin(
        points, footprint.boundary(), 2.0 * tolerance, metric=metric
    )
    np.testing.assert_array_equal(near_boundary, np.ones(len(samples), dtype=bool))


def _six_hundred_kilometer_parallel() -> gm.Polygon:
    return gm.Polygon(
        [
            (LONG_PARALLEL_WEST, LONG_PARALLEL_SOUTH),
            (LONG_PARALLEL_EAST, LONG_PARALLEL_SOUTH),
            (LONG_PARALLEL_EAST, LONG_PARALLEL_NORTH),
            (LONG_PARALLEL_WEST, LONG_PARALLEL_NORTH),
            (LONG_PARALLEL_WEST, LONG_PARALLEL_SOUTH),
        ],
        space=gm.Space(crs=4326),
    )


def _golden_extremum(
    function: Callable[[float], float],
    lower: float,
    upper: float,
    *,
    maximum: bool = False,
) -> tuple[float, float]:
    ratio = (math.sqrt(5.0) - 1.0) / 2.0
    left = upper - ratio * (upper - lower)
    right = lower + ratio * (upper - lower)
    evaluate = (lambda value: -function(value)) if maximum else function
    left_value = evaluate(left)
    right_value = evaluate(right)
    for _ in range(72):
        if left_value <= right_value:
            upper, right, right_value = right, left, left_value
            left = upper - ratio * (upper - lower)
            left_value = evaluate(left)
        else:
            lower, left, left_value = left, right, right_value
            right = lower + ratio * (upper - lower)
            right_value = evaluate(right)
    parameter, value = (
        (left, left_value) if left_value <= right_value else (right, right_value)
    )
    return parameter, -value if maximum else value


def _near_pole_directed_reference(
    source: tuple[tuple[float, float], tuple[float, float]],
    target: tuple[tuple[float, float], tuple[float, float]],
    source_samples: int,
    target_samples: int,
) -> float:
    target_parameters = np.linspace(0.0, 1.0, target_samples + 1)
    target_longitudes = target[0][0] + (target[1][0] - target[0][0]) * target_parameters
    target_latitudes = target[0][1] + (target[1][1] - target[0][1]) * target_parameters

    def interpolate(
        edge: tuple[tuple[float, float], tuple[float, float]],
        parameter: float,
    ) -> tuple[float, float]:
        return (
            edge[0][0] + (edge[1][0] - edge[0][0]) * parameter,
            edge[0][1] + (edge[1][1] - edge[0][1]) * parameter,
        )

    def nearest_target(point: tuple[float, float]) -> tuple[float, float]:
        _, _, grid_distances = GEOD.inv(
            np.full(target_samples + 1, point[0]),
            np.full(target_samples + 1, point[1]),
            target_longitudes,
            target_latitudes,
        )
        minima = [
            index
            for index in range(target_samples + 1)
            if grid_distances[index]
            <= (grid_distances[index - 1] if index else math.inf)
            and grid_distances[index]
            <= (grid_distances[index + 1] if index < target_samples else math.inf)
        ]

        def distance(parameter: float) -> float:
            longitude, latitude = interpolate(target, parameter)
            return GEOD.inv(point[0], point[1], longitude, latitude)[2]

        candidates = [
            (0.0, float(grid_distances[0])),
            (1.0, float(grid_distances[-1])),
        ]
        for index in minima:
            lo = max(0, index - 1) / target_samples
            hi = min(target_samples, index + 1) / target_samples
            if lo < hi:
                candidates.append(_golden_extremum(distance, lo, hi))
        return min(candidates, key=operator.itemgetter(1))

    parameters = np.linspace(0.0, 1.0, source_samples + 1)
    distances = [
        nearest_target(interpolate(source, float(parameter)))[1]
        for parameter in parameters
    ]
    candidates = [(0.0, distances[0]), (1.0, distances[-1])]

    def distance(parameter: float) -> float:
        return nearest_target(interpolate(source, parameter))[1]

    if distances[0] >= distances[1]:
        candidates.append(
            _golden_extremum(distance, 0.0, 1.0 / source_samples, maximum=True)
        )
    candidates.extend(
        _golden_extremum(
            distance,
            (index - 1) / source_samples,
            (index + 1) / source_samples,
            maximum=True,
        )
        for index in range(1, source_samples)
        if (
            distances[index] >= distances[index - 1]
            and distances[index] >= distances[index + 1]
        )
    )
    if distances[-1] >= distances[-2]:
        candidates.append(
            _golden_extremum(
                distance,
                (source_samples - 1) / source_samples,
                1.0,
                maximum=True,
            )
        )
    return max(candidates, key=operator.itemgetter(1))[1]


def _projected_chart_outline(
    geometry: gm.Geometry,
    local: gm.CRS,
) -> shapely.Geometry:
    chart_densified = geometry.segmentize(250.0)
    return shapely.from_wkt(
        chart_densified.to_space(gm.Space(crs=local, model='planar')).to_wkt()
    )


def _distance_to_long_parallel_boundary(longitude: float, latitude: float) -> float:
    clamped_longitude = min(
        LONG_PARALLEL_EAST,
        max(LONG_PARALLEL_WEST, longitude),
    )
    closest = min(
        GEOD.inv(
            longitude,
            latitude,
            clamped_longitude,
            LONG_PARALLEL_SOUTH,
        )[2],
        GEOD.inv(
            longitude,
            latitude,
            clamped_longitude,
            LONG_PARALLEL_NORTH,
        )[2],
    )
    for meridian in (LONG_PARALLEL_WEST, LONG_PARALLEL_EAST):
        low, high = LONG_PARALLEL_SOUTH, LONG_PARALLEL_NORTH
        for _ in range(44):
            left = low + (high - low) / 3.0
            right = high - (high - low) / 3.0
            if (
                GEOD.inv(longitude, latitude, meridian, left)[2]
                < GEOD.inv(
                    longitude,
                    latitude,
                    meridian,
                    right,
                )[2]
            ):
                high = right
            else:
                low = left
        closest = min(
            closest,
            GEOD.inv(longitude, latitude, meridian, low)[2],
            GEOD.inv(longitude, latitude, meridian, LONG_PARALLEL_SOUTH)[2],
            GEOD.inv(longitude, latitude, meridian, LONG_PARALLEL_NORTH)[2],
        )
    return closest


def _custom_geographic_crs(flattening: float) -> str:
    return f'+proj=longlat +a=6378137 +f={flattening:.17g} +type=crs'


def _native_geographic_xy(
    frame: str,
    longitude_degrees: float,
    latitude_degrees: float,
) -> tuple[float, float]:
    match frame:
        case 'degree':
            return longitude_degrees, latitude_degrees
        case 'south-degree':
            return longitude_degrees, -latitude_degrees
        case 'west-radian-south-grad':
            return (
                -math.radians(longitude_degrees),
                -latitude_degrees * 10.0 / 9.0,
            )
        case 'grad':
            return longitude_degrees * 10.0 / 9.0, latitude_degrees * 10.0 / 9.0
    raise AssertionError(f'unknown geographic test frame: {frame}')


@pytest.mark.parametrize(
    'flattening',
    [0.0, 0.02],
    ids=['sphere', 'oblate-boundary'],
)
def test_geodesic_series_domain_boundaries_reach_each_metric_path(
    flattening: float,
) -> None:
    crs = _custom_geographic_crs(flattening)
    geodesic = gm.CRS(crs)
    assert geodesic.ellipsoid is not None
    assert float(geodesic.ellipsoid['inverse_flattening']) == pytest.approx(
        0.0 if flattening == 0.0 else 1.0 / flattening
    )
    start = gm.Point(0.0, 0.0, space=gm.Space(crs=crs))
    end = gm.Point(1.0, 0.0, space=gm.Space(crs=crs))
    line = gm.LineString([(0.0, 0.0), (1.0, 0.0)], space=gm.Space(crs=crs))
    crossing = gm.LineString([(0.5, -1.0), (0.5, 1.0)], space=gm.Space(crs=crs))

    distance = gm.distance(start, end)
    assert distance > 0.0
    direct = start.destination(90.0, distance)
    assert direct.x == pytest.approx(1.0)
    assert direct.y == pytest.approx(0.0)
    assert gm.distance(start, line) == 0.0
    assert gm.dwithin(start, line, 0.0)
    assert gm.intersects(line, crossing)
    assert gm.nearest_points(start, line)[0].to_wkt() == start.to_wkt()
    assert gm.hausdorff_distance(start, end) == pytest.approx(distance)
    parallel = gm.LineString([(0.0, 60.0), (1.0, 60.0)], space=gm.Space(crs=crs))
    assert parallel.length == pytest.approx(
        chart_parallel_length(60.0, 1.0, semi_major=6_378_137.0, flattening=flattening),
        rel=1e-15,
    )
    box = gm.box(0.0, 0.0, 1.0, 1.0, space=gm.Space(crs=crs))
    assert box.area == pytest.approx(
        chart_zone_area(
            0.0,
            1.0,
            0.0,
            1.0,
            semi_major=6_378_137.0,
            flattening=flattening,
        ),
        rel=1e-13,
    )


def test_geodesic_parallel_proximity_is_not_segment_contact() -> None:
    left = gm.LineString([(-1.0, 0.0), (1.0, 0.0)], space=gm.Space(crs=4326))
    right = gm.LineString([(-1.0, 1e-14), (1.0, 1e-14)], space=gm.Space(crs=4326))

    distance = gm.distance(left, right)

    assert distance > 0.0
    assert not gm.dwithin(left, right, 0.0)
    first, second = gm.nearest_points(left, right)
    assert first.to_wkt() != second.to_wkt()


def test_huge_longitude_chart_position_matches_distance_and_dwithin() -> None:
    space = gm.Space(crs=4326, model='chart')
    line = gm.LineString([(1e18, 0.0), (0.0, 0.0)], space=space)
    point = gm.Point(48.0, 0.0, space=space)
    expected_endpoint_distance = 6_378_137.0 * math.radians(48.0)

    assert gm.distance(line, point) == pytest.approx(
        expected_endpoint_distance, abs=1e-8
    )
    assert not gm.dwithin(line, point, 1.0)
    assert not gm.dwithin(line, point, expected_endpoint_distance - 1.0)
    assert gm.dwithin(line, point, expected_endpoint_distance + 1.0)


def test_huge_longitude_conditioned_curve_keeps_distance_and_nearest_on_section() -> (
    None
):
    space = gm.Space(crs=4326, model='chart')
    curve = gm.LineString([(1e18, -80.0), (0.0, 0.0)], space=space)
    query = gm.Point(48.0, 0.0, space=space)
    expected_endpoint_distance = 6_378_137.0 * math.radians(48.0)

    assert gm.distance(curve, query) == pytest.approx(
        expected_endpoint_distance, abs=1e-8
    )
    assert not gm.dwithin(curve, query, 1.0)
    line_witness, query_witness = gm.nearest_points(curve, query)
    assert line_witness.to_wkt() == 'POINT (0 0)'
    assert query_witness.to_wkt() == 'POINT (48 0)'
    assert gm.distance(line_witness, query_witness) == pytest.approx(
        expected_endpoint_distance, abs=1e-8
    )


def test_planar_huge_longitude_retains_its_literal_measured_path() -> None:
    space = gm.Space(crs=4326, model='planar')
    line = gm.LineString([(1e18, 0.0), (0.0, 0.0)], space=space)
    point = gm.Point(48.0, 0.0, space=space)

    assert gm.intersects(line, point)
    assert gm.distance(line, point) == 0.0
    assert gm.dwithin(line, point, 0.0)
    first, second = gm.nearest_points(line, point)
    assert gm.covers(line, first)
    assert gm.distance(first, point) == 0.0
    assert second == point


def test_geodesic_zero_length_line_retains_point_support() -> None:
    line = gm.LineString([(0.0, 0.0), (0.0, 0.0)], space=gm.Space(crs=4326))
    point = gm.Point(0.0, 0.0, space=gm.Space(crs=4326))

    assert gm.distance(line, point) == 0.0
    assert gm.dwithin(line, point, 0.0)
    first, second = gm.nearest_points(line, point)
    assert first.to_wkt() == second.to_wkt()


def test_geodesic_periodic_zero_edge_uses_point_support_without_resplitting() -> None:
    seam = gm.LineString([(-180.0, 0.0), (180.0, 0.0)], space=gm.Space(crs=4326))
    meridian = gm.LineString([(-180.0, -1.0), (-180.0, 1.0)], space=gm.Space(crs=4326))

    assert gm.distance(seam, meridian) == 0.0
    assert gm.dwithin(seam, meridian, 0.0)


def test_geodesic_positive_infinite_dwithin_does_not_force_distance_resolution() -> (
    None
):
    left = gm.Point(0.0, 0.0, space=gm.Space(crs=4326))
    right = gm.Point(180.0, 0.0, space=gm.Space(crs=4326))

    assert gm.dwithin(left, right, math.inf)


def test_south_degree_dwithin_resolves_an_attained_endpoint_distance() -> None:
    longitude = 70.441_298_519_018_83
    latitude = -63.870_640_325_120_85
    query_latitude = -63.870_640_324_879_425
    source = gm.LineString(
        [(longitude, -latitude), (longitude + 0.5, -latitude)],
        space=gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS),
    )
    query = gm.Point(
        longitude, -query_latitude, space=gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS)
    )
    endpoint_distance = GEOD.inv(
        longitude,
        query_latitude,
        longitude,
        latitude,
    )[2]

    assert gm.dwithin(query, source, endpoint_distance, unit='meters')


@pytest.mark.parametrize(
    ('crs', 'native'),
    [
        pytest.param(4326, lambda x, y: (x, y), id='east-north-degree'),
        pytest.param(
            EAST_DEGREE_SOUTH_LATITUDE_CRS,
            lambda x, y: (x, -y),
            id='east-south-degree',
        ),
        pytest.param(
            WEST_RADIAN_SOUTH_GRAD_CRS,
            lambda x, y: (-math.radians(x), -y / 90.0 * 100.0),
            id='west-radian-south-grad',
        ),
    ],
)
def test_native_physical_threshold_uses_the_attained_metric_value(
    crs: int | str,
    native: Callable[[float, float], tuple[float, float]],
) -> None:
    longitude = 70.441_298_519_018_83
    latitude = -63.870_640_325_120_85
    query_latitude = -63.870_640_324_879_425
    space = gm.Space(crs=crs)
    start = native(longitude, latitude)
    end = native(longitude + 0.5, latitude)
    query_xy = native(longitude, query_latitude)
    source = gm.LineString([start, end], space=space)
    endpoint = gm.Point(*start, space=space)
    query = gm.Point(*query_xy, space=space)
    attained = gm.distance(query, endpoint, unit='meters')
    assert attained > 0.0
    assert attained == pytest.approx(
        GEOD.inv(longitude, query_latitude, longitude, latitude)[2], abs=1e-8
    )

    # The shared meridian attains the endpoint minimum on this parallel.
    # The threshold belongs to the admitted native inputs' metric evaluation;
    # agreement with another inverse implementation is not exact-real identity.
    assert gm.distance(query, source, unit='meters') == attained
    assert gm.dwithin(query, source, attained, unit='meters')
    assert gm.dwithin(source, query, attained, unit='meters')
    assert gm.dwithin(
        query, gm.LineString([end, start], space=space), attained, unit='meters'
    )
    assert gm.dwithin(endpoint, source, 0.0, unit='meters')
    assert not gm.dwithin(query, source, 0.0, unit='meters')

    # A curve-pair query uses the same attained rule through the source frontier.
    away = gm.LineString(
        [query_xy, native(longitude, query_latitude + 0.001)], space=space
    )
    assert gm.dwithin(away, source, attained, unit='meters')
    assert gm.dwithin(
        away, gm.MultiPoint([start], space=space), attained, unit='meters'
    )

    miss_xy = native(longitude, latitude + 0.0001)
    miss = gm.Point(*miss_xy, space=space)
    assert not gm.dwithin(miss, source, 1.0, unit='meters')
    queries = gm.points(
        [query_xy[0], miss_xy[0], start[0]],
        [query_xy[1], miss_xy[1], start[1]],
        space=space,
    )
    np.testing.assert_array_equal(
        gm.dwithin(queries, source, [attained, 1.0, 0.0], unit='meters'),
        [True, False, True],
    )


def test_geodesic_positive_infinite_dwithin_broadcasts_over_array_operands() -> None:
    left = gm.points([0.0, 1.0], [0.0, 0.0], space=gm.Space(crs=4326))
    right = gm.Point(180.0, 0.0, space=gm.Space(crs=4326))
    empty = gm.LineString([], space=gm.Space(crs=4326))

    assert gm.dwithin(left, right, math.inf).tolist() == [True, True]
    assert gm.dwithin(left, right, [math.inf, math.inf]).tolist() == [True, True]
    assert gm.dwithin(left, empty, math.inf).tolist() == [False, False]


def test_positive_infinite_dwithin_preserves_many_to_many_missing_and_empty_rows() -> (
    None
):
    left = gm.GeometryArray([
        gm.Point(0.0, 0.0, space=gm.Space(crs=4326)),
        None,
        gm.from_wkt('POINT EMPTY', crs=4326),
    ])
    right = gm.GeometryArray([
        gm.Point(180.0, 0.0, space=gm.Space(crs=4326)),
        gm.Point(1.0, 0.0, space=gm.Space(crs=4326)),
        gm.Point(2.0, 0.0, space=gm.Space(crs=4326)),
    ])

    assert gm.dwithin(left, right, math.inf).tolist() == [True, False, False]
    assert gm.dwithin(left, right, [math.inf, math.inf, math.inf]).tolist() == [
        True,
        False,
        False,
    ]


@pytest.mark.parametrize('bad', [math.nan, -math.inf, -1.0])
def test_dwithin_rejects_nan_negative_infinity_and_negative_thresholds(
    bad: float,
) -> None:
    left = gm.Point(0.0, 0.0, space=gm.Space(crs=4326))
    right = gm.Point(1.0, 0.0, space=gm.Space(crs=4326))
    rows = gm.points([0.0, 1.0], [0.0, 0.0], space=gm.Space(crs=4326))

    with pytest.raises(gm.GeometryError, match='non-negative finite'):
        gm.dwithin(left, right, bad)
    with pytest.raises(gm.GeometryError, match='non-negative finite'):
        gm.dwithin(rows, right, [0.0, bad])


@pytest.mark.parametrize('radius', [1.0, 1e8, 1e9, 1e12])
def test_geodesic_hausdorff_gap_scales_with_radius(radius: float) -> None:
    crs = f'+proj=longlat +a={radius!r} +b={radius!r} +type=crs'
    source = gm.LineString([(-1.0, 0.0), (1.0, 0.0)], space=gm.Space(crs=crs))
    target = gm.Point(0.0, 90.0, space=gm.Space(crs=crs))

    assert gm.hausdorff_distance(source, target) == pytest.approx(
        math.pi * radius / 2.0,
        rel=2e-15,
    )


def test_geographic_hausdorff_uses_chart_edges_across_scalar_and_gathered_rows() -> (
    None
):
    source = gm.LineString([(0.0, 85.0), (179.0, 85.0)], space=gm.Space(crs=4326))
    target = gm.Point(10.0, 89.9, space=gm.Space(crs=4326))
    # The independent PyProj geodesic inverse samples the stored parallel edge;
    # its farthest point is the 179-degree endpoint for this fixed fixture.
    expected = max(
        GEOD.inv(10.0, 89.9, 179.0 * index / 4_000.0, 85.0)[2] for index in range(4_001)
    )
    assert expected == pytest.approx(569_423.751_409_724, abs=1e-6)

    scalar = gm.hausdorff_distance(source, target)
    assert abs(scalar - expected) <= 0.010000_001

    sources = gm.GeometryArray([source, None, source])
    targets = gm.GeometryArray([target, target, target])
    values = gm.hausdorff_distance(sources, targets)
    assert abs(values[0] - expected) <= 0.010000_001
    assert math.isnan(values[1])
    assert abs(values[2] - expected) <= 0.010000_001

    gathered = gm.hausdorff_distance(sources[[2, 1, 0]], targets[[2, 1, 0]])
    assert abs(gathered[0] - expected) <= 0.010000_001
    assert math.isnan(gathered[1])
    assert abs(gathered[2] - expected) <= 0.010000_001


@pytest.mark.parametrize(
    ('frame_name', 'crs'),
    [
        pytest.param('degree', 4326, id='east-degree'),
        pytest.param('south-degree', EAST_DEGREE_SOUTH_LATITUDE_CRS, id='south-degree'),
        pytest.param(
            'west-radian-south-grad',
            WEST_RADIAN_SOUTH_GRAD_CRS,
            id='west-radian-south-grad',
        ),
        pytest.param('grad', GRAD_CRS, id='400-grad-period'),
    ],
)
def test_parallel_copy_hausdorff_tracks_native_frame_perturbations(
    frame_name: str,
    crs: object,
) -> None:
    expected = GEOD.inv(10.0, 60.0, 10.0, 60.01)[2]
    for name, longitude_offset, one_ulp in [
        ('exact', 0.0, False),
        ('one ULP', 0.0, True),
        ('1e-9 degree', 1.0e-9, False),
        ('1e-6 degree', 1.0e-6, False),
    ]:
        source_coordinates = [
            _native_geographic_xy(frame_name, longitude, 60.0)
            for longitude in (10.0, 12.5)
        ]
        target_coordinates = []
        for longitude in (10.0 + longitude_offset, 12.5 + longitude_offset):
            x, y = _native_geographic_xy(frame_name, longitude, 60.01)
            if one_ulp:
                x = math.nextafter(x, math.inf)
            target_coordinates.append((x, y))
        source = gm.LineString(source_coordinates, space=gm.Space(crs=crs))
        target = gm.LineString(target_coordinates, space=gm.Space(crs=crs))

        actual = gm.hausdorff_distance(source, target)

        assert abs(actual - expected) <= 0.010000_001, (
            f'{frame_name} {name}: {actual} vs {expected}'
        )


def test_geographic_hausdorff_handles_near_pole_offset_edges() -> None:
    source_coordinates = [(170.0, 89.9), (190.0, 89.91)]
    target_coordinates = [(170.000_001, 89.900_01), (190.000_001, 89.910_01)]
    source = gm.LineString(source_coordinates, space=gm.Space(crs=4326))
    target = gm.LineString(target_coordinates, space=gm.Space(crs=4326))

    coarse = max(
        _near_pole_directed_reference(source_coordinates, target_coordinates, 128, 256),
        _near_pole_directed_reference(target_coordinates, source_coordinates, 128, 256),
    )
    fine = max(
        _near_pole_directed_reference(
            source_coordinates, target_coordinates, 512, 1024
        ),
        _near_pole_directed_reference(
            target_coordinates, source_coordinates, 512, 1024
        ),
    )
    assert abs(fine - coarse) <= 1.0e-8

    actual = gm.hausdorff_distance(source, target)

    assert abs(actual - fine) <= 0.01, f'{actual} vs independent Karney oracle {fine}'


def test_geographic_hausdorff_keeps_endpoint_candidate_distances() -> None:
    source_line = gm.LineString([(10.5, 60.0), (11.5, 60.0)], space=gm.Space(crs=4326))
    candidate_line = gm.LineString(
        [(10.0, 60.01), (12.0, 60.01)], space=gm.Space(crs=4326)
    )
    endpoints = [
        gm.Point(10.5, 60.0, space=gm.Space(crs=4326)),
        gm.Point(11.5, 60.0, space=gm.Space(crs=4326)),
    ]
    source = gm.GeometryCollection(
        [source_line, candidate_line, *endpoints], space=gm.Space(crs=4326)
    )
    target = gm.GeometryCollection(
        [candidate_line, *endpoints], space=gm.Space(crs=4326)
    )
    expected = GEOD.inv(10.5, 60.0, 10.5, 60.01)[2]

    assert abs(gm.hausdorff_distance(source, target) - expected) <= 0.01


def test_geographic_hausdorff_refreshes_mappings_at_shared_and_clipped_endpoints() -> (
    None
):
    source = gm.LineString([(10.0, 60.0), (12.5, 60.0)], space=gm.Space(crs=4326))
    expected_parallel_gap = GEOD.inv(10.0, 60.0, 10.0, 60.01)[2]
    resegmented_reversed_target = gm.MultiLineString(
        [[(11.25, 60.01), (12.5, 60.01)], [(11.25, 60.01), (10.0, 60.01)]],
        space=gm.Space(crs=4326),
    )
    shared_endpoint_target = gm.GeometryCollection(
        [
            gm.Point(10.0, 60.0, space=gm.Space(crs=4326)),
            gm.LineString([(10.0, 60.01), (12.5, 60.01)], space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )

    for target in (resegmented_reversed_target, shared_endpoint_target):
        assert (
            abs(gm.hausdorff_distance(source, target) - expected_parallel_gap) <= 0.01
        )

    short_source = gm.LineString([(10.5, 60.0), (11.5, 60.0)], space=gm.Space(crs=4326))
    long_target = gm.LineString(
        [(10.0, 60.01), (12.0, 60.01)], space=gm.Space(crs=4326)
    )
    source_with_target_support = gm.GeometryCollection(
        [short_source, long_target], space=gm.Space(crs=4326)
    )
    interior_mapping_gap = GEOD.inv(10.5, 60.0, 10.5, 60.01)[2]
    assert (
        abs(
            gm.hausdorff_distance(source_with_target_support, long_target)
            - interior_mapping_gap
        )
        <= 0.01
    )

    clipped_source = gm.LineString(
        [(9.5, 60.0), (13.0, 60.0)], space=gm.Space(crs=4326)
    )
    clipped_target = gm.LineString(
        [(10.0, 60.01), (12.5, 60.01)], space=gm.Space(crs=4326)
    )
    clipped_expected = max(
        GEOD.inv(9.5, 60.0, 10.0, 60.01)[2],
        GEOD.inv(13.0, 60.0, 12.5, 60.01)[2],
    )
    assert (
        abs(gm.hausdorff_distance(clipped_source, clipped_target) - clipped_expected)
        <= 0.01
    )


def test_geographic_hausdorff_supports_periodic_and_pole_edge_families() -> None:
    meridian_gap = GEOD.inv(10.0, 60.0, 10.0, 60.01)[2]
    periodic_pairs = [
        (
            gm.LineString([(179.0, 60.0), (-179.0, 60.0)], space=gm.Space(crs=4326)),
            gm.LineString([(179.0, 60.01), (-179.0, 60.01)], space=gm.Space(crs=4326)),
        ),
        (
            gm.LineString([(370.0, 60.0), (372.5, 60.0)], space=gm.Space(crs=4326)),
            gm.LineString([(10.0, 60.01), (12.5, 60.01)], space=gm.Space(crs=4326)),
        ),
        (
            gm.LineString([(10.0, 60.0), (370.0, 60.0)], space=gm.Space(crs=4326)),
            gm.LineString([(10.0, 60.01), (370.0, 60.01)], space=gm.Space(crs=4326)),
        ),
    ]
    for source, target in periodic_pairs:
        assert abs(gm.hausdorff_distance(source, target) - meridian_gap) <= 0.01

    grad_circle_source = gm.LineString(
        [(10.0, 200.0 / 3.0), (410.0, 200.0 / 3.0)], space=gm.Space(crs=GRAD_CRS)
    )
    grad_circle_target = gm.LineString(
        [(10.0, 200.0 / 3.0 + 1.0 / 90.0), (410.0, 200.0 / 3.0 + 1.0 / 90.0)],
        space=gm.Space(crs=GRAD_CRS),
    )
    expected_grad_gap = GEOD.inv(9.0, 60.0, 9.0, 60.01)[2]
    assert (
        abs(
            gm.hausdorff_distance(grad_circle_source, grad_circle_target)
            - expected_grad_gap
        )
        <= 0.01
    )

    pole_source = gm.LineString([(10.0, 89.99), (20.0, 90.0)], space=gm.Space(crs=4326))
    pole_target = gm.Point(0.0, 90.0, space=gm.Space(crs=4326))
    pole_expected = GEOD.inv(10.0, 89.99, 0.0, 90.0)[2]
    assert abs(gm.hausdorff_distance(pole_source, pole_target) - pole_expected) <= 0.01

    no_pole_witness_target = gm.Point(0.0, 0.0, space=gm.Space(crs=4326))
    no_pole_witness_expected = GEOD.inv(0.0, 0.0, 0.0, 90.0)[2]
    assert (
        abs(
            gm.hausdorff_distance(pole_source, no_pole_witness_target)
            - no_pole_witness_expected
        )
        <= 0.01
    )


@pytest.mark.parametrize('flattening', [0.0, 0.02], ids=['sphere', 'oblate'])
def test_parallel_copy_hausdorff_matches_custom_ellipsoid_oracle(
    flattening: float,
) -> None:
    crs = _custom_geographic_crs(flattening)
    source = gm.LineString([(10.0, 60.0), (12.5, 60.0)], space=gm.Space(crs=crs))
    target = gm.LineString(
        [(10.000001, 60.01), (12.500001, 60.01)], space=gm.Space(crs=crs)
    )
    oracle = pyproj.Geod(a=6_378_137.0, f=flattening)
    expected = oracle.inv(10.0, 60.0, 10.0, 60.01)[2]

    assert abs(gm.hausdorff_distance(source, target) - expected) <= 0.01


def test_geographic_hausdorff_measures_the_input_selected_half_period() -> None:
    space = gm.Space(crs='+proj=longlat +R=6378137 +type=crs', model='chart')
    source = gm.LineString([(0.0, 0.0), (180.0, 0.0)], space=space)
    target = gm.Point(90.0, 1.0, space=space)

    # The endpoints are π/2 from the target on this sphere; every other
    # source point is nearer. Use the geographic controls' centimetre allowance.
    expected = math.pi * 6_378_137.0 / 2.0
    assert gm.hausdorff_distance(source, target) == pytest.approx(
        expected, rel=0.0, abs=0.01
    )


@pytest.mark.parametrize('max_error', [None, 1.0, 0.01, 0.0])
def test_geographic_hausdorff_accepts_physical_accuracy_targets(
    max_error: float | None,
) -> None:
    space = gm.Space(crs=4326, model='chart')
    source = gm.LineString([(0.0, 85.0), (179.0, 85.0)], space=space)
    target = gm.Point(10.0, 89.9, space=space)
    expected = GEOD.inv(10.0, 89.9, 179.0, 85.0)[2]
    actual = gm.hausdorff_distance(source, target, max_error=max_error)
    assert abs(actual - expected) <= max(max_error or 0.0, 0.01)


@pytest.mark.parametrize(
    'flattening',
    [
        math.nextafter(0.02, math.inf),
        0.1,
        0.9,
    ],
    ids=['oblate-adjacent', 'wide-oblate', 'wide-oblate-extreme'],
)
def test_geodesic_series_domain_rejection_is_shared_across_entry_points(
    flattening: float,
) -> None:
    crs = _custom_geographic_crs(flattening)
    expected = r'order-six binary64 series domain \|f\| <= 0\.02'
    start = gm.Point(0.0, 0.0, space=gm.Space(crs=crs))
    end = gm.Point(1.0, 0.0, space=gm.Space(crs=crs))
    line = gm.LineString([(0.0, 0.0), (1.0, 0.0)], space=gm.Space(crs=crs))
    crossing = gm.LineString([(0.5, -1.0), (0.5, 1.0)], space=gm.Space(crs=crs))
    far_line = gm.LineString([(0.0, 2.0), (1.0, 2.0)], space=gm.Space(crs=crs))
    operations = [
        ('bearing', lambda: gm.bearing(start, end)),
        ('destination', lambda: start.destination(90.0, 1000.0)),
        (
            'point between',
            lambda: gm.point_between(start, end, 0.5, normalized=True),
        ),
        ('line length', lambda: line.length),
        ('distance', lambda: gm.distance(start, end)),
        ('dwithin', lambda: gm.dwithin(line, far_line, 1.0)),
        # The public overlay `intersection` is topology-only. A crossing
        # distance forces the geodesic segment-intersection owner.
        ('segment intersection', lambda: gm.distance(line, crossing)),
        ('nearest', lambda: gm.nearest_points(line, far_line)),
        ('hausdorff', lambda: gm.hausdorff_distance(line, far_line)),
    ]

    messages = []
    for name, operation in operations:
        with pytest.raises(gm.CRSError, match=expected) as error:
            operation()
        messages.append((name, str(error.value)))

    message = messages[0][1]
    assert all(operation_message == message for _, operation_message in messages)


def test_chart_edge_length_is_symmetric_near_the_poles() -> None:
    near_pole = math.nextafter(90.0, 0.0)
    north = gm.LineString([(0.0, 90.0), (90.0, near_pole)], space=gm.Space(crs=4326))
    south = gm.LineString([(0.0, -90.0), (90.0, -near_pole)], space=gm.Space(crs=4326))

    # At this polar distance the limiting ellipsoid metric gives the integral
    # a/(1-f) * delta * integral_0^1 sqrt(1 + (pi*t/2)^2) dt.
    k = math.pi / 2.0
    delta = math.radians(90.0 - near_pole)
    radius = 6_378_137.0 / (1.0 - 1.0 / 298.257_223_563)
    expected = radius * delta * (math.hypot(1.0, k) + math.asinh(k) / k) / 2.0
    assert north.length == pytest.approx(expected, rel=1e-14, abs=0.0)
    # Reflection across the equator preserves lengths on the WGS84 ellipsoid.
    assert south.length == pytest.approx(north.length, rel=1e-14, abs=0.0)


def test_geodesic_distance_and_chart_area_use_wgs84_ellipsoid() -> None:
    start = gm.Point(0, 0, space=gm.Space(crs=4326))
    end = gm.Point(1, 0, space=gm.Space(crs=4326))
    north = gm.Point(0, 1, space=gm.Space(crs=4326))
    square = gm.box(0, 0, 1, 1, space=gm.Space(crs=4326))
    meridian = gm.LineString([(0, 0), (0, 1), (0, 2)], space=gm.Space(crs=4326))
    multilines = gm.MultiLineString(
        [[(0, 0), (1, 0)], [(1, 0), (1, 1)]], space=gm.Space(crs=4326)
    )
    collection = gm.GeometryCollection([square, meridian], space=gm.Space(crs=4326))
    assert gm.distance(start, end) == pytest.approx(111319.49079327357)
    assert gm.distance(start, north) == pytest.approx(110574.38855779878)
    assert square.area == pytest.approx(
        chart_zone_area(
            0.0, 1.0, 0.0, 1.0, semi_major=6_378_137.0, flattening=1.0 / 298.257223563
        ),
        # The public closed-form helper and native series each round in binary64.
        rel=3e-14,
    )
    # An eastward seam crossing selects the narrow island to its left.
    seam_ring = gm.Polygon(
        [(179, -80), (181, -80), (181, 80), (179, 80), (179, -80)],
        space=gm.Space(crs=4326, model='chart'),
    )
    assert seam_ring.area == pytest.approx(
        chart_zone_area(
            179.0,
            181.0,
            -80.0,
            80.0,
            semi_major=6_378_137.0,
            flattening=1.0 / 298.257223563,
        ),
        rel=1e-14,
    )
    wide_ring = gm.Polygon(
        [(-179, -80), (179, -80), (179, 80), (-179, 80), (-179, -80)],
        space=gm.Space(crs=4326, model='planar'),
    )
    assert wide_ring.area == pytest.approx(
        chart_zone_area(
            -179.0,
            179.0,
            -80.0,
            80.0,
            semi_major=6_378_137.0,
            flattening=1.0 / 298.257223563,
        ),
        rel=1e-14,
    )
    assert meridian.length == pytest.approx(221149.45337213494)
    assert multilines.length == pytest.approx(221893.8793510729)
    assert square.length == pytest.approx(
        chart_rectangle_perimeter(GEOD, 0.0, 1.0, 0.0, 1.0), rel=1e-14
    )
    assert collection.length == pytest.approx(square.length + meridian.length, rel=0.01)
    assert gm.distance(
        gm.points([0, 0], [0, 1], space=gm.Space(crs=4326)), end
    ) == pytest.approx([
        111319.49079327357,
        156899.56829134029,
    ])
    assert gm.distance(
        start, gm.points([1, 0], [0, 1], space=gm.Space(crs=4326))
    ) == pytest.approx([
        111319.49079327357,
        110574.38855779878,
    ])
    assert gm.distance(
        gm.points([0, 0], [0, 0], space=gm.Space(crs=4326)),
        gm.points([1, 0], [0, 1], space=gm.Space(crs=4326)),
    ) == pytest.approx([111319.49079327357, 110574.38855779878])
    assert gm.bearing(start, end) == pytest.approx(90.0)
    destination = start.destination(90.0, gm.distance(start, end))
    assert destination.x == pytest.approx(end.x)
    assert destination.y == pytest.approx(end.y)
    batch_destinations = start.destination(
        [90.0, 0.0], [gm.distance(start, end), gm.distance(start, north)]
    )
    assert batch_destinations[0].x == pytest.approx(end.x)
    assert batch_destinations[1].y == pytest.approx(north.y)
    point_destination = start.destination(90.0, 1000.0)
    assert point_destination.crs == gm.CRS('EPSG:4326')
    midpoint = gm.point_between(start, end, 0.5, normalized=True)
    assert midpoint.x == pytest.approx(0.5)
    assert midpoint.y == pytest.approx(0.0)
    batch_bearings = gm.bearing(
        gm.points([0.0, 0.0], [0.0, 1.0], space=gm.Space(crs=4326)),
        gm.points([1.0, 1.0], [0.0, 0.0], space=gm.Space(crs=4326)),
    )
    assert batch_bearings[0] == pytest.approx(90.0)
    batch_midpoints = gm.point_between(
        gm.points([0.0, 0.0], [0.0, 0.0], space=gm.Space(crs=4326)),
        gm.points([1.0, 0.0], [0.0, 1.0], space=gm.Space(crs=4326)),
        0.5,
        normalized=True,
    )
    assert [point.x for point in batch_midpoints] == pytest.approx([0.5, 0.0])
    assert [point.y for point in batch_midpoints] == pytest.approx([0.0, 0.5])
    with pytest.raises(ValueError, match='same length'):
        gm.distance(
            gm.points([0, 0], [0, 0], space=gm.Space(crs=4326)),
            gm.points([1], [0], space=gm.Space(crs=4326)),
        )
    measured = gm.point_between(
        gm.Point(0.0, 0.0, z=10.0, m=100.0, space=gm.Space(crs=4326)),
        gm.Point(1.0, 0.0, z=20.0, m=200.0, space=gm.Space(crs=4326)),
        0.25,
        normalized=True,
    )
    assert measured.z == pytest.approx(12.5)
    assert measured.m == pytest.approx(125.0)
    assert gm.GeometryArray([square]).area == pytest.approx([square.area])
    assert square.length == pytest.approx(
        chart_rectangle_perimeter(GEOD, 0.0, 1.0, 0.0, 1.0), rel=1e-14
    )
    projected_start = start.to_space(gm.Space(crs=32631, model='planar'))
    projected_end = end.to_space(gm.Space(crs=32631, model='planar'))
    assert gm.distance(
        projected_start.to_space(gm.Space(crs=4326, model='planar')),
        projected_end.to_space(gm.Space(crs=4326, model='planar')),
    ) == pytest.approx(gm.distance(start, end), rel=1e-06)
    assert gm.bearing(
        projected_start.to_space(gm.Space(crs=4326, model='planar')),
        projected_end.to_space(gm.Space(crs=4326, model='planar')),
    ) == pytest.approx(gm.bearing(start, end), abs=1e-06)
    assert square.to_space(gm.Space(crs=32631, model='planar')).to_space(
        gm.Space(crs=4326, model='planar')
    ).area == pytest.approx(square.area, rel=1e-06)


def test_geodesic_buffer_preserves_space_and_selected_metric_scale() -> None:
    point = gm.Point(21.0, 52.0, space=gm.Space(crs=4326))
    assert point.estimate_local_crs() == gm.CRS('EPSG:32634')
    buffered = point.buffer(100)
    array = cast('gm.GeometryArray', gm.GeometryArray([point]).buffer(100))
    polar = gm.Point(0.0, 89.0, space=gm.Space(crs=4326))
    polar_buffered = polar.buffer(100)
    assert buffered.geometry_type == 'Polygon'
    assert buffered.crs == gm.CRS('EPSG:4326')
    assert buffered.area == pytest.approx(math.pi * 100 * 100, rel=0.01)
    assert array[0].area == pytest.approx(buffered.area)
    assert polar.estimate_local_crs().is_projected
    large_center = gm.Point(3, 0, space=gm.Space(crs=4326))
    positional_tolerance = 1_000.0
    large = large_center.buffer(1_000_000, tolerance=positional_tolerance)
    assert isinstance(large, gm.Polygon)
    assert large.space == large_center.space
    assert gm.covers(large, large_center)
    coordinates = np.asarray(list(large.exterior.coords))
    radial_distances = GEOD.inv(
        np.full(len(coordinates), 3.0),
        np.zeros(len(coordinates)),
        coordinates[:, 0],
        coordinates[:, 1],
    )[2]
    # An inscribed realization can move vertices inward to keep the complete
    # published edges within the disk. Its positional target is in metres.
    np.testing.assert_allclose(
        radial_distances,
        1_000_000.0,
        rtol=0.0,
        atol=positional_tolerance + 1.0e-5,
    )
    assert np.all(radial_distances <= 1_000_000.0 + 1.0e-5)
    offset_source = gm.LineString([(3, 0), (3, 1)], space=gm.Space(crs=4326))
    offset = offset_source.offset_curve(1_000_000, tolerance=positional_tolerance)
    assert isinstance(offset, gm.LineString)
    assert offset.space == offset_source.space
    offset_coordinates = list(offset.coords)
    endpoint_distances = [
        GEOD.inv(3.0, latitude, *point)[2]
        for latitude, point in zip(
            (0.0, 1.0),
            (offset_coordinates[0], offset_coordinates[-1]),
            strict=True,
        )
    ]
    np.testing.assert_allclose(
        endpoint_distances,
        1_000_000.0,
        rtol=0.0,
        atol=positional_tolerance + 1.0e-5,
    )
    assert polar_buffered.crs == gm.CRS('EPSG:4326')
    assert polar_buffered.area == pytest.approx(math.pi * 100 * 100, rel=0.02)
    eroded_point = point.buffer(-1)
    assert eroded_point.is_empty
    assert eroded_point.area == pytest.approx(0.0)
    with pytest.raises(ValueError, match='distance must be finite'):
        point.buffer(math.inf)


@pytest.mark.parametrize(
    'radius_degrees', [4, 10], ids=['excludes-pole', 'includes-pole']
)
def test_chart_point_buffer_selects_physical_cap_with_westward_longitude(
    radius_degrees: int,
) -> None:
    space = gm.Space(
        crs=(
            'GEOGCRS["Westward sphere",DATUM["Sphere",ELLIPSOID["Sphere",6371000,0]],'
            'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
            'CS[ellipsoidal,2],AXIS["Longitude",west,ORDER[1]],'
            'AXIS["Latitude",north,ORDER[2]],ANGLEUNIT["degree",0.017453292519943295]]'
        ),
        model='chart',
    )
    radius = 6_371_000.0
    center = gm.Point(10.0, 85.0, space=space)
    metric = gm.Sphere(radius)
    distance = math.radians(radius_degrees) * radius
    tolerance = 0.01 * radius
    result = center.buffer(distance, metric=metric, tolerance=tolerance)
    probes = gm.GeometryArray([
        center,
        gm.Point(0.0, 90.0, space=space),
        gm.Point(0.0, -90.0, space=space),
        gm.Point(0.0, 0.0, space=space),
    ])
    # These poles are respectively five and 175 degrees from the center.
    assert result.space == space
    assert gm.covers(result, probes).tolist() == [
        True,
        radius_degrees > 5,
        False,
        False,
    ]
    rows = gm.GeometryArray([center, None]).buffer(
        distance, metric=metric, tolerance=tolerance
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_intrinsic_point_buffer_preserves_displacement_from_large_longitude_alias(
    model: Literal['chart', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    aliased = gm.Point(1.0e20, 20.0, space=space)
    canonical = gm.Point(-80.0, 20.0, space=space)
    metric = gm.Sphere(1_000_000.0)
    result = aliased.buffer(100_000.0, metric=metric, tolerance=0.5)
    reference = canonical.buffer(100_000.0, metric=metric, tolerance=0.5)
    assert isinstance(result, gm.Polygon)
    assert isinstance(reference, gm.Polygon)
    assert result.space == space
    assert gm.covers(result, aliased)
    assert gm.covers(result, canonical)
    np.testing.assert_allclose(
        np.asarray(list(result.exterior.coords)),
        np.asarray(list(reference.exterior.coords)),
        rtol=0.0,
        atol=2.0e-11,
    )


@pytest.mark.parametrize('cap_style', ['round', 'flat', 'square'])
def test_spherical_edge_buffer_composes_native_strip_and_carried_caps(
    cap_style: Literal['round', 'flat', 'square'],
) -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 10.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-20.0, 0.0), (20.0, 0.0)],
        z=[2.0, 6.0],
        m=[10.0, 20.0],
        space=space,
    )
    metric = gm.Sphere(radius)
    result = source.buffer(
        distance, metric=metric, cap_style=cap_style, tolerance=tolerance
    )
    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert result.is_valid
    assert gm.covers(result, source)
    assert not gm.covers(result, gm.Point(0.0, 90.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, -90.0, space=space))
    angle = distance / radius
    strip_area = 2.0 * math.radians(40.0) * radius**2 * math.sin(angle)
    if cap_style != 'square':
        cap_area = (
            2.0 * math.pi * radius**2 * (1.0 - math.cos(angle))
            if cap_style == 'round'
            else 0.0
        )
        perimeter_bound = 2.0 * math.radians(40.0) * radius + 2.0 * math.pi * distance
        assert gm.area(result, metric=metric) == pytest.approx(
            strip_area + cap_area, abs=4.0 * perimeter_bound * tolerance, rel=0.0
        )
    else:
        oracle = Geod(a=radius, b=radius)
        coordinates = np.asarray(list(result.exterior.coords))
        # The carried outer cap edge includes Exp((r, 0)); its corners are
        # Exp((r, +/-r)). A shortest connector between those corners misses
        # the midpoint by hundreds of metres in this fixture.
        for heading, length in [
            (90.0, distance),
            (45.0, math.sqrt(2.0) * distance),
            (135.0, math.sqrt(2.0) * distance),
        ]:
            longitude, latitude, _ = oracle.fwd(20.0, 0.0, heading, length)
            assert (
                np.min(
                    np.hypot(
                        coordinates[:, 0] - longitude, coordinates[:, 1] - latitude
                    )
                )
                < 2.0e-10
            )
    rows = gm.GeometryArray([source, None]).buffer(
        distance, metric=metric, cap_style=cap_style, tolerance=tolerance
    )
    first = rows[0]
    assert first is not None
    assert gm.equals(first, result)
    assert rows[1] is None
    wrapped = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM (LINESTRING ZM EMPTY,'
        'LINESTRING ZM (-20 0 2 10,20 0 6 20),MULTILINESTRING ZM EMPTY)',
        space=space,
    )
    assert gm.equals(
        wrapped.buffer(
            distance, metric=metric, cap_style=cap_style, tolerance=tolerance
        ),
        result,
    )


def test_spherical_sided_edge_buffer_uses_flat_ends_and_reverses_side() -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 10.0
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString([(-20.0, 0.0), (20.0, 0.0)], space=space)
    reversed_source = gm.LineString([(20.0, 0.0), (-20.0, 0.0)], space=space)
    left = source.buffer(distance, metric=metric, side='left', tolerance=tolerance)
    reverse_right = reversed_source.buffer(
        distance, metric=metric, side='right', tolerance=tolerance
    )
    assert left.space == space
    assert left.coordinate_axes == 'XY'
    assert left.is_valid
    coordinates = np.asarray(list(left.exterior.coords))
    assert np.min(coordinates[:, 1]) >= -2.0e-11
    assert np.min(coordinates[:, 0]) >= -20.0 - 2.0e-11
    assert np.max(coordinates[:, 0]) <= 20.0 + 2.0e-11
    area = math.radians(40.0) * radius**2 * math.sin(distance / radius)
    perimeter_bound = 2.0 * math.radians(40.0) * radius + 2.0 * distance
    area_error = 4.0 * perimeter_bound * tolerance
    assert gm.area(left, metric=metric) == pytest.approx(area, abs=area_error, rel=0.0)
    assert gm.area(reverse_right, metric=metric) == pytest.approx(
        gm.area(left, metric=metric), abs=2.0 * area_error, rel=0.0
    )
    assert gm.covers(left, gm.Point(19.99, math.degrees(0.05), space=space))
    assert not gm.covers(left, gm.Point(20.01, math.degrees(0.05), space=space))


def test_spherical_square_cap_overlap_keeps_the_complete_selected_images() -> None:
    radius = 1_000_000.0
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString([(-85.0, 0.0), (85.0, 0.0)], space=space)
    result = source.buffer(
        1.5 * radius, metric=metric, cap_style='square', tolerance=100.0
    )
    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert result.is_valid
    assert gm.covers(result, source)
    # Both injective square-cap images reach this far-side point. Their
    # overlap is covered, while neither source-normal pole nor the far-side
    # equator belongs to any contributing image.
    assert gm.covers(result, gm.Point(180.0, 40.0, space=space))
    for longitude, latitude in [(0.0, 90.0), (0.0, -90.0), (180.0, 0.0)]:
        assert not gm.covers(result, gm.Point(longitude, latitude, space=space))
    area = gm.area(result, metric=metric)
    assert 2.0 * math.pi * radius**2 < area < 4.0 * math.pi * radius**2


@pytest.mark.parametrize(
    ('join_style', 'miter_limit', 'vector'),
    [
        ('round', 5.0, (math.sqrt(0.5), -math.sqrt(0.5))),
        ('bevel', 5.0, (0.5, -0.5)),
        ('miter', 5.0, (1.0, -1.0)),
        ('miter', 1.0, (math.sqrt(2.0) - 1.0, -1.0)),
    ],
)
def test_spherical_path_buffer_carries_original_corner_styles(
    join_style: Literal['round', 'bevel', 'miter'],
    miter_limit: float,
    vector: tuple[float, float],
) -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString([(-20.0, 0.0), (0.0, 0.0), (0.0, 20.0)], space=space)
    result = source.buffer(
        distance,
        metric=gm.Sphere(radius),
        cap_style='flat',
        join_style=join_style,
        miter_limit=miter_limit,
        tolerance=10.0,
    )
    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert result.is_valid
    assert gm.covers(result, source)
    # These are exact tangent-plane style locations, followed by independent
    # direct travel. A surface connector between bevel endpoints misses its
    # carried midpoint at this radius.
    east, north = vector
    longitude, latitude, _ = Geod(a=radius, b=radius).fwd(
        0.0,
        0.0,
        math.degrees(math.atan2(east, north)),
        distance * math.hypot(east, north),
    )
    coordinates = np.asarray(list(result.exterior.coords))
    assert (
        np.min(np.hypot(coordinates[:, 0] - longitude, coordinates[:, 1] - latitude))
        < 2.0e-10
    )


def test_spherical_member_buffer_witness_can_belong_to_another_member() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt('MULTILINESTRING ((-20 0,20 0),(0 80,0 90))', space=space)
    result = source.buffer(100_000.0, metric=gm.Sphere(1_000_000.0), tolerance=10.0)
    assert result.space == space
    assert result.is_valid
    assert gm.covers(result, source)
    # The equatorial strip's own normal pole is outside that strip but inside
    # the second member's endpoint cap. It cannot be an exterior of the union.
    assert gm.covers(result, gm.Point(0.0, 90.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, -90.0, space=space))
    rows = gm.GeometryArray([source, None]).buffer(
        100_000.0, metric=gm.Sphere(1_000_000.0), tolerance=10.0
    )
    first = rows[0]
    assert first is not None
    assert gm.equals(first, result)
    assert rows[1] is None


def test_spherical_buffer_composes_constant_paths_with_original_normal_strips() -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 10.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt(
        'MULTILINESTRING ZM ((-20 0 2 1,20 0 6 5),(40 30 9 7,40 30 11 7))',
        space=space,
    )
    metric = gm.Sphere(radius)
    result = source.buffer(distance, metric=metric, tolerance=tolerance)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert result.is_valid
    assert gm.covers(result, source)
    angle = distance / radius
    expected = 2.0 * math.radians(40.0) * radius**2 * math.sin(
        angle
    ) + 4.0 * math.pi * radius**2 * (1.0 - math.cos(angle))
    perimeter_bound = 2.0 * math.radians(40.0) * radius + 4.0 * math.pi * distance
    assert gm.area(result, metric=metric) == pytest.approx(
        expected,
        abs=4.0 * perimeter_bound * tolerance,
        rel=0.0,
    )
    rows = gm.GeometryArray([source, None]).buffer(
        distance, metric=metric, tolerance=tolerance
    )
    first = rows[0]
    assert first is not None
    assert gm.equals(first, result)
    assert rows[1] is None


@pytest.mark.parametrize(
    ('angle', 'full'),
    [(100.0, False), (160.0, True), (180.0, True), (360.0, True)],
)
def test_large_round_spherical_line_neighborhoods_keep_the_selected_side(
    angle: float, full: bool
) -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (30.0, 0.0)],
        z=[2.0, 6.0, 10.0],
        m=[10.0, 20.0, 30.0],
        space=space,
    )
    # The nearest side discriminator is over one degree from the boundary.
    # A 0.05-degree positional allowance keeps it decisive on this sphere.
    result = source.buffer(
        math.radians(angle) * radius,
        metric=gm.Sphere(radius),
        tolerance=math.radians(0.05) * radius,
    )
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    if full:
        # The farthest point is the midpoint's antipode, 150 degrees from
        # either endpoint. These radii cover the whole sphere, including at
        # pi and beyond, without continuing a normal map through its focus.
        assert gm.equals(result, gm.Polygon.full(space=space))
        return
    assert not gm.equals(result, gm.Polygon.full(space=space))
    probes = [
        (0.0, 0.0, True),
        (0.0, 90.0, True),
        (0.0, -90.0, True),
        (100.0, 0.0, True),
        (140.0, 0.0, False),
        (180.0, 0.0, False),
        # This is 98.65 degrees from an endpoint. The larger selected caps
        # include it; selecting the small ring side would reverse the answer.
        (180.0, 80.0, True),
    ]
    points = gm.GeometryArray([gm.Point(x, y, space=space) for x, y, _ in probes])
    assert gm.covers(result, points).tolist() == [inside for _, _, inside in probes]


@pytest.mark.parametrize('angle', [-2.0, -0.2, 0.2, 2.0])
def test_spherical_areal_morphology_preserves_the_selected_original_hemisphere(
    angle: float,
) -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    metric = gm.Sphere(radius)
    source = gm.from_wkt(
        'POLYGON ZM ((0 0 1 10,90 0 2 20,180 0 3 30,-90 0 4 40,0 0 1 10))',
        space=space,
        convention='left',
    )
    assert gm.covers(source, gm.Point(0.0, 90.0, space=space))
    assert not gm.covers(source, gm.Point(0.0, -90.0, space=space))
    # Full/Empty cases are far beyond the quarter-circumference collapse;
    # they need no fine published boundary.
    tolerance = 100.0 if abs(angle) < 1.0 else 10_000.0
    result = source.buffer(angle * radius, metric=metric, tolerance=tolerance)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    if angle > math.pi / 2.0:
        assert gm.equals(result, gm.Polygon.full(space=space))
    elif angle < -math.pi / 2.0:
        assert result.is_empty
    else:
        assert gm.covers(result, gm.Point(0.0, 90.0, space=space))
        assert not gm.covers(result, gm.Point(0.0, -90.0, space=space))
        boundary = -math.degrees(angle)
        for longitude in [-179.0, -90.0, 0.0, 90.0, 179.0]:
            assert gm.covers(result, gm.Point(longitude, boundary + 1.0, space=space))
            assert not gm.covers(
                result, gm.Point(longitude, boundary - 1.0, space=space)
            )
        expected_area = 2.0 * math.pi * radius**2 * (1.0 + math.sin(angle))
        # The exact boundary is a parallel. A tolerance-wide annulus bounds
        # area error by its perimeter times width, with both comparison sides.
        assert gm.area(result, metric=metric) == pytest.approx(
            expected_area, abs=8.0 * math.pi * radius * tolerance, rel=0.0
        )
    rows = gm.GeometryArray([source, None]).buffer(
        angle * radius, metric=metric, tolerance=tolerance
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('sign', [-1.0, 1.0])
def test_ellipsoidal_areal_morphology_keeps_the_selected_original_hemisphere(
    sign: float,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt(
        'POLYGON ZM ((0 0 1 10,90 0 2 20,180 0 3 30,-90 0 4 40,0 0 1 10))',
        space=space,
        convention='left',
    )
    distance = sign * 1_000_000.0
    result = source.buffer(distance, tolerance=100.0)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert gm.covers(result, gm.Point(0.0, 90.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, -90.0, space=space))
    oracle = Geod(ellps='WGS84')
    _, boundary, _ = oracle.fwd(0.0, 0.0, 180.0 if sign > 0.0 else 0.0, abs(distance))
    for longitude in [-179.0, -90.0, 0.0, 90.0, 179.0]:
        assert gm.covers(result, gm.Point(longitude, boundary + 0.5, space=space))
        assert not gm.covers(result, gm.Point(longitude, boundary - 0.5, space=space))
    rows = gm.GeometryArray([source, None]).buffer(distance, tolerance=100.0)
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None
    assert gm.equals(
        gm.Polygon.full(space=space).buffer(sign * 1e100), gm.Polygon.full(space=space)
    )
    assert gm.from_wkt('POLYGON EMPTY', space=space).buffer(distance).is_empty


@pytest.mark.parametrize('ellipsoid', [False, True])
@pytest.mark.parametrize('sign', [-1.0, 1.0])
def test_spherical_areal_morphology_composes_holes_on_the_original_selection(
    sign: float,
    ellipsoid: bool,
) -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt(
        'POLYGON ((-20 -20,20 -20,20 20,-20 20,-20 -20),'
        '(-10 -10,-10 10,10 10,10 -10,-10 -10))',
        space=space,
    )
    distance = 300_000.0 if ellipsoid else 0.05 * radius
    result = source.buffer(
        sign * distance,
        metric=None if ellipsoid else gm.Sphere(radius),
        tolerance=100.0,
    )
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    for longitude, expansion, erosion in [
        (0.0, False, False),
        (9.0, True, False),
        (11.0, True, False),
        (15.0, True, True),
        (19.0, True, False),
        (21.0, True, False),
        (25.0, False, False),
    ]:
        # At latitude zero these vertical boundaries are meridians, so their
        # angular distances are the literal longitude differences.
        expected = expansion if sign > 0.0 else erosion
        assert gm.covers(result, gm.Point(longitude, 0.0, space=space)) is expected


def test_cancelled_spherical_area_does_not_supply_ghost_buffer_primitives() -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ('
        'POLYGON ((90 -10,110 -10,110 10,90 10,90 -10),'
        '(90 -10,90 10,110 10,110 -10,90 -10)),'
        'LINESTRING (-20 0,20 0))',
        space=space,
    )
    # The shell's left region and the hole's right region select the same island.
    remote = gm.Point(100.0, 0.0, space=space)
    assert not gm.covers(source[0], remote)
    assert not gm.covers(source, remote)
    result = source.buffer(0.05 * radius, metric=gm.Sphere(radius), tolerance=100.0)
    assert gm.covers(result, gm.Point(0.0, 0.0, space=space))
    assert not gm.covers(result, remote)
    assert not gm.covers(result, gm.Point(90.0, 0.0, space=space))
    expected_area = radius**2 * (
        2.0 * math.radians(40.0) * math.sin(0.05)
        + 2.0 * math.pi * (1.0 - math.cos(0.05))
    )
    assert gm.area(result, metric=gm.Sphere(radius)) == pytest.approx(
        expected_area, abs=8.0 * math.pi * radius * 100.0, rel=0.0
    )


def test_native_conditioning_does_not_create_consuming_areal_miter_corners() -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.Polygon(
        [(-10.0, -60.0), (10.0, -60.0), (10.0, 60.0), (-10.0, 60.0)],
        space=space,
    )
    result = source.buffer(
        0.05 * radius,
        metric=gm.Sphere(radius),
        join_style='miter',
        miter_limit=0.1,
        tolerance=100.0,
    )
    # Native cube cuts and prescribed root conditioning split these smooth
    # original arcs. Only the four actual source corners consume strips.
    top = math.degrees(
        math.atan(math.tan(math.radians(60.0)) / math.cos(math.radians(10.0)))
    )
    for longitude, latitude in [
        (-11.0, 0.0),
        (11.0, 0.0),
        (0.0, top + 1.0),
        (0.0, -top - 1.0),
    ]:
        assert gm.covers(result, gm.Point(longitude, latitude, space=space))
    assert gm.covers(result, gm.Point(0.0, 0.0, space=space))


def test_areal_miter_consumes_all_conditioned_fragments_of_incident_carrier() -> None:
    radius = 1_000_000.0
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    oracle = Geod(a=radius, b=radius)
    ax, ay, _ = oracle.fwd(0.0, -80.0, -90.0, 0.1 * radius)
    source = gm.from_wkt(
        f'POLYGON (({ax:.17g} {ay:.17g},0 -80,0 80,{ax:.17g} {ay:.17g}))',
        space=space,
        convention='left',
    )
    assert gm.covers(source, gm.Point(-1.0, 0.0, space=space))
    foot_x, foot_y, _ = oracle.fwd(0.0, -80.0, 0.0, math.radians(155.0) * radius)
    x, y, _ = oracle.fwd(foot_x, foot_y, 90.0, 0.49 * radius)
    probe = gm.Point(x, y, space=space)
    assert not gm.covers(source, probe)
    # The original meridian is 160 degrees long. Its far normal strip is past
    # the same corner's clipping plane even though native cube-chart
    # conditioning separates it from that corner's first span.
    heading, _, distance = oracle.inv(0.0, -80.0, x, y)
    projection = (
        distance
        * (math.sin(math.radians(heading)) - math.cos(math.radians(heading)))
        / math.sqrt(2.0)
    )
    assert projection > 0.1 * 0.5 * radius + 100_000.0
    base = source.buffer(
        0.5 * radius,
        metric=metric,
        join_style='miter',
        miter_limit=0.1,
        tolerance=100.0,
    )
    assert not gm.covers(base, probe)
    independent = gm.LineString([(x, y), (x, y)], space=space)
    combined = gm.GeometryCollection([source, independent], space=space).buffer(
        0.5 * radius,
        metric=metric,
        join_style='miter',
        miter_limit=0.1,
        tolerance=100.0,
    )
    assert gm.covers(combined, probe)


def test_cancelled_areal_spur_cannot_restore_a_consumed_normal_strip() -> None:
    radius = 1_000_000.0
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    oracle = Geod(a=radius, b=radius)
    ax, ay, _ = oracle.fwd(0.0, -80.0, -90.0, 0.1 * radius)
    ordinary = gm.from_wkt(
        f'POLYGON (({ax:.17g} {ay:.17g},0 -80,0 80,{ax:.17g} {ay:.17g}))',
        space=space,
        convention='left',
    )
    retraced = gm.from_wkt(
        f'POLYGON (({ax:.17g} {ay:.17g},0 -80,0 85,0 -80,0 80,{ax:.17g} {ay:.17g}))',
        space=space,
        convention='left',
    )
    subdivided = gm.from_wkt(
        f'POLYGON (({ax:.17g} {ay:.17g},0 -80,0 0,0 80,{ax:.17g} {ay:.17g}))',
        space=space,
        convention='left',
    )
    assert gm.equals(ordinary, retraced)
    assert gm.equals(ordinary, subdivided)
    x, y, _ = oracle.fwd(0.0, 75.0, 90.0, 0.49 * radius)
    probe = gm.Point(x, y, space=space)
    assert not gm.covers(ordinary, probe)
    for source in [ordinary, subdivided, retraced]:
        result = source.buffer(
            0.5 * radius,
            metric=metric,
            join_style='miter',
            miter_limit=0.1,
            tolerance=100.0,
        )
        assert gm.covers(result, ordinary)
        assert not gm.covers(result, probe)


@pytest.mark.parametrize('independent_start', [-80.0, 65.0])
def test_native_shared_carrier_channels_preserve_independent_overlap_support(
    independent_start: float,
) -> None:
    radius = 1_000_000.0
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    oracle = Geod(a=radius, b=radius)
    ax, ay, _ = oracle.fwd(0.0, -80.0, -90.0, 0.1 * radius)
    original = gm.LineString([(ax, ay), (0.0, -80.0), (0.0, 70.0)], space=space)
    independent = gm.LineString([(0.0, independent_start), (0.0, 85.0)], space=space)
    empty = gm.from_wkt('POLYGON EMPTY', space=space)
    clipped = gm.GeometryCollection([empty, original], space=space).buffer(
        0.5 * radius,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=0.1,
        tolerance=100.0,
    )
    separate = gm.GeometryCollection([original, independent], space=space).buffer(
        0.5 * radius,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=0.1,
        tolerance=100.0,
    )
    noded = gm.GeometryCollection([empty, original, independent], space=space).buffer(
        0.5 * radius,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=0.1,
        tolerance=100.0,
    )
    loop = f'{ax:.17g} {ay:.17g},0 -80,0 70,{ax:.17g} {ay:.17g}'
    hole = f'{ax:.17g} {ay:.17g},0 70,0 -80,{ax:.17g} {ay:.17g}'
    cancelled = gm.from_wkt(
        f'POLYGON (({loop}),({hole}))',
        space=space,
        convention='left',
    )
    assert gm.equals(cancelled, empty)
    dead = gm.GeometryCollection([original, cancelled], space=space).buffer(
        0.5 * radius,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=0.1,
        tolerance=100.0,
    )
    # The empty areal member selects the actual native support path. Its
    # When B starts at the corner, physical incidence still does not issue the
    # original L's join. Starting later also guards the A -> A/B -> B chain.
    for foot_latitude in [69.8, 75.0]:
        x, y, _ = oracle.fwd(0.0, foot_latitude, 90.0, 0.49 * radius)
        point = gm.Point(x, y, space=space)
        assert not gm.covers(clipped, point)
        assert not gm.covers(dead, point)
        assert gm.covers(separate, point)
        assert gm.covers(noded, point)


def test_spherical_constant_path_disks_can_union_to_full() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt(
        'MULTILINESTRING ((0 90,0 90),'
        '(0 -19.47122063449069,0 -19.47122063449069),'
        '(120 -19.47122063449069,120 -19.47122063449069),'
        '(-120 -19.47122063449069,-120 -19.47122063449069))',
        space=space,
    )
    # A regular tetrahedron's vertices have covering radius acos(1/3).
    # Each 1.4-radian disk is proper, but their union is the whole sphere.
    result = source.buffer(
        1_400_000.0,
        metric=gm.Sphere(1_000_000.0),
        tolerance=100.0,
    )
    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert gm.equals(result, gm.Polygon.full(space=space))


def test_spherical_closed_path_buffer_can_union_proper_strips_into_full() -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt(
        'MULTILINESTRING ((-180 0,-90 0,0 0,90 0,180 0),(0 -90,0 0,0 90,180 0,0 -90))',
        space=space,
    )
    result = source.buffer(radius, metric=gm.Sphere(radius), tolerance=100.0)
    # Every point is at most pi/4 from one of two orthogonal great circles.
    # Radius one radian therefore covers the surface although every individual
    # quarter-circle strip has its own excluded normal poles.
    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert gm.equals(result, gm.Polygon.full(space=space))


def test_spherical_corner_buffer_retains_incidence_across_pole_gauges() -> None:
    radius = 1_000_000.0
    distance = 20_000.0
    tolerance = 10.0
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(
        [(0.0, 80.0), (25.0, 90.0), (-70.0, 90.0), (110.0, 80.0)], space=space
    )
    reference = gm.LineString([(0.0, 80.0), (0.0, 90.0), (110.0, 80.0)], space=space)
    result = source.buffer(
        distance, metric=metric, cap_style='flat', tolerance=tolerance
    )
    other = reference.buffer(
        distance, metric=metric, cap_style='flat', tolerance=tolerance
    )
    assert result.space == space
    assert result.is_valid
    assert gm.covers(result, source)
    perimeter_bound = 4.0 * radius * math.radians(20.0) + 2.0 * math.pi * distance
    assert gm.area(result, metric=metric) == pytest.approx(
        gm.area(other, metric=metric),
        abs=8.0 * perimeter_bound * tolerance,
        rel=0.0,
    )


def test_spherical_inward_miter_meets_the_actual_normal_curve() -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 1.0
    limit = 0.1
    angle = distance / radius
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString([(-20.0, 0.0), (0.0, 0.0), (0.0, 20.0)], space=space)
    result = source.buffer(
        distance,
        metric=gm.Sphere(radius),
        cap_style='flat',
        join_style='miter',
        miter_limit=limit,
        tolerance=tolerance,
    )
    assert result.space == space
    assert result.is_valid
    assert gm.covers(result, source)

    def clipping_side(longitude: float) -> float:
        # The incoming normal is the actual latitude -angle parallel.
        # Log at the corner maps its unit Cartesian position to the tangent
        # plane; the carried clipping line has (east-north)/sqrt(2)=limit*angle.
        x = math.cos(angle) * math.cos(longitude)
        east = math.cos(angle) * math.sin(longitude)
        north = -math.sin(angle)
        sine = math.hypot(east, north)
        arc = math.atan2(sine, x)
        return arc * (east - north) / (math.sqrt(2.0) * sine) - limit * angle

    lower, upper = -0.2, 0.0
    for _ in range(60):
        middle = (lower + upper) * 0.5
        if clipping_side(middle) > 0.0:
            upper = middle
        else:
            lower = middle
    longitude = math.degrees((lower + upper) * 0.5)
    latitude = -math.degrees(angle)
    coordinates = np.asarray(list(result.exterior.coords))
    _, _, errors = Geod(a=radius, b=radius).inv(
        np.full(len(coordinates), longitude),
        np.full(len(coordinates), latitude),
        coordinates[:, 0],
        coordinates[:, 1],
    )
    # Two one-metre boundary approximations meet at more than 40 degrees;
    # their intersection allowance is below 2*tolerance/sin(40 degrees).
    assert np.min(errors) < 4.0 * tolerance


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_spherical_consuming_miter_joins_actual_normals_on_carried_clip(
    reverse: bool,
    mode: Literal['raw', 'clean'],
) -> None:
    radius = 1_000_000.0
    angle = 0.1
    limit = 0.1
    tolerance = 1.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        (angle if reverse else -angle) * radius,
        metric=gm.Sphere(radius),
        mode=mode,
        join_style='miter',
        miter_limit=limit,
        tolerance=tolerance,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    error = 4.0 * tolerance / radius
    clipped = []
    for longitude, latitude, z, m in result.coords:
        lon, lat = math.radians(longitude), math.radians(latitude)
        east, north = math.cos(lat) * math.sin(lon), math.sin(lat)
        radial = math.hypot(east, north)
        central = math.atan2(radial, math.cos(lat) * math.cos(lon))
        projection = (east - north) * (central / radial) / math.sqrt(2.0)
        if abs(projection - angle * limit) <= error:
            clipped.append((lon, lat))
            assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
            assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)
    # Both contacts belong simultaneously to the flat carried clipping line
    # and their actual normal circles. A planar-template seam misses the latter.
    incoming = [(lon, lat) for lon, lat in clipped if abs(lat + angle) <= error]
    outgoing = [
        (lon, lat)
        for lon, lat in clipped
        if abs(math.cos(lat) * math.sin(lon) - math.sin(angle)) <= error
    ]
    assert len(clipped) >= 3
    assert incoming
    assert outgoing
    assert incoming[0][0] < 0.0
    assert outgoing[0][1] > 0.0
    rows = gm.GeometryArray([source, None]).offset_curve(
        (angle if reverse else -angle) * radius,
        metric=gm.Sphere(radius),
        mode=mode,
        join_style='miter',
        miter_limit=limit,
        tolerance=tolerance,
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('ellipsoid', [False, True])
def test_clean_carried_miter_keeps_clip_fields_after_whole_owner_visibility_cut(
    ellipsoid: bool,
) -> None:
    radius = 1_000_000.0
    # A local corner still produces two visibility cuts without sampling
    # long normal walks at metre accuracy.
    angle = 0.003
    limit = 0.1
    tolerance = 1.0
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(
        [(-1.0, 0.0), (0.0, 0.0), (0.0, 1.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    oracle = Geod(ellps='WGS84') if ellipsoid else Geod(a=radius, b=radius)
    center_x, center_y, _ = oracle.fwd(0.0, 0.0, 135.0, angle * limit * radius)
    other = gm.LineString(
        [(center_x, center_y), (center_x, center_y)],
        z=[50.0, 50.0],
        m=[500.0, 500.0],
        space=space,
    )
    owner = gm.GeometryCollection([source, other], space=space)
    result = owner.offset_curve(
        -angle * radius,
        metric=None if ellipsoid else gm.Sphere(radius),
        join_style='miter',
        miter_limit=limit,
        tolerance=tolerance,
    )
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space
    assert isinstance(result[0], gm.MultiLineString)
    assert len(result[0]) == 2
    assert result[1].is_empty
    clip_cuts = []
    for part in result[0]:
        for longitude, latitude, z, m in part.coords:
            heading, _, travel = oracle.inv(0.0, 0.0, longitude, latitude)
            projection = (
                travel
                * (math.sin(math.radians(heading)) - math.cos(math.radians(heading)))
                / math.sqrt(2.0)
            )
            if abs(projection - angle * limit * radius) > 4.0 * tolerance:
                continue
            _, _, distance = oracle.inv(center_x, center_y, longitude, latitude)
            assert distance >= angle * radius - 4.0 * tolerance
            if abs(distance - angle * radius) <= 4.0 * tolerance:
                clip_cuts.append((longitude, latitude))
                assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
                assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)
    assert len(clip_cuts) == 2


@pytest.mark.parametrize('ellipsoid', [False, True])
def test_carried_inward_miter_consumption_preserves_other_member_support(
    ellipsoid: bool,
) -> None:
    radius = 1_000_000.0
    metric = None if ellipsoid else gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(
        [(-20.0, 0.0), (0.0, 0.0), (0.0, 1.0), (-20.0, 1.0)], space=space
    )
    oracle = Geod(ellps='WGS84') if ellipsoid else Geod(a=radius, b=radius)
    longitude, latitude, _ = oracle.fwd(0.0, 0.5, 90.0, 90_000.0)
    point = gm.Point(longitude, latitude, space=space)
    extra = gm.LineString([(longitude, latitude), (longitude, latitude)], space=space)
    mixed = gm.GeometryCollection([source, extra], space=space)
    # This checks occupied support at a 10 km margin, not sub-metre boundary accuracy.
    tolerance = 100.0
    base = source.buffer(
        100_000.0,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=0.1,
        tolerance=tolerance,
    )
    complete = mixed.buffer(
        100_000.0,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=0.1,
        tolerance=tolerance,
    )
    # Both corner cuts consume the middle strip here. Neither cut owns the
    # independent point-disk contribution, even though it covers the same site.
    assert not gm.covers(base, point)
    assert gm.covers(complete, point)
    assert gm.covers(complete, source)
    assert complete.space == space
    assert complete.is_valid


@pytest.mark.parametrize(
    ('coordinates', 'corner', 'headings', 'angle'),
    [
        (
            [(123.0, 10.0), (123.0, 20.0), (123.0, 30.0)],
            (123.0, 20.0),
            [90.0, -90.0],
            20.0,
        ),
        (
            [(-170.0, 80.0), (25.0, 90.0), (10.0, 70.0)],
            (25.0, 90.0),
            [105.0, -75.0],
            30.0,
        ),
    ],
    ids=['ordinary-meridian', 'shared-pole-gauge'],
)
def test_spherical_small_miter_preserves_straight_meridian_continuation(
    coordinates: list[tuple[float, float]],
    corner: tuple[float, float],
    headings: list[float],
    angle: float,
) -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 10.0
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(coordinates, space=space)
    metric = gm.Sphere(radius)
    result = source.buffer(
        distance,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=0.1,
        tolerance=tolerance,
    )
    assert result.is_valid
    assert gm.covers(result, source)
    oracle = Geod(a=radius, b=radius)
    for heading in headings:
        longitude, latitude, _ = oracle.fwd(*corner, heading, 0.9 * distance)
        assert gm.covers(result, gm.Point(longitude, latitude, space=space))
    expected = 2.0 * radius**2 * math.radians(angle) * math.sin(distance / radius)
    perimeter_bound = 2.0 * radius * math.radians(angle) + 4.0 * distance
    assert gm.area(result, metric=metric) == pytest.approx(
        expected,
        abs=4.0 * perimeter_bound * tolerance,
        rel=0.0,
    )


@pytest.mark.parametrize(
    ('lower', 'upper', 'critical'),
    [(30.0, 90.0, 60.0), (-40.0, 70.0, 55.0)],
    ids=['polar-cap-point-collapse', 'two-boundary-band-line-collapse'],
)
@pytest.mark.parametrize('offset', [-1e-6, 0.0, 1e-6], ids=['before', 'at', 'after'])
def test_chart_selected_band_erosion_preserves_thin_survivors_and_regularizes_collapse(
    lower: float,
    upper: float,
    critical: float,
    offset: float,
) -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.Polygon(
        [(0.0, lower), (120.0, lower), (-120.0, lower)],
        holes=None
        if upper == 90.0
        else [[(0.0, upper), (-120.0, upper), (120.0, upper)]],
        space=space,
    )
    distance = -math.radians(critical + offset) * radius
    # Finite API magnitudes need not equal their nominal whole-degree value.
    # Preserve cancellation into FINAL native coordinates; their spacing near
    # zero is much finer than the radius's own ULP.
    native = Fraction(-distance) / (Fraction(radius) * Fraction(math.pi / 180.0))
    expected_lower = float(Fraction(lower) + native)
    expected_upper = upper if upper == 90.0 else float(Fraction(upper) - native)
    expected_empty = expected_lower >= expected_upper
    result = source.buffer(distance, metric=gm.Sphere(radius), tolerance=0.0)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert result.is_empty == expected_empty
    if not expected_empty:
        assert isinstance(result, gm.Polygon)
        probe = (lower + upper) * 0.5 if upper != 90.0 else 90.0
        assert gm.covers(result, gm.Point(0.0, probe, space=space))
        for _, latitude in result.exterior.coords:
            assert latitude == pytest.approx(expected_lower, abs=1e-12, rel=0.0)
        assert not gm.covers(result, gm.Point(0.0, expected_lower - 1e-5, space=space))
    rows = gm.GeometryArray([source, None]).buffer(
        distance, metric=gm.Sphere(radius), tolerance=0.0
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('tolerance', [None, 0.0, 1.0e6])
def test_chart_band_keeps_resolved_final_latitudes_after_radius_cancellation(
    tolerance: float | None,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    source = gm.Polygon(
        [(0.0, -10.0), (120.0, -10.0), (-120.0, -10.0)],
        holes=[[(0.0, 10.0), (-120.0, 10.0), (120.0, 10.0)]],
        space=space,
    )
    distance = math.radians(10.0)
    native = Fraction(distance) / Fraction(math.pi / 180.0)
    gap = float(Fraction(10) - native)
    assert 3e-16 < gap < 5e-16
    result = source.buffer(-distance, metric=gm.Sphere(1.0), tolerance=tolerance)
    assert isinstance(result, gm.Polygon)
    assert not result.is_empty
    assert result.space == space
    for _, latitude in result.exterior.coords:
        assert latitude == pytest.approx(-gap, abs=math.ulp(gap), rel=0.0)
    for _, latitude in result.interiors[0].coords:
        assert latitude == pytest.approx(gap, abs=math.ulp(gap), rel=0.0)
    assert gm.covers(result, gm.Point(0.0, 0.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, 2.0 * gap, space=space))


@pytest.mark.parametrize('surface', ['sphere', 'ellipsoid'])
def test_chart_full_parallel_and_pole_buffers_use_complete_native_support(
    surface: str,
) -> None:
    axis = 1_000_000.0 if surface == 'sphere' else 6_378_137.0
    metric = gm.Sphere(axis) if surface == 'sphere' else None
    oracle = Geod(a=axis, b=axis) if surface == 'sphere' else Geod(ellps='WGS84')
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM ('
        'LINESTRING (0 30 7 11,120 30 13 17,-120 30 19 23,0 30 29 31),'
        'POINT (37 90 41 43))',
        space=space,
    )
    distance = axis * math.radians(20.0)
    result = source.buffer(distance, metric=metric, tolerance=0.0)
    assert isinstance(result, gm.MultiPolygon)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    for latitude in [30.0, 90.0]:
        assert gm.covers(result, gm.Point(150.0, latitude, space=space))
    for latitude in [0.0, 60.0]:
        assert not gm.covers(result, gm.Point(-170.0, latitude, space=space))
    # Full parallels and poles minimize along meridians on either selected
    # surface. Ten micrometres allows backend/native coordinate rounding.
    for polygon in result:
        for ring in [polygon.exterior, *polygon.interiors]:
            for longitude, latitude in ring.coords:
                nearest = min(
                    oracle.inv(longitude, 30.0, longitude, latitude)[2],
                    oracle.inv(longitude, 90.0, longitude, latitude)[2],
                )
                assert nearest == pytest.approx(distance, abs=1e-5, rel=0.0)
    rows = gm.GeometryArray([source, None]).buffer(
        distance, metric=metric, tolerance=0.0
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None
    assert source.buffer(-distance, metric=metric, tolerance=0.0).is_empty
    assert gm.equals(
        source.buffer(3.0 * axis, metric=metric), gm.Polygon.full(space=space)
    )


def test_chart_band_buffer_uses_selected_member_union_and_saturates_at_poles() -> None:
    radius = 1_000_000.0
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='chart')
    first = gm.Polygon(
        [(0.0, -40.0), (120.0, -40.0), (-120.0, -40.0)],
        holes=[[(0.0, 20.0), (-120.0, 20.0), (120.0, 20.0)]],
        space=space,
    )
    second = gm.Polygon(
        [(0.0, 0.0), (120.0, 0.0), (-120.0, 0.0)],
        holes=[[(0.0, 70.0), (-120.0, 70.0), (120.0, 70.0)]],
        space=space,
    )
    owner = gm.GeometryCollection([first, second], space=space)
    result = owner.buffer(-math.radians(40.0) * radius, metric=metric, tolerance=0.0)
    # The selected union is [-40,70]. Eroding the original members separately
    # would erase both, although this common region still contains [0,30].
    assert not result.is_empty
    assert result.space == space
    assert gm.covers(result, gm.Point(0.0, 15.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, -1.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, 31.0, space=space))
    assert gm.equals(
        owner.buffer(math.radians(150.0) * radius, metric=metric),
        gm.Polygon.full(space=space),
    )


@pytest.mark.parametrize('offset', [-1.0, 1.0], ids=['thin-survivor', 'past-collapse'])
def test_chart_band_erosion_uses_selected_ellipsoidal_meridian_lengths(
    offset: float,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.Polygon(
        [(0.0, -40.0), (120.0, -40.0), (-120.0, -40.0)],
        holes=[[(0.0, 70.0), (-120.0, 70.0), (120.0, 70.0)]],
        space=space,
    )
    oracle = Geod(ellps='WGS84')
    _, _, width = oracle.inv(0.0, -40.0, 0.0, 70.0)
    distance = width * 0.5 + offset
    result = source.buffer(-distance, tolerance=0.0)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert result.is_empty == (offset > 0.0)
    if offset < 0.0:
        assert isinstance(result, gm.Polygon)
        _, middle, _ = oracle.fwd(0.0, -40.0, 0.0, width * 0.5)
        assert gm.covers(result, gm.Point(0.0, middle, space=space))
        # Every latitude on the two published parallels has the requested
        # meridional distance to the actual original boundary. Ten micrometres
        # allows backend/native coordinate rounding, not projection distortion.
        for boundary, original in [
            (result.exterior, -40.0),
            (result.interiors[0], 70.0),
        ]:
            for _, latitude in boundary.coords:
                _, _, measured = oracle.inv(0.0, original, 0.0, latitude)
                assert measured == pytest.approx(distance, abs=1e-5, rel=0.0)
    rows = gm.GeometryArray([source, None]).buffer(-distance, tolerance=0.0)
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None
    assert gm.equals(source.buffer(6_000_000.0), gm.Polygon.full(space=space))


@pytest.mark.parametrize('longitude', [179.999, 190.0, 359.9])
@pytest.mark.parametrize('surface', ['sphere', 'ellipsoid'])
def test_planar_meridian_buffer_uses_original_sheet_and_selected_surface(
    longitude: float,
    surface: str,
) -> None:
    metric = gm.Sphere(1_000_000.0) if surface == 'sphere' else None
    oracle = (
        Geod(a=1_000_000.0, b=1_000_000.0)
        if surface == 'sphere'
        else Geod(ellps='WGS84')
    )
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    source = gm.from_wkt(
        f'LINESTRING ZM ({longitude} -10 7 11,{longitude} 10 13 17)',
        space=space,
    )
    distance = 100_000.0
    tolerance = 20.0
    result = source.buffer(distance, metric=metric, tolerance=tolerance)
    assert isinstance(result, gm.Polygon)
    assert result.is_valid
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert gm.covers(result, source)
    coordinates = list(result.exterior.coords)
    assert all(abs(x - longitude) < 10.0 for x, _ in coordinates)
    for first, last in pairwise(coordinates):
        for x, y in [first, ((first[0] + last[0]) * 0.5, (first[1] + last[1]) * 0.5)]:
            # On this local meridian, the distance derivative has the sign of
            # minus the source-foot azimuth's north component. Endpoint clamping
            # remains a separate candidate for the round caps.
            lower, upper = -10.0, 10.0
            for _ in range(64):
                middle = (lower + upper) * 0.5
                if middle in (lower, upper):
                    break
                heading, _, _ = oracle.inv(longitude, middle, x, y)
                if math.cos(math.radians(heading)) > 0.0:
                    lower = middle
                else:
                    upper = middle
            nearest = min(
                oracle.inv(longitude, latitude, x, y)[2]
                for latitude in [-10.0, 10.0, lower, upper]
            )
            # A generated contact can inherit both incident positional targets.
            assert nearest == pytest.approx(
                distance, abs=2.0 * tolerance + 1e-5, rel=0.0
            )
    rows = gm.GeometryArray([source, None]).buffer(
        distance, metric=metric, tolerance=tolerance
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('cap', ['round', 'flat', 'square'])
def test_planar_meridian_caps_are_selected_surface_carried_images(
    cap: Literal['round', 'flat', 'square'],
) -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.LineString([(359.9, -10.0), (359.9, 10.0)], space=space)
    distance = 100_000.0
    result = source.buffer(
        distance, metric=gm.Sphere(radius), cap_style=cap, tolerance=20.0
    )
    oracle = Geod(a=radius, b=radius)
    for heading, magnitude, included in [
        (0.0, 0.8 * distance, cap != 'flat'),
        (45.0, math.sqrt(2.0) * 0.8 * distance, cap == 'square'),
    ]:
        x, y, _ = oracle.fwd(359.9, 10.0, heading, magnitude)
        x += 360.0 * round((359.9 - x) / 360.0)
        assert gm.covers(result, gm.Point(x, y, space=space)) == included


@pytest.mark.parametrize('surface', ['sphere', 'ellipsoid'])
@pytest.mark.parametrize(
    ('first', 'last'),
    [
        ((190.0, 40.0), (220.0, 40.0)),
        ((190.0, -20.0), (210.0, 50.0)),
    ],
    ids=['parallel', 'oblique'],
)
def test_planar_line_buffer_measures_its_literal_source_continuum(
    surface: str,
    first: tuple[float, float],
    last: tuple[float, float],
) -> None:
    metric = gm.Sphere(1_000_000.0) if surface == 'sphere' else None
    oracle = (
        Geod(a=1_000_000.0, b=1_000_000.0)
        if surface == 'sphere'
        else Geod(ellps='WGS84')
    )
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    source = gm.LineString([first, last], space=space)
    distance, tolerance = 10_000.0, 2.0
    result = source.buffer(distance, metric=metric, tolerance=tolerance)
    assert isinstance(result, gm.Polygon)
    assert result.is_valid
    assert result.space == space
    assert gm.covers(result, source)

    def nearest(x: float, y: float) -> float:
        def separation(parameter: float) -> float:
            longitude = first[0] + parameter * (last[0] - first[0])
            latitude = first[1] + parameter * (last[1] - first[1])
            return oracle.inv(longitude, latitude, x, y)[2]

        # These local angular straight paths have one nearest-source basin.
        # Minimize over the actual literal continuum, not the endpoint geodesic.
        lower, upper = 0.0, 1.0
        fraction = (math.sqrt(5.0) - 1.0) * 0.5
        left, right = upper - fraction, lower + fraction
        left_distance, right_distance = separation(left), separation(right)
        for _ in range(64):
            if left_distance < right_distance:
                upper, right, right_distance = right, left, left_distance
                left = upper - fraction * (upper - lower)
                left_distance = separation(left)
            else:
                lower, left, left_distance = left, right, right_distance
                right = lower + fraction * (upper - lower)
                right_distance = separation(right)
        return min(separation(0.0), separation(1.0), left_distance, right_distance)

    coordinates = list(result.exterior.coords)
    assert all(first[0] - 2.0 < x < last[0] + 2.0 for x, _ in coordinates)
    for start, end in pairwise(coordinates):
        for x, y in [start, ((start[0] + end[0]) * 0.5, (start[1] + end[1]) * 0.5)]:
            assert nearest(x, y) == pytest.approx(
                distance, abs=2.0 * tolerance + 1e-5, rel=0.0
            )


@pytest.mark.parametrize('surface', ['sphere', 'ellipsoid'])
def test_planar_round_buffer_distinguishes_pole_crossing_from_nearby_support(
    surface: str,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    metric = gm.Sphere(6_371_000.0) if surface == 'sphere' else None
    crossing = gm.LineString([(10.0, 89.8), (10.0, 89.9)], space=space)
    nearby = gm.LineString([(10.0, 89.4), (10.0, 89.5)], space=space)
    # The north pole is about 11 km from the first endpoint cap and 56 km
    # from the second. A conservative admission decline alone is not crossing.
    with pytest.raises(gm.GeometryError, match='to_space'):
        crossing.buffer(20_000.0, metric=metric, cap_style='round', tolerance=20.0)
    result = nearby.buffer(20_000.0, metric=metric, cap_style='round', tolerance=20.0)
    assert isinstance(result, gm.Polygon)
    assert result.is_valid
    assert result.space == space
    assert gm.covers(result, nearby)


@pytest.mark.parametrize('end', [359.0, 360.0])
def test_planar_line_buffer_rejects_a_complete_longitude_image(end: float) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.LineString([(0.0, 0.0), (end, 0.0)], space=space)
    # The first source stays below one turn but its round caps cross that width.
    # The second source already contains the entire period.
    with pytest.raises(gm.GeometryError, match='to_space'):
        source.buffer(20_000.0, metric=gm.Sphere(1_000_000.0), tolerance=20.0)


def test_planar_multipart_buffer_admits_each_selected_longitude_sheet() -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION(LINESTRING EMPTY,'
        'MULTILINESTRING(EMPTY,(190 -10,190 0,190 10),'
        '(1000 -10,1000 0,1000 10),EMPTY))',
        space=space,
    )
    result = source.buffer(10_000.0, metric=gm.Sphere(1_000_000.0), tolerance=2.0)
    assert isinstance(result, gm.MultiPolygon)
    assert len(result) == 2
    assert result.space == space
    assert result.is_valid
    assert gm.covers(result, source)
    extents = sorted(
        (
            min(x for x, _ in polygon.exterior.coords),
            max(x for x, _ in polygon.exterior.coords),
        )
        for polygon in result
    )
    assert 180.0 < extents[0][0] < extents[0][1] < 200.0
    assert 990.0 < extents[1][0] < extents[1][1] < 1010.0
    for longitude in [190.0, 1000.0]:
        assert gm.covers(result, gm.Point(longitude + 0.2, 0.0, space=space))
        assert not gm.covers(result, gm.Point(longitude + 2.0, 0.0, space=space))


@pytest.mark.parametrize('with_line', [False, True])
def test_planar_constant_paths_supply_independent_shared_disks(
    with_line: bool,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    line = '(190 -10,190 10),' if with_line else ''
    source = gm.from_wkt(
        f'MULTILINESTRING(EMPTY,{line}(190 20,190 20),(1000 20,1000 20),EMPTY)',
        space=space,
    )
    metric = gm.Sphere(1_000_000.0)
    result = source.buffer(10_000.0, metric=metric, tolerance=2.0)
    assert isinstance(result, gm.MultiPolygon)
    assert len(result) == 2 + int(with_line)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert result.is_valid
    for longitude in [190.0, 1000.0]:
        assert gm.covers(result, gm.Point(longitude + 0.2, 20.0, space=space))
        assert not gm.covers(result, gm.Point(longitude + 2.0, 20.0, space=space))
    assert not gm.covers(result, gm.Point(190.0, 15.0, space=space))
    rows = gm.GeometryArray([source, None]).buffer(
        10_000.0, metric=metric, tolerance=2.0
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('consuming', [False, True])
def test_planar_areal_buffer_uses_normalized_support_and_independent_supplies(
    consuming: bool,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    plain = gm.from_wkt('POLYGON((190 0,200 0,200 10,190 0))', space=space)
    retraced = gm.from_wkt(
        'POLYGON((190 0,200 0,205 0,200 0,200 10,190 0))',
        space=space,
    )
    metric = gm.Sphere(1_000_000.0)
    options = {
        'metric': metric,
        'tolerance': 5.0,
        'join_style': 'miter' if consuming else 'round',
        'miter_limit': 0.1 if consuming else 5.0,
    }
    expected = plain.buffer(10_000.0, **options)
    result = retraced.buffer(10_000.0, **options)
    assert gm.equals(result, expected)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert gm.covers(result, plain)
    assert not gm.covers(result, gm.Point(204.9, -0.2, space=space))
    owner = gm.GeometryCollection(
        [
            retraced,
            gm.LineString([(200.0, 0.0), (205.0, 0.0)], space=space),
            gm.Point(190.0, 20.0, space=space),
        ],
        space=space,
    )
    combined = owner.buffer(10_000.0, **options)
    assert gm.covers(combined, gm.Point(204.9, -0.2, space=space))
    assert gm.covers(combined, gm.Point(190.2, 20.0, space=space))


def test_literal_areal_consumption_owns_normalized_carriers_not_canceled_spurs() -> (
    None
):
    axis = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='planar')
    plain = gm.from_wkt('POLYGON((190 0,200 0,200 10,190 0))', space=space)
    fragmented = gm.from_wkt(
        'POLYGON((190 0,200 0,200 .01,205 .01,200 .01,200 10,190 0))',
        space=space,
    )
    assert gm.equals(fragmented, plain)
    metric = gm.Sphere(axis)
    options = {
        'metric': metric,
        'tolerance': 0.5,
        'join_style': 'miter',
        'miter_limit': 0.1,
    }
    longitude, latitude, _ = Geod(a=axis, b=axis).fwd(
        200.0, 0.0, math.degrees(math.atan2(0.5, 0.1)), 10_000.0 * math.hypot(0.5, 0.1)
    )
    probe = gm.Point(longitude + 360.0, latitude, space=space)
    canceled = gm.Point(204.0, 0.01, space=space)
    for source in [plain, fragmented]:
        result = source.buffer(10_000.0, **options)
        # The cut reaches beyond the first tiny native boundary fragment.
        assert not gm.covers(result, probe)
        assert not gm.covers(result, canceled)
    independent = gm.LineString([(200.0, 0.0), (200.0, 15.0)], space=space)
    combined = gm.GeometryCollection([fragmented, independent], space=space).buffer(
        10_000.0, **options
    )
    assert gm.covers(combined, probe)
    assert not gm.covers(combined, canceled)


@pytest.mark.parametrize('surface', ['sphere', 'ellipsoid'])
@pytest.mark.parametrize('consuming', [False, True])
def test_planar_areal_erosion_uses_original_literal_boundary_distance(
    surface: str,
    consuming: bool,
) -> None:
    metric = gm.Sphere(1_000_000.0) if surface == 'sphere' else None
    oracle = (
        Geod(a=1_000_000.0, b=1_000_000.0)
        if surface == 'sphere'
        else Geod(ellps='WGS84')
    )
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    source = gm.from_wkt(
        'POLYGON ZM((190 -10 7 11,210 -10 13 17,'
        '210 10 19 23,190 10 29 31,190 -10 7 11))',
        space=space,
    )
    distance = 10_000.0
    options = {
        'metric': metric,
        'tolerance': 5.0,
        'join_style': 'miter' if consuming else 'round',
        'miter_limit': 0.1 if consuming else 5.0,
    }
    result = source.buffer(-distance, **options)
    assert isinstance(result, gm.Polygon)
    assert result.is_valid
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert gm.covers(result, gm.Point(200.0, 0.0, space=space))
    for longitude, latitude, heading in [(190.0, 0.0, 90.0), (200.0, 10.0, 180.0)]:
        for fraction, included in [(0.5, False), (1.5, True)]:
            x, y, _ = oracle.fwd(longitude, latitude, heading, fraction * distance)
            x += 360.0 * round((longitude - x) / 360.0)
            assert gm.covers(result, gm.Point(x, y, space=space)) == included
    rows = gm.GeometryArray([source, None]).buffer(-distance, **options)
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


def test_planar_erosion_unions_original_areas_before_neighborhood_composition() -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION('
        'POLYGON((190 -10,200 -10,200 10,190 10,190 -10)),'
        'POLYGON((199 -10,209 -10,209 10,199 10,199 -10)),'
        'LINESTRING(190.1 -10,190.1 10),POINT(190.1 0))',
        space=space,
    )
    result = source.buffer(-10_000.0, metric=gm.Sphere(1_000_000.0), tolerance=5.0)
    assert result.is_valid
    # Independent erosion of the two rectangles would leave a gap here.
    assert gm.covers(result, gm.Point(199.5, 0.0, space=space))
    # A separate line/point does not protect area from regularized erosion.
    assert not gm.covers(result, gm.Point(190.1, 0.0, space=space))


@pytest.mark.parametrize('join', ['round', 'bevel', 'miter'])
def test_planar_areal_corner_style_uses_its_selected_native_boundary(
    join: Literal['round', 'bevel', 'miter'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.from_wkt('POLYGON((190 0,200 0,200 10,190 10,190 0))', space=space)
    radius, distance = 1_000_000.0, 10_000.0
    result = source.buffer(
        distance,
        metric=gm.Sphere(radius),
        cap_style='square',
        join_style=join,
        miter_limit=5.0,
        tolerance=2.0,
    )
    assert result.is_valid
    assert gm.covers(result, source)
    oracle = Geod(a=radius, b=radius)
    for fraction, included in [(0.8, join != 'bevel'), (1.1, join == 'miter')]:
        x, y, _ = oracle.fwd(200.0, 0.0, 135.0, fraction * distance)
        x += 360.0 * round((200.0 - x) / 360.0)
        assert gm.covers(result, gm.Point(x, y, space=space)) == included


@pytest.mark.parametrize('model', ['planar', 'spherical'])
def test_polygon_residual_ends_and_original_line_caps_remain_independent(
    model: Literal['planar', 'spherical'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION(POLYGON((190 0,200 0,195 0,190 0)),'
        'LINESTRING(1000 0,1000 10))',
        space=space,
    )
    result = source.buffer(
        10_000.0,
        metric=gm.Sphere(1_000_000.0),
        cap_style='flat',
        tolerance=2.0,
    )
    assert result.space == space
    assert result.is_valid
    assert gm.covers(result, gm.Point(200.4, 0.0, space=space))
    assert not gm.covers(result, gm.Point(1000.0, 10.3, space=space))


@pytest.mark.parametrize('join', ['round', 'bevel', 'miter'])
def test_planar_polyline_join_carries_the_original_corner(
    join: Literal['round', 'bevel', 'miter'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.LineString([(190.0, 0.0), (200.0, 0.0), (200.0, 10.0)], space=space)
    radius, distance = 1_000_000.0, 10_000.0
    result = source.buffer(
        distance,
        metric=gm.Sphere(radius),
        join_style=join,
        miter_limit=5.0,
        tolerance=2.0,
    )
    assert result.space == space
    assert result.is_valid
    oracle = Geod(a=radius, b=radius)
    for fraction, included in [(0.8, join != 'bevel'), (1.1, join == 'miter')]:
        x, y, _ = oracle.fwd(200.0, 0.0, 135.0, fraction * distance)
        x += 360.0 * round((200.0 - x) / 360.0)
        assert gm.covers(result, gm.Point(x, y, space=space)) == included


def test_planar_sided_literal_buffer_has_flat_ends_and_reverses_side() -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.from_wkt('LINESTRING ZM(190 0 7 11,200 0 13 17)', space=space)
    reverse = gm.from_wkt('LINESTRING ZM(200 0 13 17,190 0 7 11)', space=space)
    metric = gm.Sphere(1_000_000.0)
    left = source.buffer(10_000.0, metric=metric, side='left', tolerance=2.0)
    reverse_right = reverse.buffer(10_000.0, metric=metric, side='right', tolerance=2.0)
    assert left.space == space
    assert left.coordinate_axes == 'XY'
    assert left.is_valid
    assert gm.equals(left, reverse_right)
    assert gm.covers(left, gm.Point(199.9, 0.2, space=space))
    assert not gm.covers(left, gm.Point(200.1, 0.2, space=space))
    assert not gm.covers(left, gm.Point(190.1, -0.2, space=space))


@pytest.mark.parametrize('longitude', [179.999, 190.0, 359.9])
def test_planar_point_buffer_keeps_its_original_longitude_sheet(
    longitude: float,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    center = gm.Point(longitude, 0.0, space=space)
    result = center.buffer(100_000.0, metric=gm.Sphere(1_000_000.0), tolerance=0.5)
    assert isinstance(result, gm.Polygon)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert gm.covers(result, center)
    coordinates = np.asarray(list(result.exterior.coords))
    # A 0.1-radian disk at the equator stays within ten degrees of its source.
    assert np.max(np.abs(coordinates[:, 0] - longitude)) < 10.0


@pytest.mark.parametrize(
    ('model', 'latitudes'),
    [('chart', (40.0, 40.0)), ('spherical', (20.0, 50.0))],
)
def test_normal_offset_preserves_displacement_from_large_longitude_alias(
    model: Literal['chart', 'spherical'],
    latitudes: tuple[float, float],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    aliased = gm.LineString([(1.0e20, latitudes[0]), (20.0, latitudes[1])], space=space)
    canonical = gm.LineString(
        [(-80.0, latitudes[0]), (20.0, latitudes[1])], space=space
    )
    metric = gm.Sphere(1_000_000.0)
    result = aliased.offset_curve(100_000.0, metric=metric, mode='raw', tolerance=0.5)
    reference = canonical.offset_curve(
        100_000.0, metric=metric, mode='raw', tolerance=0.5
    )
    assert result.space == space
    np.testing.assert_allclose(
        np.asarray(list(result.coords)),
        np.asarray(list(reference.coords)),
        rtol=0.0,
        atol=2.0e-11,
    )


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_parallel_offset_retains_original_model_branch_and_endpoint_fields(
    model: Literal['planar', 'chart'],
    mode: Literal['raw', 'clean'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.LineString(
        [(179.999, 40.0), (190.0, 40.0)],
        z=[2.0, 6.0],
        m=[10.0, 20.0],
        space=space,
    )
    result = source.offset_curve(1_000_000.0, mode=mode, tolerance=0.5)
    assert result.space == space
    assert result.geometry_type == 'LineString'
    assert result.coordinate_axes == 'XYZM'
    coordinates = np.asarray(list(result.coords))
    expected_latitude = GEOD.fwd(0.0, 40.0, 0.0, 1_000_000.0)[1]
    np.testing.assert_allclose(
        coordinates[:, 1], expected_latitude, rtol=0.0, atol=2.0e-11
    )
    np.testing.assert_allclose(
        coordinates[[0, -1], 0],
        [179.999, 190.0 if model == 'planar' else -170.0],
        rtol=0.0,
        atol=2.0e-11,
    )
    np.testing.assert_array_equal(coordinates[[0, -1], 2:], [[2.0, 10.0], [6.0, 20.0]])


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_parallel_normal_uses_literal_or_quotient_source_direction(
    model: Literal['planar', 'chart'],
    mode: Literal['raw', 'clean'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.LineString([(170.0, 40.0), (-170.0, 40.0)], space=space)
    result = source.offset_curve(1_000_000.0, mode=mode, tolerance=0.5)
    assert result.space == space
    assert result.geometry_type == 'LineString'
    expected_latitude = GEOD.fwd(
        170.0, 40.0, 180.0 if model == 'planar' else 0.0, 1_000_000.0
    )[1]
    coordinates = np.asarray(list(result.coords))
    np.testing.assert_allclose(
        coordinates[:, 1], expected_latitude, rtol=0.0, atol=2.0e-11
    )


def test_planar_full_parallel_offset_names_geographic_space_alternative() -> None:
    source = gm.LineString(
        [(0.0, 40.0), (360.0, 40.0)],
        space=gm.Space(crs='OGC:CRS84', model='planar'),
    )
    with pytest.raises(gm.GeometryError, match='to_space'):
        source.offset_curve(1_000_000.0, mode='raw')


@pytest.mark.parametrize('spherical', [False, True])
def test_literal_consuming_buffer_preserves_independent_original_strip(
    spherical: bool,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    source = gm.LineString([(190.0, 0.0), (200.0, 0.0), (200.0, 10.0)], space=space)
    independent = gm.LineString([(200.0, 0.0), (200.0, 15.0)], space=space)
    joined = gm.GeometryCollection([source, independent], space=space)
    metric = gm.Sphere(1_000_000.0) if spherical else None
    geod = Geod(a=1_000_000.0, b=1_000_000.0) if spherical else GEOD
    distance = 100_000.0
    longitude, latitude, _ = geod.fwd(
        200.0,
        0.0,
        math.degrees(math.atan2(0.5, 0.1)),
        distance * math.hypot(0.5, 0.1),
    )
    probe = gm.Point(longitude + 360.0, latitude, space=space)
    options = {
        'cap_style': 'flat',
        'join_style': 'miter',
        'tolerance': 0.25,
        'metric': metric,
    }
    small = source.buffer(distance, miter_limit=0.1, **options)
    larger = source.buffer(distance, miter_limit=0.5, **options)
    restored = joined.buffer(distance, miter_limit=0.1, **options)
    assert small.space == larger.space == restored.space == space
    assert not gm.covers(small, probe)
    assert gm.covers(larger, probe)
    # The independent vertical edge starts at the genuine L corner but has no
    # such authored join. Its positive strip survives the other path's cut.
    assert gm.covers(restored, probe)
    rows = gm.GeometryArray([source, None, joined]).buffer(
        distance, miter_limit=0.1, **options
    )
    first, missing, last = rows
    assert first is not None and last is not None and missing is None
    assert not gm.covers(first, probe) and gm.covers(last, probe)


@pytest.mark.parametrize('sign', [-1.0, 1.0])
def test_chart_clean_keeps_seam_ports_and_original_sampler_receipts(
    sign: float,
) -> None:
    axis, distance = 1_000_000.0, 10_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.LineString(
        [(170.0, 0.0), (190.0, 0.0)],
        z=[2.0, 6.0],
        m=[10.0, 20.0],
        space=space,
    )
    owner = gm.GeometryCollection(
        [gm.from_wkt('LINESTRING ZM EMPTY', space=space), source],
        space=space,
    )
    result = owner.offset_curve(sign * distance, metric=gm.Sphere(axis))
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space and result[0].is_empty
    visible = result[1]
    assert isinstance(visible, gm.LineString)
    assert visible.coordinate_axes == 'XYZM'
    coordinates = np.asarray(list(visible.coords))
    longitude = coordinates[:, 0]
    # The native encoder canonically spells the seam at the negative half-period.
    # Its map-cut receipts cannot masquerade as either original endpoint.
    assert np.any(longitude == -180.0)
    lifted = np.where(longitude < 0.0, longitude + 360.0, longitude)
    assert np.all(np.diff(lifted) >= 0.0)
    fraction = (lifted - 170.0) / 20.0
    np.testing.assert_allclose(
        coordinates[:, 1],
        sign * math.degrees(distance / axis),
        rtol=0.0,
        atol=1e-10,
    )
    np.testing.assert_allclose(
        coordinates[:, 2], 2.0 + 4.0 * fraction, rtol=0.0, atol=1e-9
    )
    np.testing.assert_allclose(
        coordinates[:, 3], 10.0 + 10.0 * fraction, rtol=0.0, atol=1e-9
    )
    rows = gm.GeometryArray([owner, None, owner])[[2, 0, 1]].offset_curve(
        sign * distance, metric=gm.Sphere(axis)
    )
    assert rows[2] is None
    for index in [0, 1]:
        item = rows[index]
        assert item is not None and gm.equals_identical(item, result)


@pytest.mark.parametrize(
    ('cap', 'extends_before_start'),
    [('round', True), ('square', True), ('flat', False)],
)
def test_chart_native_buffer_keeps_requested_caps_across_the_seam(
    cap: Literal['round', 'square', 'flat'],
    extends_before_start: bool,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.LineString([(170.0, 0.0), (190.0, 0.0)], space=space)
    result = source.buffer(
        10_000.0, cap_style=cap, metric=gm.Sphere(1_000_000.0), tolerance=1.0
    )
    assert result.space == space
    assert gm.covers(result, gm.Point(180.0, 0.0, space=space))
    assert gm.covers(result, gm.Point(-179.0, 0.0, space=space))
    assert not gm.covers(result, gm.Point(180.0, 1.0, space=space))
    assert gm.covers(result, gm.Point(169.8, 0.0, space=space)) == extends_before_start


@pytest.mark.parametrize('sign', [-1.0, 1.0])
@pytest.mark.parametrize('model', ['planar', 'chart'])
def test_affine_clean_uses_whole_owner_and_original_cut_parameters(
    sign: float,
    model: Literal['planar', 'chart'],
) -> None:
    axis, distance, tolerance = 1_000_000.0, 10_000.0, 1.0
    radius = distance / axis
    space = gm.Space(crs='OGC:CRS84', model=model, epoch=2020.5)
    first = gm.LineString(
        [(190.0, 0.0), (210.0, 0.0)],
        z=[10.0, 110.0],
        m=[20.0, 220.0],
        space=space,
    )
    blocker = gm.LineString(
        [(200.0, sign * math.degrees(radius)), (210.0, sign * math.degrees(radius))],
        z=[-100.0, -100.0],
        m=[-200.0, -200.0],
        space=space,
    )
    owner = gm.GeometryCollection(
        [first, gm.from_wkt('LINESTRING ZM EMPTY', space=space), blocker],
        space=space,
    )
    result = owner.offset_curve(
        sign * distance, metric=gm.Sphere(axis), tolerance=tolerance
    )
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space and result[1].is_empty
    visible = result[0]
    assert isinstance(visible, gm.LineString)
    assert visible.coordinate_axes == 'XYZM'
    coordinates = np.asarray(list(visible.coords))
    if model == 'chart':
        coordinates[:, 0] = np.where(
            coordinates[:, 0] < 0.0, coordinates[:, 0] + 360.0, coordinates[:, 0]
        )
    # The blocker starts on the requested first normal. Its end disk cuts that
    # normal where the two same-latitude points are exactly radius apart.
    delta = math.acos(
        (math.cos(radius) - math.sin(radius) ** 2) / math.cos(radius) ** 2
    )
    cut = 200.0 - math.degrees(delta)
    geod = Geod(a=axis, b=axis)
    _, _, error = geod.inv(
        coordinates[-1, 0], coordinates[-1, 1], cut, sign * math.degrees(radius)
    )
    assert error <= 2.0 * tolerance
    assert coordinates[0, 0] == 190.0 and coordinates[-1, 0] < 200.0
    fraction = (coordinates[:, 0] - 190.0) / 20.0
    np.testing.assert_allclose(
        coordinates[:, 2], 10.0 + 100.0 * fraction, rtol=0.0, atol=1e-9
    )
    np.testing.assert_allclose(
        coordinates[:, 3], 20.0 + 200.0 * fraction, rtol=0.0, atol=1e-9
    )
    assert not result[2].is_empty
    rows = gm.GeometryArray([owner, None, owner])[[2, 0, 1]].offset_curve(
        sign * distance, metric=gm.Sphere(axis), tolerance=tolerance
    )
    assert rows[2] is None
    for index in [0, 1]:
        item = rows[index]
        assert item is not None and gm.equals_identical(item, result)


@pytest.mark.parametrize(
    ('frame', 'crs'),
    [
        ('south-degree', EAST_DEGREE_SOUTH_LATITUDE_CRS),
        ('west-radian-south-grad', WEST_RADIAN_SOUTH_GRAD_CRS),
    ],
)
def test_chart_native_buffer_keeps_axis_orientation_at_a_seam(
    frame: str,
    crs: str,
) -> None:
    space = gm.Space(crs=crs, model='chart')
    source = gm.LineString(
        [
            _native_geographic_xy(frame, 170.0, 0.0),
            _native_geographic_xy(frame, 190.0, 0.0),
        ],
        space=space,
    )
    metric = gm.Sphere(1_000_000.0)
    result = source.buffer(10_000.0, metric=metric, cap_style='flat', tolerance=1.0)
    assert result.space == space
    for longitude, latitude, covered in [
        (180.0, 0.0, True),
        (180.0, 0.2, True),
        (180.0, -0.2, True),
        (180.0, 1.0, False),
        (169.8, 0.0, False),
    ]:
        probe = gm.Point(
            *_native_geographic_xy(frame, longitude, latitude), space=space
        )
        assert gm.covers(result, probe) == covered


def test_chart_areal_erosion_uses_one_selected_union_across_the_seam() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    first = gm.Polygon(
        [(170.0, -10.0), (180.0, -10.0), (180.0, 10.0), (170.0, 10.0)],
        space=space,
    )
    second = gm.Polygon(
        [(180.0, -10.0), (190.0, -10.0), (190.0, 10.0), (180.0, 10.0)],
        space=space,
    )
    owner = gm.GeometryCollection([first, second], space=space)
    result = owner.buffer(-10_000.0, metric=gm.Sphere(1_000_000.0), tolerance=1.0)
    assert result.space == space
    # Separate member erosions open a false gap along their shared native bank.
    assert gm.covers(result, gm.Point(180.0, 0.0, space=space))
    assert gm.covers(result, gm.Point(-179.0, 9.3, space=space))
    assert not gm.covers(result, gm.Point(-179.0, 9.7, space=space))
    assert not gm.covers(result, gm.Point(170.2, 0.0, space=space))


def test_chart_areal_buffer_requires_explicit_repair_of_retraced_spur() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    ordinary = gm.Polygon(
        [(170.0, 0.0), (190.0, 0.0), (190.0, 20.0), (170.0, 20.0)],
        space=space,
    )
    spurred = gm.Polygon(
        [
            (170.0, 0.0),
            (190.0, 0.0),
            (190.0, 25.0),
            (190.0, 0.0),
            (190.0, 20.0),
            (170.0, 20.0),
        ],
        space=space,
    )
    probe = gm.Point(190.0, 24.0, space=space)
    metric = gm.Sphere(1_000_000.0)
    options = {'metric': metric, 'tolerance': 1.0, 'join_style': 'miter'}
    assert not spurred.is_valid
    with pytest.raises(gm.InvalidGeometryError):
        spurred.buffer(10_000.0, **options)
    repaired = spurred.make_valid()
    assert gm.equals(repaired, ordinary)
    baseline = ordinary.buffer(10_000.0, **options)
    result = repaired.buffer(10_000.0, **options)
    assert not gm.covers(baseline, probe) and not gm.covers(result, probe)
    independent = gm.LineString([(190.0, 20.0), (190.0, 25.0)], space=space)
    restored = gm.GeometryCollection([repaired, independent], space=space).buffer(
        10_000.0, **options
    )
    assert gm.covers(restored, probe)


def test_chart_complement_erosion_retains_its_original_pole_seed() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    excluded = gm.Polygon(
        [(170.0, -10.0), (190.0, -10.0), (190.0, 10.0), (170.0, 10.0)],
        space=space,
    )
    original = gm.difference(gm.Polygon.full(space=space), excluded)
    result = original.buffer(-10_000.0, metric=gm.Sphere(1_000_000.0), tolerance=1.0)
    assert gm.covers(result, gm.Point(0.0, 90.0, space=space))
    assert gm.covers(result, gm.Point(180.0, 11.0, space=space))
    assert not gm.covers(result, gm.Point(180.0, 10.2, space=space))
    assert not gm.covers(result, gm.Point(180.0, 0.0, space=space))


@pytest.mark.parametrize(
    'axis',
    [None, 1e-250, 1e250],
    ids=['crs-ellipsoid', 'tiny-selected-sphere', 'huge-selected-sphere'],
)
def test_chart_surface_diameter_distinguishes_round_neighborhood_and_erosion(
    axis: float | None,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.Polygon(
        [(170.0, -10.0), (190.0, -10.0), (190.0, 10.0), (170.0, 10.0)],
        space=space,
    )
    metric = None if axis is None else gm.Sphere(axis)
    eroded = source.buffer(-1e300, metric=metric)
    assert eroded.is_empty and eroded.space == space
    full = gm.Polygon.full(space=space)
    assert gm.equals(full.buffer(-1e300, metric=metric), full)
    assert gm.equals(source.buffer(1e300, metric=metric), full)
    line = gm.LineString([(0.0, -80.0), (0.0, 80.0)], space=space)
    assert gm.equals(line.buffer(1e300, metric=metric), full)
    shell = [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0), (0.0, 0.0)]
    canceled = gm.Polygon(shell, holes=[shell[::-1]], space=space)
    retained = gm.Polygon(shell, holes=[shell], space=space)
    interior = gm.Point(2.0, 2.0, space=space)
    assert not gm.covers(canceled, interior)
    assert gm.covers(retained, interior)
    assert canceled.buffer(1e300, metric=metric).is_empty
    assert gm.equals(retained.buffer(1e300, metric=metric), full)


def test_sphere_buffer_covers_surface_above_antipodal_distance() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    axis = 1_000_000.0
    distance = 3.2 * axis
    metric = gm.Sphere(axis)
    full = gm.Polygon.full(space=space)
    point = gm.Point(0.0, 0.0, space=space)
    line = gm.LineString([(0.0, -10.0), (0.0, 10.0)], space=space)
    proper = point.buffer(2.5 * axis, metric=metric, tolerance=100.0)
    assert gm.covers(proper, point)
    assert not gm.covers(proper, gm.Point(180.0, 0.0, space=space))
    assert gm.equals(point.buffer(distance, metric=metric), full)
    assert gm.equals(line.buffer(distance, metric=metric), full)
    rows = gm.GeometryArray([point, None, line])[[2, 1, 0]].buffer(
        distance, metric=metric
    )
    first = rows[0]
    last = rows[2]
    assert first is not None
    assert gm.equals(first, full)
    assert rows[1] is None
    assert last is not None
    assert gm.equals(last, full)


@pytest.mark.parametrize(
    ('centers', 'degrees', 'probes', 'full'),
    [
        (
            [(0.0, 90.0), (30.0, -90.0)],
            20.0,
            [
                (0.0, 90.0, True),
                (0.0, -90.0, True),
                (0.0, 0.0, False),
                (0.0, 75.0, True),
                (0.0, 65.0, False),
            ],
            False,
        ),
        (
            [(0.0, 0.0), (60.0, 0.0)],
            110.0,
            [
                (0.0, 0.0, True),
                (60.0, 0.0, True),
                (0.0, 90.0, True),
                (0.0, -90.0, True),
                (210.0, 0.0, False),
            ],
            False,
        ),
        ([(0.0, 0.0), (120.0, 0.0), (-120.0, 0.0)], 100.0, [], True),
    ],
    ids=[
        'no-common-pole-exterior',
        'large-complement-lens',
        'full-without-a-pair-proof',
    ],
)
def test_chart_point_neighborhood_union_uses_each_actual_cap_background(
    centers: list[tuple[float, float]],
    degrees: float,
    probes: list[tuple[float, float, bool]],
    full: bool,
) -> None:
    axis = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.MultiPoint(centers, space=space)
    metric = gm.Sphere(axis)
    distance = math.radians(degrees) * axis
    result = source.buffer(distance, metric=metric, tolerance=1_000.0)
    assert result.space == space
    assert gm.equals(result, gm.Polygon.full(space=space)) == full
    for longitude, latitude, covered in probes:
        assert gm.covers(result, gm.Point(longitude, latitude, space=space)) == covered
    mixed = gm.GeometryCollection(
        [
            gm.LineString([centers[0], centers[0]], space=space),
            gm.MultiPoint(centers[1:], space=space),
            gm.Polygon([], space=space),
        ],
        space=space,
    )
    assert gm.equals(mixed.buffer(distance, metric=metric, tolerance=1_000.0), result)
    rows = gm.GeometryArray([source, None, source])[[2, 0, 1]].buffer(
        distance, metric=metric, tolerance=1_000.0
    )
    assert rows[2] is None
    for index in [0, 1]:
        item = rows[index]
        assert item is not None and gm.equals(item, result)


@pytest.mark.parametrize(
    ('coordinates', 'degrees', 'outside'),
    [
        ([(0.0, 0.0), (60.0, 0.0)], 110.0, (210.0, 0.0)),
        ([(0.0, -60.0), (0.0, 60.0)], 100.0, (180.0, 0.0)),
        ([(0.0, -40.0), (0.0, 0.0), (120.0, 0.0)], 100.0, (240.0, 30.0)),
    ],
    ids=['equatorial-minor-arc', 'meridional-minor-arc', 'joined-minor-arcs'],
)
def test_chart_large_round_minor_arcs_share_their_actual_endpoint_disk_union(
    coordinates: list[tuple[float, float]], degrees: float, outside: tuple[float, float]
) -> None:
    axis = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.LineString(coordinates, space=space)
    metric = gm.Sphere(axis)
    distance = math.radians(degrees) * axis
    result = source.buffer(distance, metric=metric, tolerance=1_000.0)
    endpoints = gm.MultiPoint(coordinates, space=space).buffer(
        distance, metric=metric, tolerance=1_000.0
    )
    assert result.space == space
    assert gm.equals(result, endpoints)
    assert not gm.covers(result, gm.Point(*outside, space=space))
    for point in [*coordinates, (0.0, 90.0), (0.0, -90.0)]:
        assert gm.covers(result, gm.Point(*point, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize(
    'model',
    ['planar', 'chart'],
    ids=['literal-sheet', 'native-chart-branch'],
)
def test_near_meridian_buffer_uses_its_actual_source_curvature(
    metric: gm.Sphere | None,
    model: Literal['planar', 'chart'],
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model=model, epoch=2020.5)
    source = gm.LineString([(0.0, 70.0), (1.0, 80.0)], space=space)
    radians = 0.1 if model == 'planar' else 0.12
    distance = axis * radians
    result = source.buffer(distance, metric=metric, tolerance=100.0)
    assert result.space == space
    assert gm.covers(result, source)
    oracle = Geod(a=axis, b=axis) if metric is not None else GEOD
    for travel, covered in [(0.5 * distance, True), (1.5 * distance, False)]:
        longitude, latitude, _ = oracle.fwd(0.0, 70.0, 180.0, travel)
        assert gm.covers(result, gm.Point(longitude, latitude, space=space)) == covered


def test_chart_two_record_oblique_raw_offset_keeps_original_normal_and_fields() -> None:
    axis = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM(LINESTRING ZM(10 10 1 3,12 10 2 4),'
        'LINESTRING ZM(0 0 7 11,1 1 13 17))',
        space=space,
    )
    distance = 1_000.0
    result = source.offset_curve(
        distance, metric=gm.Sphere(axis), mode='raw', tolerance=1.0
    )
    assert result.space == space
    assert isinstance(result, gm.GeometryCollection)
    oblique = result[1]
    assert isinstance(oblique, gm.LineString)
    coordinates = list(oblique.coords)
    assert coordinates[0][2:] == (7.0, 11.0)
    assert coordinates[-1][2:] == (13.0, 17.0)
    longitude, latitude, _ = Geod(a=axis, b=axis).fwd(0.0, 0.0, -45.0, distance)
    assert coordinates[0][:2] == pytest.approx((longitude, latitude), abs=1e-10)


def test_chart_two_record_half_turn_raw_offset_retains_the_original_branch() -> None:
    axis = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 0 2 10,180 0 8 20)', space=space)
    result = source.offset_curve(
        axis * math.radians(1.0),
        metric=gm.Sphere(axis),
        mode='raw',
        tolerance=1e300,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    coordinates = list(result.coords)
    assert len(coordinates) >= 3
    middle = min(coordinates, key=lambda coordinate: abs(coordinate[0] - 90.0))
    assert middle == pytest.approx((90.0, 1.0, 5.0, 15.0), abs=1e-9)
    assert coordinates[0][2:] == (2.0, 10.0)
    assert coordinates[-1][2:] == (8.0, 20.0)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize(
    ('wkt', 'last_latitude'),
    [
        ('LINESTRING ZM (0 80 7 11,0 82.5 9 15,0 85 13 17)', 85.0),
        ('LINESTRING ZM (0 80 7 11,360 90 13 17)', 90.0),
    ],
    ids=['pole-inside-cap-longer-raw', 'polar-endpoint-alias-two-record-raw'],
)
def test_chart_regional_meridian_footprint_crosses_the_coordinate_pole(
    wkt: str,
    last_latitude: float,
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    angle = math.radians(10.0)
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(wkt, space=space)
    distance = axis * angle
    result = source.buffer(distance, metric=metric, tolerance=1_000.0)
    assert result.space == space
    assert gm.covers(result, source)
    assert gm.covers(result, gm.Point(0.0, 90.0, space=space))
    below = 70.0 if metric is not None else GEOD.fwd(0.0, 80.0, 180.0, distance)[1]
    assert gm.covers(result, gm.Point(0.0, below + 0.2, space=space))
    assert not gm.covers(result, gm.Point(0.0, below - 0.2, space=space))
    across = (
        180.0 - last_latitude - 10.0
        if metric is not None
        else GEOD.fwd(0.0, last_latitude, 0.0, distance)[1]
    )
    assert gm.covers(result, gm.Point(180.0, across + 1.0, space=space))
    assert not gm.covers(result, gm.Point(180.0, across - 1.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, -90.0, space=space))
    coarse = source.buffer(distance, metric=metric, tolerance=1e300)
    assert coarse.space == space
    assert gm.covers(coarse, gm.Point(0.0, 90.0, space=space))
    for mode in ('raw', 'clean'):
        offset = source.offset_curve(
            distance, metric=metric, mode=mode, tolerance=1_000.0
        )
        assert isinstance(offset, gm.LineString)
        assert offset.space == space
        coordinates = list(offset.coords)
        assert coordinates[0][2:] == (7.0, 11.0)
        assert coordinates[-1][2:] == (13.0, 17.0)
        for coordinate, latitude in [
            (coordinates[0], 80.0),
            (coordinates[-1], last_latitude),
        ]:
            expected = (
                (
                    math.degrees(
                        math.atan2(
                            -math.sin(angle),
                            math.cos(angle) * math.cos(math.radians(latitude)),
                        )
                    ),
                    math.degrees(
                        math.asin(math.cos(angle) * math.sin(math.radians(latitude)))
                    ),
                )
                if metric is not None
                else GEOD.fwd(0.0, latitude, -90.0, distance)[:2]
            )
            # Only direct endpoint travel is checked here: 1e-10 native degrees
            # allows binary64 coordinate/trigonometric rounding, below 12 μm.
            assert coordinate[:2] == pytest.approx(expected, abs=1e-10)
    rows = gm.GeometryArray([source, None])[[0, 1, 0]].buffer(
        distance, metric=metric, tolerance=1_000.0
    )
    assert rows[1] is None
    for index in [0, 2]:
        item = rows[index]
        assert item is not None and gm.equals(item, result)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize(
    ('wkt', 'pole'),
    [
        pytest.param('POINT ZM (0 85 13 17)', 90.0, id='north-point'),
        pytest.param('POINT ZM (0 -85 13 17)', -90.0, id='south-point'),
        pytest.param(
            'LINESTRING ZM (0 80 7 11,0 85 13 17)', 90.0, id='north-two-records'
        ),
        pytest.param(
            'LINESTRING ZM (0 80 7 11,0 82.5 9 15,0 85 13 17)',
            90.0,
            id='north-three-records',
        ),
        pytest.param(
            'LINESTRING ZM (0 85 13 17,0 82.5 9 15,0 80 7 11)',
            90.0,
            id='north-reversed',
        ),
        pytest.param(
            'LINESTRING ZM (0 -80 7 11,0 -85 13 17)', -90.0, id='south-two-records'
        ),
        pytest.param(
            'LINESTRING ZM (0 -80 7 11,0 -82.5 9 15,0 -85 13 17)',
            -90.0,
            id='south-three-records',
        ),
        pytest.param(
            'LINESTRING ZM (0 -85 13 17,0 -82.5 9 15,0 -80 7 11)',
            -90.0,
            id='south-reversed',
        ),
    ],
)
def test_coarse_chart_round_neighborhoods_keep_original_pole_selection(
    wkt: str, pole: float, metric: gm.Sphere | None
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(wkt, space=space)
    axis = 1_000_000.0 if metric is not None else GEOD.a
    result = source.buffer(axis * math.radians(10.0), metric=metric, tolerance=1e300)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert gm.covers(result, source)
    assert gm.covers(result, gm.Point(0.0, pole, space=space))
    assert not gm.covers(result, gm.Point(0.0, -pole, space=space))


def test_coarse_chart_complement_disks_keep_geometric_cap_pole_values() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('MULTIPOINT ((180 -85),(180 -85))', space=space)
    result = source.buffer(
        1_000_000.0 * math.radians(170.0),
        metric=gm.Sphere(1_000_000.0),
        tolerance=1e300,
    )
    assert result.space == space
    assert gm.covers(result, gm.Point(0.0, -90.0, space=space))
    assert not gm.covers(result, gm.Point(0.0, 90.0, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_coarse_chart_flat_end_does_not_inherit_a_round_disk_pole(
    metric: gm.Sphere | None,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('LINESTRING (0 80,0 85)', space=space)
    axis = 1_000_000.0 if metric is not None else GEOD.a
    result = source.buffer(
        axis * math.radians(10.0),
        metric=metric,
        cap_style='flat',
        tolerance=1e300,
    )
    assert result.space == space
    assert not gm.covers(result, gm.Point(0.0, 90.0, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_oblique_line_round_end_can_include_a_pole(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 80 7 11,1 85 13 17)', space=space)
    distance, tolerance = axis * 0.1, 100.0
    result = source.buffer(distance, metric=metric, tolerance=tolerance)
    assert result.space == space
    assert gm.covers(result, source)
    assert gm.covers(result, gm.Point(0.0, 90.0, space=space))
    oracle = Geod(a=axis, b=axis) if metric is not None else GEOD
    for travel, covered in [(0.05 * axis, True), (0.15 * axis, False)]:
        longitude, latitude, _ = oracle.fwd(0.0, 80.0, 180.0, travel)
        assert gm.covers(result, gm.Point(longitude, latitude, space=space)) == covered
    flattening = 0.0 if metric is not None else GEOD.f
    eccentricity_squared = flattening * (2.0 - flattening)

    def left_heading_at(latitude: float) -> float:
        phi = math.radians(latitude)
        denominator = 1.0 - eccentricity_squared * math.sin(phi) ** 2
        east = axis * math.cos(phi) / math.sqrt(denominator) * math.radians(1.0)
        north = (
            axis * (1.0 - eccentricity_squared) / denominator**1.5 * math.radians(5.0)
        )
        return math.degrees(math.atan2(-north, east))

    left_heading = left_heading_at(82.5)
    left_xy = oracle.fwd(0.5, 82.5, left_heading, 0.5 * distance)[:2]
    right_xy = oracle.fwd(0.5, 82.5, left_heading + 180.0, 0.5 * distance)[:2]
    left_point = gm.Point(*left_xy, space=space)
    right_point = gm.Point(*right_xy, space=space)
    left = source.buffer(distance, metric=metric, side='left', tolerance=tolerance)
    right = source.buffer(distance, metric=metric, side='right', tolerance=tolerance)
    flat = source.buffer(distance, metric=metric, cap_style='flat', tolerance=tolerance)
    assert gm.covers(left, left_point) and not gm.covers(left, right_point)
    assert gm.covers(right, right_point) and not gm.covers(right, left_point)
    assert gm.covers(flat, left_point) and gm.covers(flat, right_point)
    assert not gm.covers(flat, gm.Point(0.0, 90.0, space=space))
    for mode in ('raw', 'clean'):
        offset = source.offset_curve(
            distance, metric=metric, mode=mode, tolerance=tolerance
        )
        assert isinstance(offset, gm.LineString)
        assert offset.space == space
        coordinates = list(offset.coords)
        assert coordinates[0][2:] == (7.0, 11.0)
        assert coordinates[-1][2:] == (13.0, 17.0)
        for coordinate, longitude, latitude in [
            (coordinates[0], 0.0, 80.0),
            (coordinates[-1], 1.0, 85.0),
        ]:
            expected = oracle.fwd(
                longitude, latitude, left_heading_at(latitude), distance
            )[:2]
            assert coordinate[:2] == pytest.approx(expected, abs=1e-10)
    mixed = gm.from_wkt(
        'GEOMETRYCOLLECTION(LINESTRING(0 80,1 85),POINT(100 -40),LINESTRING EMPTY)',
        space=space,
    )
    mixed_result = mixed.buffer(distance, metric=metric, tolerance=tolerance)
    assert gm.covers(mixed_result, gm.Point(0.0, 90.0, space=space))
    assert gm.covers(mixed_result, gm.Point(100.0, -40.0, space=space))
    assert not gm.covers(mixed_result, gm.Point(-90.0, 0.0, space=space))
    rows = gm.GeometryArray([source, None, source])[[2, 1, 0]].buffer(
        distance, metric=metric, tolerance=tolerance
    )
    assert rows[1] is None
    for index in [0, 2]:
        item = rows[index]
        assert item is not None and gm.equals(item, result)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_joined_round_vertex_disk_can_include_a_pole(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('LINESTRING(0 80,1 85,2 80)', space=space)
    distance = axis * 0.1
    round_result = source.buffer(
        distance, metric=metric, cap_style='round', tolerance=100.0
    )
    flat_result = source.buffer(
        distance, metric=metric, cap_style='flat', tolerance=100.0
    )
    square_result = source.buffer(
        distance, metric=metric, cap_style='square', tolerance=100.0
    )
    pole = gm.Point(0.0, 90.0, space=space)
    assert round_result.space == flat_result.space == square_result.space == space
    assert all(
        gm.covers(result, pole) for result in (round_result, flat_result, square_result)
    )
    end_extension = gm.Point(0.0, 77.0, space=space)
    assert gm.covers(round_result, end_extension)
    assert not gm.covers(flat_result, end_extension)
    assert gm.covers(square_result, end_extension)
    assert not gm.covers(round_result, gm.Point(0.0, 70.0, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_flat_line_subdivision_does_not_add_a_polar_disk(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.LineString([(0.0, 89.0), (0.0, 88.8)], space=space)
    subdivided = gm.LineString([(0.0, 89.0), (0.0, 88.9), (0.0, 88.8)], space=space)
    simple = source.buffer(axis * 0.1, metric=metric, cap_style='flat', tolerance=100.0)
    split = subdivided.buffer(
        axis * 0.1, metric=metric, cap_style='flat', tolerance=100.0
    )
    pole = gm.Point(0.0, 90.0, space=space)
    assert simple.space == split.space == space
    assert not gm.covers(simple, pole) and not gm.covers(split, pole)
    assert gm.covers(simple, gm.Point(0.0, 88.9, space=space))
    assert gm.covers(split, gm.Point(0.0, 88.9, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_square_end_reaches_a_tangent_pole(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    oracle = Geod(a=axis, b=axis) if metric is not None else GEOD
    distance = oracle.inv(0.0, 85.0, 0.0, 90.0)[2]
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.LineString([(0.0, 80.0), (0.0, 85.0)], space=space)
    square = source.buffer(distance, metric=metric, cap_style='square', tolerance=100.0)
    flat = source.buffer(distance, metric=metric, cap_style='flat', tolerance=100.0)
    pole = gm.Point(0.0, 90.0, space=space)
    assert square.space == flat.space == space
    assert gm.distance(pole, square, metric=metric) < 100.0
    assert gm.distance(pole, flat, metric=metric) > 0.5 * distance


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('include_point', [False, True])
def test_chart_square_caps_keep_independent_polar_and_equatorial_lines(
    metric: gm.Sphere | None,
    include_point: bool,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        (
            'GEOMETRYCOLLECTION(LINESTRING(0 80,0 85),LINESTRING EMPTY,'
            'LINESTRING(0 0,1 0),POINT(100 -40))'
            if include_point
            else 'GEOMETRYCOLLECTION(LINESTRING(0 80,0 85),LINESTRING(0 0,1 0))'
        ),
        space=space,
    )
    result = source.buffer(
        axis * 0.1, metric=metric, cap_style='square', tolerance=100.0
    )
    assert result.space == space
    assert gm.covers(result, gm.Point(0.0, 90.0, space=space))
    assert gm.covers(result, gm.Point(0.5, 0.0, space=space))
    if include_point:
        assert gm.covers(result, gm.Point(100.0, -40.0, space=space))
    rows = gm.GeometryArray([source, None, source])[[2, 1, 0]].buffer(
        axis * 0.1, metric=metric, cap_style='square', tolerance=100.0
    )
    assert rows[1] is None
    for index in [0, 2]:
        item = rows[index]
        assert item is not None and gm.equals(item, result)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('side', ['both', 'left', 'right'])
def test_chart_joined_flat_caps_keep_polar_and_equatorial_lines(
    metric: gm.Sphere | None,
    side: Literal['both', 'left', 'right'],
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION(LINESTRING(0 80,0 85,1 84),LINESTRING(0 0,1 0))',
        space=space,
    )
    result = source.buffer(
        axis * 0.1, metric=metric, cap_style='flat', side=side, tolerance=100.0
    )
    assert result.space == space
    assert gm.covers(result, gm.Point(0.0, 82.0, space=space))
    assert gm.covers(result, gm.Point(0.5, 0.0, space=space))
    rows = gm.GeometryArray([source, None, source])[[2, 1, 0]].buffer(
        axis * 0.1, metric=metric, cap_style='flat', side=side, tolerance=100.0
    )
    assert rows[1] is None
    for index in [0, 2]:
        item = rows[index]
        assert item is not None and gm.equals(item, result)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('sign', [1.0, -1.0], ids=['expand', 'erode'])
def test_chart_area_nonround_join_keeps_selected_support(
    metric: gm.Sphere | None, sign: float
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    polygon = 'POLYGON((-35 75,35 75,0 89,-35 75))'
    source = gm.from_wkt(
        f'GEOMETRYCOLLECTION({polygon},LINESTRING(0 0,1 0))' if sign > 0.0 else polygon,
        space=space,
    )
    result = source.buffer(
        axis * 0.05 * sign,
        metric=metric,
        cap_style='flat',
        join_style='bevel',
        tolerance=100.0,
    )
    assert result.space == space
    assert gm.covers(result, gm.Point(0.0, 80.0, space=space))
    if sign > 0.0:
        assert gm.covers(result, gm.Point(0.5, 0.0, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('mode', ['raw', 'clean'])
@pytest.mark.parametrize('sign', [1.0, -1.0], ids=['left', 'right'])
def test_chart_joined_offset_keeps_mixed_source_fields(
    metric: gm.Sphere | None,
    mode: Literal['raw', 'clean'],
    sign: float,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    polar_line = (
        'LINESTRING ZM(0 80 7 11,1 85 20 30,2 80 13 17)'
        if sign > 0.0
        else 'LINESTRING ZM(0 89 7 11,1 85 20 30,2 89 13 17)'
    )
    source = gm.from_wkt(
        f'GEOMETRYCOLLECTION ZM({polar_line},LINESTRING ZM(0 0 2 3,1 0 4 5))',
        space=space,
    )
    result = source.offset_curve(
        axis * 0.1 * sign, metric=metric, mode=mode, tolerance=100.0
    )
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space
    for line, first, last in [
        (result[0], (7.0, 11.0), (13.0, 17.0)),
        (result[1], (2.0, 3.0), (4.0, 5.0)),
    ]:
        assert isinstance(line, gm.LineString)
        coordinates = list(line.coords)
        assert coordinates[0][2:] == first
        assert coordinates[-1][2:] == last
    joined = result[0]
    assert isinstance(joined, gm.LineString)
    assert any(point[2:] == (20.0, 30.0) for point in joined.coords)
    rows = gm.GeometryArray([source, None, source])[[2, 1, 0]].offset_curve(
        axis * 0.1 * sign, metric=metric, mode=mode, tolerance=100.0
    )
    assert rows[1] is None
    for index in [0, 2]:
        item = rows[index]
        assert isinstance(item, gm.GeometryCollection)
        for line, first, last in [
            (item[0], (7.0, 11.0), (13.0, 17.0)),
            (item[1], (2.0, 3.0), (4.0, 5.0)),
        ]:
            assert isinstance(line, gm.LineString)
            coordinates = list(line.coords)
            assert coordinates[0][2:] == first
            assert coordinates[-1][2:] == last


def test_spherical_raw_pre_focus_inside_corner_reports_missing_contact() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING(0 0,10 0,10 10)', space=space)
    with pytest.raises(gm.GeometryError, match='no admissible local inside contact'):
        source.offset_curve(math.pi / 2, metric=gm.Sphere(1.0), mode='raw')


def test_spherical_raw_pre_focus_round_outside_join() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 0 2 7,10 0 4 7,10 -10 6 7)', space=space)
    result = source.offset_curve(math.pi / 2, metric=gm.Sphere(1.0), mode='raw')
    assert isinstance(result, gm.LineString)
    assert result.space == space
    coordinates = list(result.coords)
    assert coordinates[0][1] == 90.0
    assert abs(coordinates[-1][0] - 100.0) < 1e-10
    assert coordinates[-1][1] < 0.0
    assert coordinates[-1][2:] == (6.0, 7.0)
    assert all(coordinate[3] == 7.0 for coordinate in coordinates)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize('sign', [1.0, -1.0], ids=['north', 'south'])
@pytest.mark.parametrize('mixed', [False, True], ids=['single', 'mixed'])
@pytest.mark.parametrize('scale', [0.1, 2.0], ids=['local-radius', 'wide-radius'])
def test_raw_parallel_rejects_proven_focal_continuation(
    metric: gm.Sphere | None,
    model: Literal['planar', 'chart'],
    sign: float,
    mixed: bool,
    scale: float,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    latitude = 85.0 * sign
    space = gm.Space(crs='OGC:CRS84', model=model, epoch=2020.5)
    parallel = f'LINESTRING(0 {latitude},10 {latitude})'
    source = gm.from_wkt(
        f'GEOMETRYCOLLECTION(LINESTRING(0 60,1 70,2 60),{parallel})'
        if mixed
        else parallel,
        space=space,
    )
    with pytest.raises(gm.GeometryError, match='global focal family'):
        source.offset_curve(axis * scale * sign, metric=metric, mode='raw')


@pytest.mark.parametrize('sign', [1.0, -1.0], ids=['left', 'right'])
@pytest.mark.parametrize('mixed', [False, True], ids=['single', 'mixed'])
def test_spherical_raw_rejects_proven_great_circle_focal_continuation(
    sign: float, mixed: bool
) -> None:
    radius = 1_000_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    line = 'LINESTRING(0 0,10 0)'
    source = gm.from_wkt(
        f'GEOMETRYCOLLECTION(LINESTRING(30 10,35 15,40 10),{line})' if mixed else line,
        space=space,
    )
    with pytest.raises(gm.GeometryError, match='global focal family'):
        source.offset_curve(radius * 2.0 * sign, metric=gm.Sphere(radius), mode='raw')


@pytest.mark.parametrize('sign', [1.0, -1.0], ids=['left', 'right'])
def test_spherical_raw_keeps_representable_quarter_turn_residual(sign: float) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 -10 2 7,0 10 6 7)', space=space)
    result = source.offset_curve(math.pi / 2 * sign, metric=gm.Sphere(1.0), mode='raw')
    assert isinstance(result, gm.LineString)
    assert result.space == space
    coordinates = list(result.coords)
    expected = math.degrees(
        math.asin(math.sin(math.radians(10.0)) * math.cos(math.pi / 2))
    )
    assert 0.5 * expected < -coordinates[0][1] < 2.0 * expected
    assert 0.5 * expected < coordinates[-1][1] < 2.0 * expected
    assert coordinates[0][2:] == (2.0, 7.0)
    assert coordinates[-1][2:] == (6.0, 7.0)
    rows = gm.GeometryArray([source, None, source])[[2, 1, 0]].offset_curve(
        math.pi / 2 * sign, metric=gm.Sphere(1.0), mode='raw'
    )
    assert rows[1] is None
    for index in [0, 2]:
        item = rows[index]
        assert isinstance(item, gm.LineString)
        row_coordinates = list(item.coords)
        assert row_coordinates[0][1] < 0.0 < row_coordinates[-1][1]
        assert row_coordinates[0][2:] == (2.0, 7.0)
        assert row_coordinates[-1][2:] == (6.0, 7.0)


def test_spherical_raw_retains_distance_axis_ratio_near_focus() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 -10 2 7,0 10 6 7)', space=space)
    result = source.offset_curve(1.0, metric=gm.Sphere(2.0 / math.pi), mode='raw')
    assert isinstance(result, gm.LineString)
    coordinates = list(result.coords)
    baseline = math.degrees(math.sin(math.radians(10.0)) * math.cos(math.pi / 2))
    assert 1.3 * baseline < coordinates[-1][1] < 2.0 * baseline
    assert coordinates[0][1] < 0.0
    assert coordinates[0][2:] == (2.0, 7.0)
    assert coordinates[-1][2:] == (6.0, 7.0)


def test_spherical_raw_accepts_a_pre_focus_ratio_above_lower_pi() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 -10 2 7,0 10 6 7)', space=space)
    result = source.offset_curve(
        11.533_035_117_110_312,
        metric=gm.Sphere(7.342_158_190_962_089),
        mode='raw',
    )
    assert isinstance(result, gm.LineString)
    coordinates = list(result.coords)
    baseline = math.degrees(math.sin(math.radians(10.0)) * math.cos(math.pi / 2))
    assert 0.7 * baseline < coordinates[-1][1] < 0.95 * baseline
    assert coordinates[0][1] < 0.0
    assert coordinates[0][2:] == (2.0, 7.0)
    assert coordinates[-1][2:] == (6.0, 7.0)


def test_spherical_raw_retains_a_sub_ulp_pi_tail_residual() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 -10 2 7,0 10 6 7)', space=space)
    result = source.offset_curve(
        6_134_899_525_417_045.0,
        metric=gm.Sphere(3_905_598_339_368_982.0),
        mode='raw',
    )
    assert isinstance(result, gm.LineString)
    coordinates = list(result.coords)
    # sin(10°) times the retained phase gives about 2.42e-31 degrees.
    assert -1e-30 < coordinates[0][1] < -1e-32
    assert 1e-32 < coordinates[-1][1] < 1e-30
    assert coordinates[0][2:] == (2.0, 7.0)
    assert coordinates[-1][2:] == (6.0, 7.0)


def test_spherical_raw_retains_near_cardinal_native_longitude() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING(90 0,105 5)', space=space)
    result = source.offset_curve(
        6_134_899_525_417_045.0,
        metric=gm.Sphere(3_905_598_339_368_982.0),
        mode='raw',
    )
    assert isinstance(result, gm.LineString)
    # The retained phase is about 2.43e-32 radians; the source normal's
    # east magnitude is about 0.32, giving about 4.4e-30 degrees.
    assert 1e-30 < next(iter(result.coords))[0] < 1e-29


@pytest.mark.parametrize('sign', [-1.0, 1.0])
def test_spherical_raw_joined_meridian_retains_pre_focus_fields(sign: float) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 -10 2 7,0 0 4 7,0 10 6 7)', space=space)
    result = source.offset_curve(sign * math.pi / 2, metric=gm.Sphere(1.0), mode='raw')
    assert isinstance(result, gm.LineString)
    assert result.space == space
    coordinates = list(result.coords)
    assert coordinates[0][1] < 0.0 < coordinates[-1][1]
    assert coordinates[0][2:] == (2.0, 7.0)
    assert coordinates[-1][2:] == (6.0, 7.0)
    assert any(
        coordinate[1] == 0.0 and coordinate[2:] == (4.0, 7.0)
        for coordinate in coordinates
    )


@pytest.mark.parametrize('mixed', [False, True], ids=['single', 'mixed'])
def test_spherical_raw_rejects_a_post_focus_ratio_rounded_down(mixed: bool) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    line = 'LINESTRING(0 -10,0 10)'
    source = gm.from_wkt(
        f'GEOMETRYCOLLECTION(LINESTRING(30 10,35 15,40 10),{line})' if mixed else line,
        space=space,
    )
    with pytest.raises(gm.GeometryError, match='global focal family'):
        source.offset_curve(
            3.643_361_864_747_895,
            metric=gm.Sphere(2.319_436_200_988_531_6),
            mode='raw',
        )


@pytest.mark.parametrize('count', [2, 3])
def test_spherical_raw_keeps_constant_paths_empty_near_focus(count: int) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString([(0.0, 10.0)] * count, space=space)
    result = source.offset_curve(
        3.643_361_864_747_895,
        metric=gm.Sphere(2.319_436_200_988_531_6),
        mode='raw',
    )
    assert result.is_empty
    assert result.space == space


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_wide_raw_constant_lines_keep_empty_members(
    model: Literal['planar', 'chart', 'spherical'], metric: gm.Sphere | None
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model=model, epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM('
        'LINESTRING ZM(0 0 1 2,0 0 3 4,0 0 5 6),'
        'LINESTRING ZM EMPTY,'
        'LINESTRING ZM(10 20 7 8,10 20 9 10,10 20 11 12))',
        space=space,
    )
    result = source.offset_curve(axis * 2.0, metric=metric, mode='raw')
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space
    assert len(result) == 3
    assert all(member.is_empty for member in result)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_chart_away_facing_join_keeps_corner_fields_near_pole(
    metric: gm.Sphere | None,
    mode: Literal['raw', 'clean'],
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 89 7 11,1 85 20 30,2 89 13 17)', space=space)
    result = source.offset_curve(-axis * 0.1, metric=metric, mode=mode, tolerance=100.0)
    assert isinstance(result, gm.LineString)
    assert result.space == space
    coordinates = list(result.coords)
    assert coordinates[0][2:] == (7.0, 11.0)
    assert coordinates[-1][2:] == (13.0, 17.0)
    assert any(coordinate[2:] == (20.0, 30.0) for coordinate in coordinates[1:-1])
    if mode == 'clean':
        footprint = source.buffer(axis * 0.1, metric=metric, tolerance=100.0)
        _assert_offset_boundary_accuracy(result, footprint, metric, 100.0)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_chart_pole_enclosing_join_retains_original_corner_fields(
    metric: gm.Sphere | None, mode: Literal['raw', 'clean']
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 80 7 11,1 85 20 30,2 80 13 17)', space=space)
    result = source.offset_curve(axis * 0.1, metric=metric, mode=mode, tolerance=100.0)
    assert isinstance(result, gm.LineString)
    assert result.space == space
    coordinates = list(result.coords)
    assert coordinates[0][2:] == (7.0, 11.0)
    assert coordinates[-1][2:] == (13.0, 17.0)
    assert any(coordinate[2:] == (20.0, 30.0) for coordinate in coordinates[1:-1])
    if mode == 'clean':
        footprint = source.buffer(axis * 0.1, metric=metric, tolerance=100.0)
        _assert_offset_boundary_accuracy(result, footprint, metric, 100.0)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_chart_tangent_pole_join_keeps_corner_fields(
    metric: gm.Sphere | None, mode: Literal['raw', 'clean']
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    oracle = Geod(a=axis, b=axis) if metric is not None else GEOD
    distance = oracle.inv(1.0, 85.0, 1.0, 90.0)[2]
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt('LINESTRING ZM(0 80 7 11,1 85 20 30,2 80 13 17)', space=space)
    result = source.offset_curve(distance, metric=metric, mode=mode, tolerance=100.0)
    if mode == 'raw':
        assert isinstance(result, gm.LineString)
        coordinates = list(result.coords)
    else:
        assert isinstance(result, (gm.LineString, gm.MultiLineString))
        parts = [result] if isinstance(result, gm.LineString) else list(result)
        coordinates = [coordinate for part in parts for coordinate in part.coords]
    assert result.space == space
    corner = [
        coordinate for coordinate in coordinates if coordinate[2:] == (20.0, 30.0)
    ]
    assert corner
    # The public positional target is 100 m; the independently measured
    # tangent join must reach the pole within that target.
    assert min(oracle.inv(1.0, 90.0, point[0], point[1])[2] for point in corner) < 100.0
    ports = [coordinate for coordinate in corner if coordinate[1] == 90.0]
    if ports:
        assert any(abs(coordinate[0] - 91.0) < 1e-8 for coordinate in ports)
        assert any(abs(coordinate[0] + 89.0) < 1e-8 for coordinate in ports)
    if mode == 'clean':
        footprint = source.buffer(distance, metric=metric, tolerance=100.0)
        _assert_offset_boundary_accuracy(result, footprint, metric, 100.0)


def test_chart_tangent_pole_ports_share_real_corner_record_weights() -> None:
    axis = 1_000_000.0
    metric = gm.Sphere(axis)
    oracle = Geod(a=axis, b=axis)
    distance = oracle.inv(1.0, 85.0, 1.0, 90.0)[2]
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        'LINESTRING ZM(0 80 7 11,1 85 20 30,1 85 40 30,2 80 13 17)',
        space=space,
    )
    for mode in ('raw', 'clean'):
        result = source.offset_curve(
            distance, metric=metric, mode=mode, tolerance=100.0
        )
        assert isinstance(result, gm.LineString)
        corner = [
            coordinate for coordinate in result.coords if coordinate[2:] == (30.0, 30.0)
        ]
        assert corner
        assert (
            min(oracle.inv(1.0, 90.0, point[0], point[1])[2] for point in corner)
            < 100.0
        )
        ports = [coordinate for coordinate in result.coords if coordinate[1] == 90.0]
        assert all(coordinate[2:] == (30.0, 30.0) for coordinate in ports)


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_sided_away_facing_join_keeps_its_side_near_pole(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.LineString([(0.0, 89.0), (1.0, 85.0), (2.0, 89.0)], space=space)
    right = source.buffer(axis * 0.1, metric=metric, side='right', tolerance=100.0)
    left = source.buffer(axis * 0.1, metric=metric, side='left', tolerance=100.0)
    flat = source.buffer(axis * 0.1, metric=metric, cap_style='flat', tolerance=100.0)
    outside = gm.Point(1.0, 81.0, space=space)
    pole = gm.Point(0.0, 90.0, space=space)
    assert right.space == left.space == flat.space == space
    assert gm.covers(right, outside) and not gm.covers(left, outside)
    assert gm.covers(flat, outside)
    assert (
        not gm.covers(right, pole)
        and not gm.covers(left, pole)
        and not gm.covers(flat, pole)
    )


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_nonround_away_facing_join_keeps_its_style_near_pole(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.LineString([(0.0, 89.0), (1.0, 85.0), (2.0, 89.0)], space=space)
    bevel = source.buffer(
        axis * 0.1, metric=metric, cap_style='flat', join_style='bevel', tolerance=100.0
    )
    miter = source.buffer(
        axis * 0.1,
        metric=metric,
        cap_style='flat',
        join_style='miter',
        miter_limit=1.0,
        tolerance=100.0,
    )
    outside = gm.Point(1.0, 81.0, space=space)
    assert bevel.space == miter.space == space
    assert not gm.covers(bevel, outside) and gm.covers(miter, outside)
    assert not gm.covers(bevel, gm.Point(0.0, 90.0, space=space))
    assert not gm.covers(miter, gm.Point(0.0, 90.0, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_mixed_independent_sources_keep_geometry_and_fields(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM(LINESTRING ZM(0 80 7 11,1 85 13 17),'
        'LINESTRING ZM(0 0 2 3,1 0 4 5))',
        space=space,
    )
    footprint = source.buffer(axis * 0.1, metric=metric, tolerance=100.0)
    assert footprint.space == space
    assert gm.covers(footprint, gm.Point(0.0, 90.0, space=space))
    assert gm.covers(footprint, gm.Point(0.5, 0.0, space=space))
    for mode in ('raw', 'clean'):
        result = source.offset_curve(
            axis * 0.1, metric=metric, mode=mode, tolerance=100.0
        )
        assert isinstance(result, gm.GeometryCollection)
        assert result.space == space
        for line, first, last in [
            (result[0], (7.0, 11.0), (13.0, 17.0)),
            (result[1], (2.0, 3.0), (4.0, 5.0)),
        ]:
            assert isinstance(line, gm.LineString)
            coordinates = list(line.coords)
            assert coordinates[0][2:] == first
            assert coordinates[-1][2:] == last


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
@pytest.mark.parametrize(
    'wkt',
    [
        'POLYGON((0 75,35 82,0 89,-35 82,0 75))',
        'POLYGON((-35 75,35 75,0 89,-35 75))',
    ],
    ids=['quadrant-boundaries', 'mixed-pole-free-boundary'],
)
@pytest.mark.parametrize('cap_style', ['round', 'square'])
def test_chart_selected_area_round_vertex_disk_can_include_a_pole(
    metric: gm.Sphere | None, wkt: str, cap_style: Literal['round', 'square']
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(wkt, space=space)
    expanded = source.buffer(
        axis * 0.02, metric=metric, cap_style=cap_style, tolerance=100.0
    )
    eroded = source.buffer(
        -axis * 0.02, metric=metric, cap_style=cap_style, tolerance=100.0
    )
    center = gm.Point(0.0, 82.0, space=space)
    pole = gm.Point(0.0, 90.0, space=space)
    assert expanded.space == eroded.space == space
    assert gm.covers(expanded, center) and gm.covers(eroded, center)
    assert gm.covers(expanded, pole) and not gm.covers(eroded, pole)
    assert not gm.covers(eroded, gm.Point(0.0, 88.9, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_polar_area_retains_independent_line_and_point(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION(POLYGON((-35 75,35 75,0 89,-35 75)),'
        'LINESTRING(100 0,101 0),POINT(-100 -40))',
        space=space,
    )
    result = source.buffer(
        axis * 0.02, metric=metric, cap_style='flat', tolerance=100.0
    )
    assert result.space == space
    for point in [(0.0, 90.0), (100.5, 0.0), (-100.0, -40.0)]:
        assert gm.covers(result, gm.Point(*point, space=space))
    assert not gm.covers(result, gm.Point(99.5, 0.0, space=space))


@pytest.mark.parametrize(
    'metric', [None, gm.Sphere(1_000_000.0)], ids=['crs-ellipsoid', 'sphere']
)
def test_chart_local_points_at_both_poles_compose_with_an_independent_line(
    metric: gm.Sphere | None,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.GeometryCollection(
        [
            gm.MultiPoint([(0.0, 90.0), (30.0, -90.0)], space=space),
            gm.LineString([(0.0, 0.0), (1.0, 0.0)], space=space),
        ],
        space=space,
    )
    result = source.buffer(20_000.0, metric=metric, tolerance=100.0)
    assert result.space == space
    for point in [(0.0, 90.0), (0.0, -90.0), (0.5, 0.0)]:
        assert gm.covers(result, gm.Point(*point, space=space))
    assert not gm.covers(result, gm.Point(90.0, 0.0, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_pole_gauge_jump_keeps_the_actual_round_corner(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.from_wkt(
        'LINESTRING ZM(0 80 7 11,0 90 9 15,90 90 9 15,90 80 13 17)',
        space=space,
    )
    distance, tolerance = axis * math.radians(5.0), 100.0
    raw = source.offset_curve(distance, metric=metric, mode='raw', tolerance=tolerance)
    assert isinstance(raw, gm.LineString)
    assert raw.space == space
    # This is the convex outside corner. Its complete Raw walk is on the
    # neighborhood boundary, including the quarter-circle opposite both edges.
    for longitude, latitude, *_ in raw.coords:
        point = gm.Point(longitude, latitude, space=space)
        assert gm.distance(point, source, metric=metric) == pytest.approx(
            distance, abs=tolerance
        )
    latitude = (
        85.0 if metric is not None else GEOD.fwd(-135.0, 90.0, 180.0, distance)[1]
    )
    expected = gm.Point(-135.0, latitude, space=space)
    assert gm.distance(expected, raw, metric=metric) <= tolerance
    buffered = source.buffer(distance, metric=metric, tolerance=tolerance)
    assert gm.covers(buffered, gm.Point(-135.0, latitude + 1.0, space=space))
    assert not gm.covers(buffered, gm.Point(-135.0, latitude - 1.0, space=space))


@pytest.mark.parametrize(
    'metric', [gm.Sphere(1_000_000.0), None], ids=['sphere', 'crs-oblate']
)
def test_chart_area_through_both_poles_keeps_its_normalized_selected_side(
    metric: gm.Sphere | None,
) -> None:
    axis = 1_000_000.0 if metric is not None else GEOD.a
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    source = gm.Polygon(
        [(0.0, -90.0), (0.0, 90.0), (90.0, 90.0), (90.0, -90.0)],
        space=space,
    )
    first = gm.Point(45.0, 0.0, space=space)
    opposite = gm.Point(225.0, 0.0, space=space)
    inside, outside = (
        (first, opposite) if gm.contains(source, first) else (opposite, first)
    )
    assert gm.contains(source, inside)
    assert not gm.covers(source, outside)
    distance = axis * math.radians(5.0)
    expanded = source.buffer(distance, metric=metric, tolerance=1_000.0)
    eroded = source.buffer(-distance, metric=metric, tolerance=1_000.0)
    for shape in [expanded, eroded]:
        assert shape.space == space
        assert gm.contains(shape, inside)
        assert not gm.covers(shape, outside)
    for pole in [-90.0, 90.0]:
        point = gm.Point(0.0, pole, space=space)
        assert gm.contains(expanded, point)
        assert not gm.covers(eroded, point)
    rows = gm.GeometryArray([source, None, source])[[2, 1, 0]].buffer(
        -distance, metric=metric, tolerance=1_000.0
    )
    assert rows[1] is None
    for index in [0, 2]:
        item = rows[index]
        assert item is not None and gm.equals(item, eroded)


def test_chart_consuming_miter_keeps_a_genuine_line_after_empty_polygon_admission() -> (
    None
):
    axis, distance = 1_000_000.0, 10_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart')
    joined = gm.LineString([(179.0, 0.0), (180.0, 0.0), (180.0, 1.0)], space=space)
    independent = gm.LineString([(180.0, 0.0), (180.0, 5.0)], space=space)
    longitude, latitude, _ = Geod(a=axis, b=axis).fwd(
        180.0,
        0.0,
        math.degrees(math.atan2(0.8, 0.1)),
        distance * math.hypot(0.8, 0.1),
    )
    probe = gm.Point(longitude, latitude, space=space)
    options = {
        'metric': gm.Sphere(axis),
        'cap_style': 'flat',
        'join_style': 'miter',
        'miter_limit': 0.1,
        'tolerance': 1.0,
    }
    assert not gm.covers(joined.buffer(distance, **options), probe)
    lines = gm.GeometryCollection([joined, independent], space=space)
    native = gm.GeometryCollection(
        [joined, gm.from_wkt('POLYGON EMPTY', space=space), independent],
        space=space,
    )
    assert gm.covers(lines.buffer(distance, **options), probe)
    assert gm.covers(native.buffer(distance, **options), probe)


@pytest.mark.parametrize('model', ['planar', 'chart'])
@pytest.mark.parametrize(
    ('measures', 'expected_measure'),
    [([7.0, 7.0], 7.0), ([7.0, 11.0], None)],
)
def test_local_raw_parallel_pole_collapse_uses_original_records_not_tolerance(
    model: Literal['planar', 'chart'],
    measures: list[float],
    expected_measure: float | None,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model, epoch=2020.5)
    axis = 1_000_000.0
    metric = gm.Sphere(axis)
    source = gm.LineString(
        [(10.0, 45.0), (40.0, 45.0)], z=[2.0, 6.0], m=measures, space=space
    )
    result = source.offset_curve(math.pi * axis / 4.0, metric=metric, mode='raw')
    assert isinstance(result, gm.Point)
    assert result.space == space
    assert result.y == 90.0
    assert result.z == 4.0
    assert result.coordinate_axes == ('XYZ' if expected_measure is None else 'XYZM')
    if expected_measure is not None:
        assert result.m == expected_measure
    resolved = source.offset_curve(
        (math.pi / 4.0 - 1e-8) * axis,
        metric=metric,
        mode='raw',
        tolerance=axis,
    )
    # Even a deliberately coarse positional target cannot collapse a genuinely
    # resolved near-pole parallel into a Point.
    assert isinstance(resolved, gm.LineString)
    rows = gm.GeometryArray([source, None, source])[[2, 0, 1]].offset_curve(
        math.pi * axis / 4.0, metric=metric, mode='raw'
    )
    assert rows[2] is None
    for index in [0, 1]:
        item = rows[index]
        assert item is not None and gm.equals_identical(item, result)


def test_literal_clean_cut_fields_use_metric_source_inverse_not_proxy_fraction() -> (
    None
):
    axis, distance = 1_000_000.0, 100_000.0
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.LineString(
        [(200.0, 0.0), (200.0, 30.0)],
        z=[0.0, 300.0],
        m=[100.0, 700.0],
        space=space,
    )
    longitude, latitude, _ = Geod(a=axis, b=axis).fwd(200.0, 15.0, -90.0, distance)
    center = (longitude + 360.0, latitude)
    blocker = gm.LineString(
        [center, center], z=[-100.0, -100.0], m=[-200.0, -200.0], space=space
    )
    result = gm.GeometryCollection([source, blocker], space=space).offset_curve(
        distance, metric=gm.Sphere(axis), tolerance=10_000.0
    )
    assert isinstance(result, gm.GeometryCollection)
    visible = result[0]
    assert isinstance(visible, gm.MultiLineString) and len(visible) == 2
    assert result[1].is_empty
    for part in visible:
        coordinates = np.asarray(list(part.coords))
        longitude_delta = np.deg2rad(coordinates[:, 0] - 200.0)
        latitude = np.deg2rad(coordinates[:, 1])
        # Project the published node onto its actual source meridian on the
        # selected sphere. A coarse proxy's interpolation fraction differs.
        source_latitude = np.rad2deg(
            np.arctan2(np.sin(latitude), np.cos(latitude) * np.cos(longitude_delta))
        )
        np.testing.assert_allclose(
            coordinates[:, 2], 10.0 * source_latitude, rtol=0.0, atol=1e-6
        )
        np.testing.assert_allclose(
            coordinates[:, 3], 100.0 + 20.0 * source_latitude, rtol=0.0, atol=1e-6
        )


def test_literal_clean_continuation_cuts_keep_the_responsible_corner() -> None:
    axis, distance = 1_000_000.0, 100_000.0
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.LineString(
        [(199.9, 0.0), (200.0, 0.0), (200.0, 0.1)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    supporting = gm.LineString(
        [(194.0, 0.0), (199.9, 0.0)],
        z=[90.0, 90.0],
        m=[900.0, 900.0],
        space=space,
    )
    owner = gm.GeometryCollection([source, supporting], space=space)
    result = owner.offset_curve(distance, metric=gm.Sphere(axis), tolerance=5.0)
    assert isinstance(result, gm.GeometryCollection)
    visible = result[0]
    assert isinstance(visible, gm.LineString)
    assert visible.coordinate_axes == 'XYZM'
    coordinates = np.asarray(list(visible.coords))
    # Another genuine source supports a visible part of the original walk's
    # before-start excursion. The new visibility cut keeps its existing recipe.
    assert coordinates[0, 0] > coordinates[-1, 0]
    assert np.all((coordinates[:, 0] > 194.0) & (coordinates[:, 0] < 199.9))
    np.testing.assert_allclose(
        coordinates[:, 1], math.degrees(distance / axis), rtol=0.0, atol=1e-10
    )
    np.testing.assert_array_equal(coordinates[:, 2], np.full(len(coordinates), 12.0))
    np.testing.assert_array_equal(coordinates[:, 3], np.full(len(coordinates), 120.0))
    other = result[1]
    assert not other.is_empty
    other_coordinates = np.asarray(list(other.coords))
    np.testing.assert_array_equal(
        other_coordinates[:, 2], np.full(len(other_coordinates), 90.0)
    )


def test_chart_raw_walk_retains_original_crs_arclength_fields_across_bank() -> None:
    axis, distance = 1_000_000.0, 100_000.0
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.5)
    total = GEOD.inv(-174.0, 0.0, -174.0, 30.0)[2]
    middle = GEOD.inv(-174.0, 0.0, -174.0, 15.0)[2] / total
    source = gm.LineString(
        [(-174.0, 0.0), (-174.0, 15.0), (-174.0, 30.0)],
        z=[0.0, 100.0 * middle, 100.0],
        m=[20.0, 20.0 + 100.0 * middle, 120.0],
        space=space,
    )
    metric = gm.Sphere(axis)
    result = source.offset_curve(distance, mode='raw', tolerance=0.5, metric=metric)
    assert result.space == space and result.coordinate_axes == 'XYZM'
    coordinates = np.asarray(list(result.coords))
    assert np.any(coordinates[:, 0] < -179.0) and np.any(coordinates[:, 0] > 179.0)
    # Invert the selected sphere's actual meridian normal map. Fields still
    # measure the original CRS's ellipsoidal meridian, not that selected sphere.
    latitude = np.rad2deg(
        np.arcsin(np.sin(np.deg2rad(coordinates[:, 1])) / math.cos(distance / axis))
    )
    _, _, length = GEOD.inv(
        np.full(len(latitude), -174.0),
        np.zeros(len(latitude)),
        np.full(len(latitude), -174.0),
        latitude,
    )
    fraction = length / total
    np.testing.assert_allclose(coordinates[:, 2], 100.0 * fraction, rtol=0.0, atol=1e-9)
    np.testing.assert_allclose(
        coordinates[:, 3], 20.0 + 100.0 * fraction, rtol=0.0, atol=1e-9
    )
    rows = gm.GeometryArray([source, None, source])[[2, 0, 1, 2]].offset_curve(
        distance, mode='raw', tolerance=0.5, metric=metric
    )
    assert rows[2] is None
    for index in [0, 1, 3]:
        item = rows[index]
        assert item is not None
        np.testing.assert_array_equal(np.asarray(list(item.coords)), coordinates)


def test_chart_raw_half_turn_keeps_its_issued_branch_with_huge_tolerance() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart')
    source = gm.LineString([(90.0, 0.0), (270.0, 0.0), (270.0, 10.0)], space=space)
    result = source.offset_curve(
        -10_000.0,
        metric=gm.Sphere(1_000_000.0),
        mode='raw',
        join_style='bevel',
        tolerance=1e20,
    )
    assert result.space == space
    coordinates = np.asarray(list(result.coords))
    # The issued half turn goes east through longitude180. Its canonical end
    # is -90; joining only canonical endpoints would select the west-going tie.
    assert np.any(np.abs(coordinates[:, 0]) > 135.0)


def test_literal_raw_original_interval_is_not_a_local_continuation_window() -> None:
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.LineString([(0.0, 0.0), (300.0, 0.0), (300.0, 10.0)], space=space)
    result = source.offset_curve(
        10_000.0, metric=gm.Sphere(1_000_000.0), mode='raw', tolerance=1.0
    )
    coordinates = np.asarray(list(result.coords))
    assert result.space == space
    assert coordinates[0, 0] == 0.0
    assert np.max(coordinates[:, 0]) > 290.0
    assert np.all(coordinates[:, 0] >= 0.0)
    # The first original interval is 300 degrees long. Its interior is admitted
    # original geometry, not an endpoint-relative continuation limited to 90 degrees.
    expected = 300.0 - math.degrees(math.asin(math.tan(0.01)))
    assert np.min(np.abs(coordinates[:, 0] - expected)) < math.degrees(
        2.0 / 1_000_000.0
    )


def test_literal_raw_inside_continuation_keeps_sheet_and_corner_fields() -> None:
    axis = 1_000_000.0
    distance = 100_000.0
    tolerance = 0.25
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    source = gm.LineString(
        [(199.9, 0.0), (200.0, 0.0), (200.0, 0.1)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    metric = gm.Sphere(axis)
    result = source.offset_curve(
        distance, mode='raw', tolerance=tolerance, metric=metric
    )
    assert result.space == space
    assert result.geometry_type == 'LineString'
    assert result.coordinate_axes == 'XYZM'
    coordinates = np.asarray(list(result.coords))
    assert np.all(coordinates[:, 0] > 180.0)
    radius = distance / axis
    contact = (
        200.0 - math.degrees(math.asin(math.tan(radius))),
        math.degrees(radius),
    )
    geod = Geod(a=axis, b=axis)
    _, _, residual = geod.inv(
        np.full(len(coordinates), contact[0]),
        np.full(len(coordinates), contact[1]),
        coordinates[:, 0],
        coordinates[:, 1],
    )
    # Two orthogonal actual normals condition this local contact; each image
    # has the requested positional tolerance.
    assert np.min(residual) <= 2.0 * tolerance
    np.testing.assert_array_equal(
        coordinates[[0, -1], 2:], [[2.0, 20.0], [30.0, 300.0]]
    )
    # Both feet pass the tiny original edges. Their genuine continuation
    # interiors inherit the responsible corner, not extrapolated endpoint fields.
    assert len(coordinates) > 3
    np.testing.assert_array_equal(
        coordinates[1:-1, 2:], np.tile([12.0, 120.0], (len(coordinates) - 2, 1))
    )
    rows = gm.GeometryArray([source, None]).offset_curve(
        distance, mode='raw', tolerance=tolerance, metric=metric
    )
    first = rows[0]
    assert first is not None and rows[1] is None
    np.testing.assert_array_equal(np.asarray(list(first.coords)), coordinates)


def test_literal_raw_consuming_miter_joins_actual_normals() -> None:
    axis = 1_000_000.0
    distance = 100_000.0
    tolerance = 0.25
    space = gm.Space(crs='OGC:CRS84', model='planar')
    source = gm.LineString(
        [(190.0, 0.0), (200.0, 0.0), (200.0, 10.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    result = source.offset_curve(
        -distance,
        mode='raw',
        join_style='miter',
        miter_limit=0.1,
        tolerance=tolerance,
        metric=gm.Sphere(axis),
    )
    assert result.space == space
    coordinates = np.asarray(list(result.coords))
    assert np.all(coordinates[:, 0] > 180.0)
    corners = coordinates[coordinates[:, 2] == 12.0]
    assert len(corners) >= 2
    np.testing.assert_array_equal(corners[:, 3], np.full(len(corners), 120.0))
    geod = Geod(a=axis, b=axis)
    bearing, _, reach = geod.inv(
        np.full(len(corners), 200.0),
        np.zeros(len(corners)),
        corners[:, 0],
        corners[:, 1],
    )
    angle = np.deg2rad(bearing)
    height = reach * (np.sin(angle) - np.cos(angle)) / math.sqrt(2.0)
    # The finite flat join lies on the carried clipping line, including its
    # actual source-normal contact ends, to the requested positional accuracy.
    np.testing.assert_allclose(height, 0.1 * distance, rtol=0.0, atol=2.0 * tolerance)
    assert np.min(np.abs(corners[:, 1] + math.degrees(distance / axis))) < 1e-10


def test_raw_normal_arc_offset_uses_selected_ellipsoid_direct_travel() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(
        [(-20.0, 0.0), (20.0, 0.0)],
        z=[2.0, 6.0],
        m=[10.0, 20.0],
        space=space,
    )
    distance = 1_000_000.0
    result = source.offset_curve(distance, mode='raw', tolerance=0.25)
    coordinates = np.asarray(list(result.coords))
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    assert result.geometry_type == 'LineString'
    expected_longitudes, expected_latitudes, _ = GEOD.fwd(
        coordinates[:, 0],
        np.zeros(len(coordinates)),
        np.zeros(len(coordinates)),
        np.full(len(coordinates), distance),
    )
    np.testing.assert_allclose(
        coordinates[:, :2],
        np.column_stack((expected_longitudes, expected_latitudes)),
        rtol=0.0,
        atol=2.0e-11,
    )
    np.testing.assert_allclose(
        coordinates[[0, -1], 0], [-20.0, 20.0], rtol=0.0, atol=2.0e-12
    )
    fractions = (coordinates[:, 0] + 20.0) / 40.0
    np.testing.assert_allclose(
        coordinates[:, 2], 2.0 + 4.0 * fractions, rtol=0.0, atol=2.0e-11
    )
    np.testing.assert_allclose(
        coordinates[:, 3], 10.0 + 10.0 * fractions, rtol=0.0, atol=2.0e-11
    )
    rows = gm.GeometryArray([source, None]).offset_curve(
        distance, mode='raw', tolerance=0.25
    )
    first = rows[0]
    assert first is not None
    np.testing.assert_array_equal(np.asarray(list(first.coords)), coordinates)
    assert rows[1] is None


@pytest.mark.parametrize(
    ('join_style', 'miter_limit'),
    [('round', 5.0), ('bevel', 5.0), ('miter', 5.0), ('miter', 0.8)],
)
@pytest.mark.parametrize('reverse', [False, True])
def test_spherical_source_raw_joins_use_ellipsoidal_travel(
    join_style: Literal['round', 'bevel', 'miter'],
    miter_limit: float,
    reverse: bool,
) -> None:
    distance = 100_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        distance if reverse else -distance,
        mode='raw',
        join_style=join_style,
        miter_limit=miter_limit,
        tolerance=1.0,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    corner = [
        point for point in result.coords if point[0] >= -2.0e-10 and point[1] <= 2.0e-10
    ]
    assert len(corner) > 2
    # WGS84's inverse recovers the actual carried tangent-plane vector.
    # Spherical travel or a fitted shortest connector violates these loci.
    for longitude, latitude, z, m in corner:
        azimuth, _, length = GEOD.inv(0.0, 0.0, longitude, latitude)
        azimuth = math.radians(azimuth)
        east = length * math.sin(azimuth) / distance
        north = length * math.cos(azimuth) / distance
        if join_style == 'round':
            residual = abs(math.hypot(east, north) - 1.0)
        elif join_style == 'bevel':
            residual = abs(east - north - 1.0)
        else:
            residual = min(abs(east - 1.0), abs(north + 1.0))
            if miter_limit < math.sqrt(2.0):
                residual = min(
                    residual, abs(east - north - math.sqrt(2.0) * miter_limit)
                )
                assert east - north <= math.sqrt(2.0) * miter_limit + 2.0e-8
        assert residual <= 2.0e-8
        assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
        assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)
    rows = gm.GeometryArray([source, None]).offset_curve(
        distance if reverse else -distance,
        mode='raw',
        join_style=join_style,
        miter_limit=miter_limit,
        tolerance=1.0,
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_raw_original_edge_offset_uses_physical_ellipsoid_tangent(
    model: Literal['planar', 'chart', 'spherical'],
) -> None:
    start = (-20.0, 20.0)
    end = (-20.0 if model == 'chart' else 20.0, 60.0)
    space = gm.Space(crs='OGC:CRS84', model=model)
    source = gm.LineString([start, end], space=space)
    longitude, latitude = map(math.radians, start)
    end_longitude, end_latitude = map(math.radians, end)
    normal = np.array([
        math.cos(latitude) * math.cos(longitude),
        math.cos(latitude) * math.sin(longitude),
        math.sin(latitude),
    ])
    end_normal = np.array([
        math.cos(end_latitude) * math.cos(end_longitude),
        math.cos(end_latitude) * math.sin(end_longitude),
        math.sin(end_latitude),
    ])
    east_basis = np.array([-math.sin(longitude), math.cos(longitude), 0.0])
    north_basis = np.array([
        -math.sin(latitude) * math.cos(longitude),
        -math.sin(latitude) * math.sin(longitude),
        math.cos(latitude),
    ])
    eccentricity_squared = GEOD.f * (2.0 - GEOD.f)
    denominator = 1.0 - eccentricity_squared * math.sin(latitude) ** 2
    prime_vertical = GEOD.a / math.sqrt(denominator)
    meridian = GEOD.a * (1.0 - eccentricity_squared) / denominator**1.5
    if model == 'spherical':
        tangent = end_normal - float(normal @ end_normal) * normal
        east = prime_vertical * float(tangent @ east_basis)
        north = meridian * float(tangent @ north_basis)
    else:
        east = prime_vertical * math.cos(latitude) * (end_longitude - longitude)
        north = meridian * (end_latitude - latitude)
    left_azimuth = math.degrees(math.atan2(-north, east))
    expected_longitude, expected_latitude, _ = GEOD.fwd(
        *start, left_azimuth, 1_000_000.0
    )
    result = source.offset_curve(1_000_000.0, mode='raw', tolerance=0.25)
    assert result.geometry_type == 'LineString'
    assert result.space == space
    first = next(iter(result.coords))
    np.testing.assert_allclose(
        first, [expected_longitude, expected_latitude], rtol=0.0, atol=2.0e-11
    )


@pytest.mark.parametrize('mode', ['raw', 'clean'])
@pytest.mark.parametrize('radius', [1_000_000.0, 2_000_000.0])
def test_spherical_minor_arc_offset_uses_source_normals_on_selected_sphere(
    mode: Literal['raw', 'clean'],
    radius: float,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(
        [(-20.0, 0.0), (20.0, 0.0)],
        z=[2.0, 6.0],
        m=[10.0, 20.0],
        space=space,
    )
    metric = gm.Sphere(radius)
    distance = radius * 0.1
    coarse = source.offset_curve(distance, metric=metric, mode=mode)
    fine = source.offset_curve(distance, metric=metric, mode=mode, tolerance=0.25)
    coordinates = list(fine.coords)
    assert fine.space == space
    assert fine.geometry_type == 'LineString'
    assert fine.coordinate_axes == 'XYZM'
    assert len(coordinates) > len(list(coarse.coords))
    array = gm.GeometryArray([source, None]).offset_curve(
        distance, metric=metric, mode=mode, tolerance=0.25
    )
    first_row = array[0]
    assert first_row is not None
    assert list(first_row.coords) == coordinates
    assert array[1] is None
    # Equatorial north normals trace the parallel at angular latitude d/R.
    # The allowance covers binary64 direct travel and native degree publication,
    # not a local-projection approximation or the optional chord target.
    latitude_roundoff = 2.0e-12
    expected_latitude = math.degrees(0.1)
    assert coordinates[0][:2] == pytest.approx(
        (-20.0, expected_latitude),
        abs=latitude_roundoff,
        rel=0.0,
    )
    assert coordinates[-1][:2] == pytest.approx(
        (20.0, expected_latitude),
        abs=latitude_roundoff,
        rel=0.0,
    )
    for longitude, latitude, z, m in coordinates:
        assert latitude == pytest.approx(
            expected_latitude, abs=latitude_roundoff, rel=0.0
        )
        # Original-CRS ellipsoidal arclength is affine on this equatorial arc.
        fraction = (longitude + 20.0) / 40.0
        assert z == pytest.approx(2.0 + 4.0 * fraction, abs=2.0e-12, rel=0.0)
        assert m == pytest.approx(10.0 + 10.0 * fraction, abs=2.0e-12, rel=0.0)


def test_spherical_clean_offsets_use_the_whole_owner_and_original_ordinate_metric() -> (
    None
):
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 1.0
    angle = distance / radius
    metric = gm.Sphere(radius)
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM (LINESTRING ZM EMPTY,'
        'LINESTRING ZM (-20 0 0 0,20 0 40 400),'
        'LINESTRING ZM (0 -20 100 1000,0 20 140 1400))',
        space=space,
    )
    result = source.offset_curve(
        distance,
        metric=metric,
        mode='clean',
        tolerance=tolerance,
    )
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space
    assert len(result) == 3
    assert result[0].is_empty
    horizontal, vertical = result[1], result[2]
    assert isinstance(horizontal, gm.MultiLineString)
    assert isinstance(vertical, gm.MultiLineString)
    assert len(horizontal) == 2
    assert len(vertical) == 2
    cut = math.degrees(math.asin(math.tan(angle)))
    # Each member's requested side crosses the other member's two-sided tube.
    # Two boundary approximations intersect at more than 80 degrees here.
    angular_error = math.degrees(4.0 * tolerance / radius)
    assert list(horizontal[0].coords)[-1][0] == pytest.approx(
        -cut, abs=angular_error, rel=0.0
    )
    assert next(iter(horizontal[1].coords))[0] == pytest.approx(
        cut, abs=angular_error, rel=0.0
    )
    assert not gm.covers(horizontal, gm.Point(0.0, math.degrees(angle), space=space))
    ellipsoid = Geod(ellps='WGS84')
    total = ellipsoid.inv(0.0, -20.0, 0.0, 20.0)[2]
    for part in horizontal:
        assert part.coordinate_axes == 'XYZM'
        for longitude, _, z, m in part.coords:
            assert z == pytest.approx(longitude + 20.0, abs=2.0e-8, rel=0.0)
            assert m == pytest.approx(10.0 * z, abs=2.0e-8, rel=0.0)
    for part in vertical:
        assert part.coordinate_axes == 'XYZM'
        for longitude, latitude, z, m in part.coords:
            phi = math.degrees(
                math.atan2(
                    math.sin(math.radians(latitude)),
                    math.cos(math.radians(latitude))
                    * math.cos(math.radians(longitude)),
                )
            )
            fraction = ellipsoid.inv(0.0, -20.0, 0.0, phi)[2] / total
            assert z == pytest.approx(100.0 + 40.0 * fraction, abs=2.0e-8, rel=0.0)
            assert m == pytest.approx(10.0 * z, abs=2.0e-8, rel=0.0)
    rows = gm.GeometryArray([source, None]).offset_curve(
        distance,
        metric=metric,
        mode='clean',
        tolerance=tolerance,
    )
    first = rows[0]
    assert first is not None
    assert gm.equals(first, result)
    assert rows[1] is None


@pytest.mark.parametrize('longitude_shift', [0.0, 360.0])
def test_wide_oblique_raw_offset_retains_its_original_planar_sheet(
    longitude_shift: float,
) -> None:
    radius = 1_000_000.0
    distance = 10_000.0
    space = gm.Space(crs='OGC:CRS84', model='planar', epoch=2020.5)
    source = gm.LineString(
        [(-100.0 + longitude_shift, -10.0), (100.0 + longitude_shift, 10.0)],
        z=[0.0, 1.0],
        m=[0.0, 10.0],
        space=space,
    )
    result = source.offset_curve(
        distance, metric=gm.Sphere(radius), mode='raw', tolerance=1.0
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    coordinates = list(result.coords)
    assert coordinates[0][2:] == (0.0, 0.0)
    assert coordinates[-1][2:] == (1.0, 10.0)
    sphere = Geod(a=radius, b=radius)
    for longitude, latitude, parameter, measure in coordinates:
        original_longitude = -100.0 + longitude_shift + 200.0 * parameter
        original_latitude = -10.0 + 20.0 * parameter
        heading, _, traveled = sphere.inv(
            original_longitude, original_latitude, longitude, latitude
        )
        # Original literal coordinate fraction, not a fitted endpoint geodesic.
        expected_heading = math.atan2(
            -20.0, 200.0 * math.cos(math.radians(original_latitude))
        )
        assert traveled == pytest.approx(distance, abs=2.0e-6, rel=0.0)
        assert math.sin(math.radians(heading)) == pytest.approx(
            math.sin(expected_heading), abs=2.0e-10, rel=0.0
        )
        assert math.cos(math.radians(heading)) == pytest.approx(
            math.cos(expected_heading), abs=2.0e-10, rel=0.0
        )
        assert longitude_shift - 101.0 < longitude < longitude_shift + 101.0
        assert measure == pytest.approx(10.0 * parameter, abs=2.0e-10, rel=0.0)


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_spherical_round_offset_walks_carry_real_corner_records(
    reverse: bool, mode: Literal['raw', 'clean']
) -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 1.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.from_wkt(
        'LINESTRING ZM (-30 0 0 0,0 0 6 12,360 0 18 12,0 30 30 24)',
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        distance if reverse else -distance,
        metric=gm.Sphere(radius),
        mode=mode,
        tolerance=tolerance,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    coordinates = list(result.coords)
    first, last = coordinates[0], coordinates[-1]
    if reverse:
        first, last = last, first
    np.testing.assert_allclose(first[2:], [0.0, 0.0], rtol=0.0, atol=2.0e-8)
    np.testing.assert_allclose(last[2:], [30.0, 24.0], rtol=0.0, atol=2.0e-8)
    angle = distance / radius
    np.testing.assert_allclose(
        first[:2], [-30.0, -math.degrees(angle)], rtol=0.0, atol=2.0e-10
    )
    # This quadrant is the requested quarter-circle join, not either end cap.
    # Its two aliased original corner records have mean Z=12 and agreeing M=12.
    angular_floor = 2.0e-10
    corner = [
        point
        for point in coordinates
        if point[0] >= -angular_floor and point[1] <= angular_floor
    ]
    assert len(corner) > 2
    sphere = Geod(a=radius, b=radius)
    for longitude, latitude, z, m in corner:
        assert sphere.inv(0.0, 0.0, longitude, latitude)[2] == pytest.approx(
            distance, abs=tolerance, rel=0.0
        )
        assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
        assert m == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
    # End caps are buffer-only; the requested walk stops at the original
    # endpoint's normal image and cannot continue around its outward half disk.
    assert min(point[0] for point in coordinates) >= -30.0 - angular_floor
    rows = gm.GeometryArray([source, None]).offset_curve(
        distance if reverse else -distance,
        metric=gm.Sphere(radius),
        mode=mode,
        tolerance=tolerance,
    )
    assert rows[0] is not None
    assert gm.equals(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize(
    ('join_style', 'miter_limit'),
    [('round', 5.0), ('bevel', 5.0), ('miter', 5.0), ('miter', 0.1)],
)
@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_spherical_inside_corner_joins_at_actual_normal_contact(
    join_style: Literal['round', 'bevel', 'miter'],
    miter_limit: float,
    reverse: bool,
    mode: Literal['raw', 'clean'],
) -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 1.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        -distance if reverse else distance,
        metric=gm.Sphere(radius),
        mode=mode,
        join_style=join_style,
        miter_limit=miter_limit,
        tolerance=tolerance,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    angle = distance / radius
    latitude = math.degrees(angle)
    longitude = -math.degrees(math.asin(math.tan(angle)))
    coordinates = list(result.coords)
    # Intersect the latitude-r parallel with the normal of the meridian:
    # cos(latitude)*sin(longitude)=-sin(r). This is not Exp_corner(-r,r).
    error = math.degrees(4.0 * tolerance / radius)
    contact = [
        point
        for point in coordinates
        if abs(point[0] - longitude) <= error and abs(point[1] - latitude) <= error
    ]
    assert contact
    for _, _, z, m in contact:
        assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
        assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)
    assert max(point[0] for point in coordinates) <= longitude + error
    assert min(point[1] for point in coordinates) >= latitude - error
    rows = gm.GeometryArray([source, None]).offset_curve(
        -distance if reverse else distance,
        metric=gm.Sphere(radius),
        mode=mode,
        join_style=join_style,
        miter_limit=miter_limit,
        tolerance=tolerance,
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('mode', ['raw', 'clean'])
@pytest.mark.parametrize('reverse', [False, True])
def test_ellipsoidal_inside_join_meets_both_actual_normal_curves(
    reverse: bool,
    mode: str,
) -> None:
    distance = 100_000.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        -distance if reverse else distance, mode=mode, tolerance=1.0
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    oracle = Geod(ellps='WGS84')
    _, latitude, _ = oracle.fwd(0.0, 0.0, 0.0, distance)
    lower, upper = 0.0, 10.0
    # The incoming equator's actual normal image is a parallel. Intersect it
    # with the west normal launched from the outgoing meridian, independently
    # of the Rust contact's two-source continuation/Jacobi iteration.
    for _ in range(60):
        middle = (lower + upper) * 0.5
        _, candidate, _ = oracle.fwd(0.0, middle, -90.0, distance)
        if candidate < latitude:
            lower = middle
        else:
            upper = middle
    longitude, _, _ = oracle.fwd(0.0, (lower + upper) * 0.5, -90.0, distance)
    contacts = [
        point
        for point in result.coords
        if abs(point[0] - longitude) < 1e-8 and abs(point[1] - latitude) < 1e-8
    ]
    assert contacts
    for _, _, z, m in contacts:
        assert z == pytest.approx(12.0, abs=2e-8, rel=0.0)
        assert m == pytest.approx(120.0, abs=2e-8, rel=0.0)
    rows = gm.GeometryArray([source, None]).offset_curve(
        -distance if reverse else distance, mode=mode, tolerance=1.0
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


def test_ellipsoidal_spherical_source_buffer_uses_actual_normal_and_cap_travel() -> (
    None
):
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    distance = 100_000.0
    result = source.buffer(distance, tolerance=10.0)
    assert result.space == space
    assert result.coordinate_axes == 'XY'
    assert result.is_valid
    oracle = Geod(ellps='WGS84')
    # Normal-strip interiors and the round start cap have isolated support:
    # each ten-kilometre margin is well beyond the requested ten-metre error.
    for center, heading in [
        ((-15.0, 0.0), 0.0),
        ((0.0, 15.0), 90.0),
        ((-30.0, 0.0), -90.0),
    ]:
        for factor in [0.9, 1.1]:
            x, y, _ = oracle.fwd(*center, heading, factor * distance)
            assert gm.covers(result, gm.Point(x, y, space=space)) == (factor < 1.0)
    rows = gm.GeometryArray([source, None]).buffer(distance, tolerance=10.0)
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


def test_ellipsoidal_clean_walk_uses_constant_member_whole_owner_support() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    center = (-0.9, 0.9)
    blocker = gm.LineString(
        [center, center],
        z=[50.0, 50.0],
        m=[500.0, 500.0],
        space=space,
    )
    owner = gm.GeometryCollection([source, blocker], space=space)
    distance, tolerance = 100_000.0, 10.0
    raw = owner.offset_curve(distance, mode='raw', tolerance=tolerance)
    result = owner.offset_curve(distance, tolerance=tolerance)
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space
    assert isinstance(result[0], gm.MultiLineString)
    assert len(result[0]) == 2
    assert result[1].is_empty
    oracle = Geod(ellps='WGS84')
    assert any(
        oracle.inv(*center, *point[:2])[2] < distance * 0.1 for point in raw[0].coords
    )
    for part in result[0]:
        assert part.coordinate_axes == 'XYZM'
        for x, y, z, m in part.coords:
            assert oracle.inv(*center, x, y)[2] >= distance - 4.0 * tolerance
            assert 2.0 <= z <= 30.0
            assert 20.0 <= m <= 300.0


@pytest.mark.parametrize('mode', ['raw', 'clean'])
@pytest.mark.parametrize('reverse', [False, True])
def test_ellipsoidal_consuming_miter_meets_actual_normals_and_carried_line(
    reverse: bool,
    mode: str,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[2.0, 12.0, 30.0],
        m=[20.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    distance, limit, tolerance = 100_000.0, 0.1, 1.0
    result = source.offset_curve(
        distance if reverse else -distance,
        mode=mode,
        join_style='miter',
        miter_limit=limit,
        tolerance=tolerance,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    oracle = Geod(ellps='WGS84')
    _, south, _ = oracle.fwd(0.0, 0.0, 180.0, distance)
    carried = []
    for x, y, z, m in result.coords:
        heading, _, travel = oracle.inv(0.0, 0.0, x, y)
        projection = (
            travel
            * (math.sin(math.radians(heading)) - math.cos(math.radians(heading)))
            / math.sqrt(2.0)
        )
        if abs(projection - limit * distance) <= 4.0 * tolerance:
            carried.append((x, y))
            assert z == pytest.approx(12.0, abs=2e-8, rel=0.0)
            assert m == pytest.approx(120.0, abs=2e-8, rel=0.0)
    assert len(carried) >= 2
    assert any(abs(y - south) < 1e-8 and x < 0.0 for x, y in carried)
    # Independently find a meridian foot whose east-normal endpoint lies on the
    # clipping plane, rather than refitting a geodesic through the emitted seam.
    low, high = 0.0, 10.0
    for _ in range(60):
        middle = (low + high) * 0.5
        x, y, _ = oracle.fwd(0.0, middle, 90.0, distance)
        heading, _, travel = oracle.inv(0.0, 0.0, x, y)
        projection = (
            travel
            * (math.sin(math.radians(heading)) - math.cos(math.radians(heading)))
            / math.sqrt(2.0)
        )
        if projection > limit * distance:
            low = middle
        else:
            high = middle
    east_x, east_y, _ = oracle.fwd(0.0, (low + high) * 0.5, 90.0, distance)
    assert any(abs(x - east_x) < 1e-8 and abs(y - east_y) < 1e-8 for x, y in carried)
    rows = gm.GeometryArray([source, None]).offset_curve(
        distance if reverse else -distance,
        mode=mode,
        join_style='miter',
        miter_limit=limit,
        tolerance=tolerance,
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('reverse', [False, True])
def test_spherical_raw_inside_join_continues_short_original_carriers(
    reverse: bool,
) -> None:
    radius = 1_000_000.0
    angle = 0.1
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-1.0, 0.0), (0.0, 0.0), (360.0, 0.0), (0.0, 1.0)],
        z=[2.0, 6.0, 18.0, 30.0],
        m=[20.0, 120.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        (-angle if reverse else angle) * radius,
        metric=gm.Sphere(radius),
        mode='raw',
        tolerance=1.0,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    coordinates = list(result.coords)
    assert coordinates[0][2:] == ((30.0, 300.0) if reverse else (2.0, 20.0))
    assert coordinates[-1][2:] == ((2.0, 20.0) if reverse else (30.0, 300.0))
    for _, _, z, m in coordinates[1:-1]:
        assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
        assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)
    longitude = -math.degrees(math.asin(math.tan(angle)))
    latitude = math.degrees(angle)
    error = math.degrees(4.0 / radius)
    contact = [
        index
        for index, point in enumerate(coordinates)
        if abs(point[0] - longitude) <= error and abs(point[1] - latitude) <= error
    ]
    assert len(contact) == 1
    index = contact[0]
    assert 0 < index < len(coordinates) - 1
    incoming = coordinates[index:] if reverse else coordinates[: index + 1]
    outgoing = coordinates[: index + 1] if reverse else coordinates[index:]
    for _, y, _, _ in incoming:
        assert y == pytest.approx(latitude, abs=error, rel=0.0)
    for x, y, _, _ in outgoing:
        # The meridian's actual normal circle has constant Y=-sin(r).
        assert math.cos(math.radians(y)) * math.sin(math.radians(x)) == pytest.approx(
            -math.sin(angle), abs=2.0e-8, rel=0.0
        )
    # Both source feet are outside their finite one-degree edges. The joined
    # walk retains that local excursion, rather than connecting original ends.
    assert min(point[0] for point in coordinates) < -5.0
    rows = gm.GeometryArray([source, None]).offset_curve(
        (-angle if reverse else angle) * radius,
        metric=gm.Sphere(radius),
        mode='raw',
        tolerance=1.0,
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_spherical_inside_joint_admission_is_stricter_than_each_normal(
    mode: Literal['raw', 'clean'],
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString([(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)], space=space)
    # pi/4 < 0.9 < pi/2: both edge normals exist, but their supporting
    # circles require X²=1-2*sin(0.9)² < 0 and have no local contact.
    with pytest.raises(gm.GeometryError, match='local inside contact'):
        source.offset_curve(0.9, metric=gm.Sphere(1.0), mode=mode)
    # The two-sided neighborhood itself has no Raw-inside admission condition.
    neighborhood = source.buffer(0.9, metric=gm.Sphere(1.0))
    assert isinstance(neighborhood, gm.Polygon)
    assert not neighborhood.is_empty


@pytest.mark.parametrize('reverse', [False, True])
def test_clean_short_spherical_walk_keeps_visible_continuation_points(
    reverse: bool,
) -> None:
    angle = 0.1
    end = math.radians(1.0)
    tolerance = 1.0e-6
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-1.0, 0.0), (0.0, 0.0), (360.0, 0.0), (0.0, 1.0)],
        z=[2.0, 6.0, 18.0, 30.0],
        m=[20.0, 120.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        -angle if reverse else angle,
        metric=gm.Sphere(1.0),
        mode='clean',
        tolerance=tolerance,
    )
    assert isinstance(result, gm.MultiPoint)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    assert len(result) == 2
    phase = math.acos((1.0 - math.tan(angle) * math.sin(end)) / math.cos(end))
    expected = [
        (-math.degrees(phase), math.degrees(angle)),
        (
            math.degrees(
                math.atan2(-math.sin(angle), math.cos(angle) * math.cos(phase))
            ),
            math.degrees(math.asin(math.cos(angle) * math.sin(phase))),
        ),
    ]
    # Two approximated curves cross with sine of their angle above one half.
    # Eight targets cover their combined positional and native-embedding error.
    error = math.degrees(8.0 * tolerance)
    coordinates = list(result.coords)
    for x, y in expected:
        assert any(
            abs(point[0] - x) <= error and abs(point[1] - y) <= error
            for point in coordinates
        )
    for _, _, z, m in coordinates:
        assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
        assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)
    rows = gm.GeometryArray([source, None]).offset_curve(
        -angle if reverse else angle,
        metric=gm.Sphere(1.0),
        mode='clean',
        tolerance=tolerance,
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('reverse', [False, True])
def test_clean_spherical_walk_does_not_keep_unrequested_visible_normal_tails(
    reverse: bool,
) -> None:
    angle = 0.1
    tolerance = 1.0e-6
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString([(-1.0, 0.0), (0.0, 0.0), (0.0, 30.0)], space=space)
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        -angle if reverse else angle,
        metric=gm.Sphere(1.0),
        mode='clean',
        tolerance=tolerance,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    coordinates = list(result.coords)
    longitude = -math.degrees(math.asin(math.tan(angle)))
    latitude = math.degrees(angle)
    contact = coordinates[-1] if reverse else coordinates[0]
    error = math.degrees(4.0 * tolerance)
    assert contact[0] == pytest.approx(longitude, abs=error, rel=0.0)
    assert contact[1] == pytest.approx(latitude, abs=error, rel=0.0)
    # Buffer visibility begins earlier, around source phase3.24 degrees. The
    # requested Raw normal starts at its actual inside contact around5.76.
    assert max(point[0] for point in coordinates) <= longitude + error
    assert min(point[1] for point in coordinates) >= latitude - error


@pytest.mark.parametrize(
    ('join_style', 'miter_limit'),
    [('bevel', 5.0), ('miter', 5.0), ('miter', 1.0), ('miter', 0.8)],
)
@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_spherical_offset_outside_joins_follow_the_carried_style(
    join_style: Literal['bevel', 'miter'],
    miter_limit: float,
    reverse: bool,
    mode: Literal['raw', 'clean'],
) -> None:
    radius = 1_000_000.0
    distance = 100_000.0
    tolerance = 1.0
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(-30.0, 0.0), (0.0, 0.0), (0.0, 30.0)],
        z=[0.0, 12.0, 30.0],
        m=[0.0, 120.0, 300.0],
        space=space,
    )
    if reverse:
        source = source.reverse()
    result = source.offset_curve(
        distance if reverse else -distance,
        metric=gm.Sphere(radius),
        mode=mode,
        join_style=join_style,
        miter_limit=miter_limit,
        tolerance=tolerance,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    corner = [
        point for point in result.coords if point[0] >= -2.0e-10 and point[1] <= 2.0e-10
    ]
    assert len(corner) > 2
    # Independent spherical logarithm at (0,0), in offset-width coordinates.
    # The carried bevel is e-n=1; the miter follows e=1 and n=-1 until
    # the flat clipping line e-n=sqrt(2)*limit. A shortest surface connector
    # does not satisfy these tangent-plane equations.
    for longitude, latitude, z, m in corner:
        longitude, latitude = math.radians(longitude), math.radians(latitude)
        x = math.cos(latitude) * math.cos(longitude)
        y = math.cos(latitude) * math.sin(longitude)
        north = math.sin(latitude)
        length = math.hypot(y, north)
        scale = math.atan2(length, x) * radius / (length * distance)
        east, north = y * scale, north * scale
        if join_style == 'bevel':
            residual = abs(east - north - 1.0)
        else:
            residual = min(abs(east - 1.0), abs(north + 1.0))
            if miter_limit < math.sqrt(2.0):
                residual = min(
                    residual, abs(east - north - math.sqrt(2.0) * miter_limit)
                )
                assert east - north <= math.sqrt(2.0) * miter_limit + 2.0e-8
        assert residual <= 2.0e-8
        assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
        assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
@pytest.mark.parametrize('sphere', [False, True])
def test_raw_geographic_members_share_admission_and_keep_original_fields(
    model: Literal['planar', 'chart', 'spherical'], sphere: bool
) -> None:
    space = gm.Space(crs='OGC:CRS84', model=model, epoch=2020.5)
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM (LINESTRING ZM EMPTY,'
        'LINESTRING ZM (-30 20 2 20,30 20 6 60),'
        'MULTILINESTRING ZM (EMPTY,(80 -20 10 100,80 20 18 180)))',
        space=space,
    )
    metric = gm.Sphere(1_000_000.0) if sphere else None
    result = source.offset_curve(10_000.0, metric=metric, mode='raw', tolerance=1.0)
    assert isinstance(result, gm.GeometryCollection)
    assert result.space == space
    assert len(result) == 3
    assert result[0].is_empty
    first = result[1]
    second = result[2]
    assert isinstance(first, gm.LineString)
    assert isinstance(second, gm.MultiLineString)
    assert second[0].is_empty
    for original, output, endpoints in [
        (source[1], first, [(2.0, 20.0), (6.0, 60.0)]),
        (source[2][1], second[1], [(10.0, 100.0), (18.0, 180.0)]),
    ]:
        independent = original.offset_curve(
            10_000.0, metric=metric, mode='raw', tolerance=1.0
        )
        assert gm.equals_identical(output, independent)
        coordinates = list(output.coords)
        np.testing.assert_array_equal(coordinates[0][2:], endpoints[0])
        np.testing.assert_array_equal(coordinates[-1][2:], endpoints[1])
        for _, _, z, m in coordinates:
            assert m == pytest.approx(10.0 * z, abs=2.0e-8, rel=0.0)
    rows = gm.GeometryArray([source, None]).offset_curve(
        10_000.0, metric=metric, mode='raw', tolerance=1.0
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


@pytest.mark.parametrize('join_style', ['round', 'bevel', 'miter'])
@pytest.mark.parametrize('sign', [-1.0, 1.0])
def test_joined_spherical_raw_reversals_keep_the_bridge_and_corner_fields(
    join_style: Literal['round', 'bevel', 'miter'], sign: float
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical', epoch=2020.5)
    source = gm.LineString(
        [(0.0, 0.0), (20.0, 0.0), (0.0, 0.0)],
        z=[2.0, 12.0, 2.0],
        m=[20.0, 120.0, 20.0],
        space=space,
    )
    result = source.offset_curve(
        sign * 100_000.0,
        metric=gm.Sphere(1_000_000.0),
        mode='raw',
        join_style=join_style,
        tolerance=1.0,
    )
    assert isinstance(result, gm.LineString)
    assert result.space == space
    assert result.coordinate_axes == 'XYZM'
    coordinates = list(result.coords)
    # The Raw reversal crosses the source corner instead of taking the
    # footprint's outward semicircle.
    assert min(point[0] for point in coordinates) >= -2.0e-10
    assert max(point[0] for point in coordinates) <= 20.0 + 2.0e-10
    assert gm.covers(result, gm.Point(20.0, 0.0, space=space))
    assert gm.covers(result, gm.Point(0.0, 0.0, space=space))
    bridge = [point for point in coordinates if abs(point[0] - 20.0) < 2.0e-10]
    assert len(bridge) >= 3
    for _, _, z, m in bridge:
        assert z == pytest.approx(12.0, abs=2.0e-8, rel=0.0)
        assert m == pytest.approx(120.0, abs=2.0e-8, rel=0.0)
    rows = gm.GeometryArray([source, None]).offset_curve(
        sign * 100_000.0,
        metric=gm.Sphere(1_000_000.0),
        mode='raw',
        join_style=join_style,
        tolerance=1.0,
    )
    assert rows[0] is not None
    assert gm.equals_identical(rows[0], result)
    assert rows[1] is None


def test_spherical_coincident_clean_members_keep_their_own_field_recipients() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt(
        'GEOMETRYCOLLECTION ZM ('
        'LINESTRING ZM (-20 0 0 0,20 0 40 400),'
        'LINESTRING ZM (-20 0 100 1000,20 0 140 1400))',
        space=space,
    )
    result = source.offset_curve(
        100_000.0,
        metric=gm.Sphere(1_000_000.0),
        mode='clean',
        tolerance=1.0,
    )
    assert isinstance(result, gm.GeometryCollection)
    first, second = result[0], result[1]
    assert isinstance(first, gm.LineString)
    assert isinstance(second, gm.LineString)
    assert first.coordinate_axes == 'XYZM'
    assert second.coordinate_axes == 'XYZM'
    for a, b in zip(first.coords, second.coords, strict=True):
        np.testing.assert_allclose(a[:2], b[:2], rtol=0.0, atol=2.0e-10)
        assert b[2] - a[2] == pytest.approx(100.0, abs=2.0e-8, rel=0.0)
        assert b[3] - a[3] == pytest.approx(1000.0, abs=2.0e-8, rel=0.0)


@pytest.mark.parametrize('mode', ['raw', 'clean'])
def test_spherical_offset_retains_native_scale_below_normalized_binary64(
    mode: Literal['raw', 'clean'],
) -> None:
    radius = 1.0e308
    distance = 8.6e-17
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(
        [(0.0, 0.0), (1.0e-322, 0.0)],
        z=[2.0, 6.0],
        m=[10.0, 20.0],
        space=space,
    )
    result = source.offset_curve(distance, metric=gm.Sphere(radius), mode=mode)
    coordinates = list(result.coords)
    assert result.space == space
    assert result.geometry_type == 'LineString'
    assert coordinates[0][0] == 0.0
    assert coordinates[-1][0] == 1.0e-322
    assert coordinates[0][2:] == (2.0, 10.0)
    assert coordinates[-1][2:] == (6.0, 20.0)
    # Native latitude's half-spacing is the unavoidable publication uncertainty.
    physical_half_spacing = (math.ulp(0.0) * radius) * (math.pi / 360.0)
    for point in coordinates:
        assert point[1] > 0.0
        physical_north = (point[1] * radius) * (math.pi / 180.0)
        assert physical_north == pytest.approx(
            distance,
            abs=physical_half_spacing,
            rel=0.0,
        )


@pytest.mark.parametrize(
    'wkt',
    [
        'GEOMETRYCOLLECTION ZM (LINESTRING ZM EMPTY,'
        ' LINESTRING ZM (-20 0 2 10,20 0 6 20),MULTILINESTRING ZM EMPTY)',
        'MULTILINESTRING ZM (EMPTY,(-20 0 2 10,20 0 6 20),EMPTY)',
    ],
)
def test_spherical_normal_offset_retains_original_empty_member_slots(wkt: str) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.from_wkt(wkt, space=space)
    result = source.offset_curve(
        100_000.0, metric=gm.Sphere(1_000_000.0), tolerance=0.25
    )
    assert result.space == space
    assert result.geometry_type == source.geometry_type
    assert isinstance(result, gm.GeometryCollection | gm.MultiLineString)
    members = list(result)
    assert len(members) == 3
    assert members[0].is_empty
    assert members[2].is_empty
    line = members[1]
    assert isinstance(line, gm.LineString)
    coordinates = list(line.coords)
    assert coordinates[0][2:] == (2.0, 10.0)
    assert coordinates[-1][2:] == (6.0, 20.0)
    assert all(
        point[1] == pytest.approx(math.degrees(0.1), abs=2.0e-12, rel=0.0)
        for point in coordinates
    )


@pytest.mark.parametrize('pole_longitude', [25.0, -70.0])
def test_spherical_offset_uses_original_tangent_in_stored_pole_gauge(
    pole_longitude: float,
) -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString([(pole_longitude, 90.0), (10.0, 80.0)], space=space)
    result = source.offset_curve(
        100_000.0, metric=gm.Sphere(1_000_000.0), mode='raw', tolerance=0.5
    )
    first = next(iter(result.coords))
    # The source leaves the pole southward on longitude 10°. Its left normal
    # therefore leaves eastward on longitude 100°, regardless of pole spelling.
    assert first == pytest.approx(
        (100.0, 90.0 - math.degrees(0.1)), abs=2.0e-11, rel=0.0
    )


def test_spherical_offset_fields_use_source_ellipsoid_arclength() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    source = gm.LineString(
        [(0.0, 0.0), (0.0, 80.0)], z=[0.0, 1000.0], m=[0.0, 2000.0], space=space
    )
    offset = source.offset_curve(
        100_000.0, metric=gm.Sphere(1_000_000.0), mode='raw', tolerance=0.5
    )
    coordinates = list(offset.coords)
    assert len(coordinates) > 2
    full_source_length = GEOD.inv(0.0, 0.0, 0.0, 80.0)[2]
    different_from_sphere = False
    for _, latitude, z, m in coordinates:
        # The normal offset has sin(phi_out) = cos(d/R) sin(phi_source).
        # Recover the original meridian position, then independently measure its
        # WGS84 arclength rather than using the selected construction sphere.
        source_latitude = math.degrees(
            math.asin(math.sin(math.radians(latitude)) / math.cos(0.1))
        )
        fraction = GEOD.inv(0.0, 0.0, 0.0, source_latitude)[2] / full_source_length
        assert z == pytest.approx(1000.0 * fraction, abs=1.0e-8, rel=0.0)
        assert m == pytest.approx(2000.0 * fraction, abs=2.0e-8, rel=0.0)
        different_from_sphere |= abs(fraction - source_latitude / 80.0) > 1.0e-4
    assert different_from_sphere


def test_geographic_local_certificate_supports_offset_and_minimum_clearance() -> None:
    line = gm.LineString([(21.0, 52.0), (21.01, 52.0)], space=gm.Space(crs=4326))
    assert line.estimate_local_crs() == gm.CRS('EPSG:32634')

    offset = line.offset_curve(50.0, unit='meters')
    assert offset.geometry_type == 'LineString'
    assert offset.crs == gm.CRS('EPSG:4326')

    polygon = gm.box(21.0, 52.0, 21.001, 52.001, space=gm.Space(crs=4326))
    clearance = polygon.minimum_clearance(unit='meters')
    witness = polygon.minimum_clearance_line(unit='meters')
    assert math.isfinite(clearance)
    assert clearance > 0.0
    assert witness.geometry_type == 'LineString'
    assert witness.crs == gm.CRS('EPSG:4326')
    assert witness.length == pytest.approx(clearance, rel=1.0e-6)


@pytest.mark.parametrize('radius', [None, 1.0, 3.0])
def test_minimum_clearance_line_uses_the_original_root_after_support_refinement(
    radius: float | None,
) -> None:
    metric = None if radius is None else gm.Sphere(radius)

    def fixture(
        reverse: bool,
    ) -> tuple[gm.Geometry, tuple[float, ...], tuple[float, ...]]:
        root = [(0.0, 0.0, 10.0, 100.0), (1.0, 1.0, 210.0, 500.0)]
        if reverse:
            root.reverse()
        linework = gm.from_wkt(
            'MULTILINESTRING ZM ('
            f'({root[0][0]} {root[0][1]} {root[0][2]} {root[0][3]},'
            f' {root[1][0]} {root[1][1]} {root[1][2]} {root[1][3]}),'
            '(0.5 0.5001 110 300,0.5002 0.5003 111 301))',
            crs='OGC:CRS84',
            model='chart',
        )
        return linework, root[0], root[1]

    def chart_length(
        start: tuple[float, ...], end: tuple[float, ...], stop: float
    ) -> float:
        parameters = np.linspace(0.0, stop, 4097)
        longitudes = start[0] + parameters * (end[0] - start[0])
        latitudes = start[1] + parameters * (end[1] - start[1])
        lengths = GEOD.inv(
            longitudes[:-1],
            latitudes[:-1],
            longitudes[1:],
            latitudes[1:],
        )[2]
        return float(np.sum(lengths, dtype=np.float64))

    def assert_root_ordinates(
        witness: gm.LineString,
        start: tuple[float, ...],
        end: tuple[float, ...],
    ) -> None:
        foot = tuple(witness.coords)[-1]
        parameter = (foot[0] - start[0]) / (end[0] - start[0])
        assert foot[1] == pytest.approx(
            start[1] + parameter * (end[1] - start[1]), abs=1.0e-12
        )
        arclength_fraction = chart_length(start, end, parameter) / chart_length(
            start, end, 1.0
        )
        assert foot[2] == pytest.approx(
            start[2] + arclength_fraction * (end[2] - start[2]), abs=1.0e-8
        )
        assert foot[3] == pytest.approx(
            start[3] + arclength_fraction * (end[3] - start[3]), abs=1.0e-8
        )

    forward = fixture(False)
    reverse = fixture(True)
    for linework, start, end in (forward, reverse):
        assert_root_ordinates(
            linework.minimum_clearance_line(metric=metric), start, end
        )

    source_rows = gm.GeometryArray([forward[0], None, reverse[0]])[[2, 0, 1, 2]]
    witnesses = source_rows.minimum_clearance_line(metric=metric)
    expected_roots = [reverse, forward, None, reverse]
    for witness, expected in zip(witnesses, expected_roots, strict=True):
        if expected is None:
            assert witness is None
        else:
            assert_root_ordinates(witness, expected[1], expected[2])


def test_minimum_clearance_line_uses_the_source_grad_ellipsoid() -> None:
    source_crs = pyproj.CRS.from_epsg(4807)
    ellipsoid = source_crs.ellipsoid
    geodesic = Geod(
        a=ellipsoid.semi_major_metre,
        rf=ellipsoid.inverse_flattening,
    )
    # Keep the source chart on its own ellipsoid; a CRS84 transform would add
    # a datum shift and measure a different path. Paris's constant longitude
    # offset cancels in each inverse-distance call.
    degrees_per_grad = math.degrees(source_crs.axis_info[0].unit_conversion_factor)
    root_start = (0.0, 48.0, 10.0, 100.0)
    root_end = (2.0, 50.0, 210.0, 500.0)
    linework = gm.from_wkt(
        'MULTILINESTRING ZM ('
        '(0 48 10 100,2 50 210 500),'
        '(1 49.0001 110 300,1.0002 49.0003 111 301))',
        crs=source_crs.to_wkt(),
        model='chart',
    )
    witness = linework.minimum_clearance_line()
    foot = tuple(witness.coords)[-1]
    parameter = (foot[0] - root_start[0]) / (root_end[0] - root_start[0])
    assert foot[1] == pytest.approx(
        root_start[1] + parameter * (root_end[1] - root_start[1]), abs=1.0e-10
    )

    native_parameters = np.linspace(0.0, parameter, 4097)
    longitudes = (
        root_start[0] + native_parameters * (root_end[0] - root_start[0])
    ) * degrees_per_grad
    latitudes = (
        root_start[1] + native_parameters * (root_end[1] - root_start[1])
    ) * degrees_per_grad
    lengths = geodesic.inv(
        longitudes[:-1],
        latitudes[:-1],
        longitudes[1:],
        latitudes[1:],
    )[2]
    prefix = float(np.sum(lengths, dtype=np.float64))

    native_parameters = np.linspace(0.0, 1.0, 4097)
    longitudes = (
        root_start[0] + native_parameters * (root_end[0] - root_start[0])
    ) * degrees_per_grad
    latitudes = (
        root_start[1] + native_parameters * (root_end[1] - root_start[1])
    ) * degrees_per_grad
    lengths = geodesic.inv(
        longitudes[:-1],
        latitudes[:-1],
        longitudes[1:],
        latitudes[1:],
    )[2]
    fraction = prefix / float(np.sum(lengths, dtype=np.float64))
    assert foot[2] == pytest.approx(
        root_start[2] + fraction * (root_end[2] - root_start[2]), abs=1.0e-8
    )
    assert foot[3] == pytest.approx(
        root_start[3] + fraction * (root_end[3] - root_start[3]), abs=1.0e-8
    )


@pytest.mark.parametrize('longitude', [3.0, 0.1, 5.9, 179.99, 180.0, -179.99])
def test_geodesic_buffer_does_not_depend_on_the_utm_zone_position(
    longitude: float,
) -> None:
    # A point beside a zone edge fits that zone while its buffer reaches past
    # the zone's scale-error band; the frame follows the result instead. The
    # 0.1% linear scale-error promise bounds the area to 0.2%.
    buffered = gm.Point(longitude, 0, space=gm.Space(crs=4326)).buffer(200_000)
    central = gm.Point(3.0, 0, space=gm.Space(crs=4326)).buffer(200_000)
    assert buffered.geometry_type == 'Polygon'
    assert buffered.area == pytest.approx(central.area, rel=2e-3)


def test_geographic_buffer_refines_a_long_chart_parallel_before_construction() -> None:
    source = _six_hundred_kilometer_parallel()
    local = source.estimate_local_crs()
    assert local.to_epsg() == 32631
    geographic = pyproj.Transformer.from_crs(
        local.to_wkt(), 'OGC:CRS84', always_xy=True
    )
    fine_input = source.segmentize(250.0)

    line = gm.LineString(
        [
            (LONG_PARALLEL_WEST, LONG_PARALLEL_SOUTH),
            (LONG_PARALLEL_EAST, LONG_PARALLEL_SOUTH),
        ],
        space=gm.Space(crs=4326),
    )
    fine_line = line.segmentize(250.0)

    for distance, budget in ((1_000.0, 0.1), (10_000.0, 1.0)):
        # The selected TM certificate bounds projected curvature K between
        # 1e-7 and 2e-7 /m on this parallel and image scale by 1.02 (native
        # certificate coverage checks these envelopes). Its K*l²/8 refinement
        # gives l <= sqrt(8*budget/K_lower). Tangent rotation is at most K*l;
        # comparing two endpoint normals adds the fine reference's piece.
        curvature_upper = 2.0e-7
        maximum_piece_length = math.sqrt(8.0 * budget / 1.0e-7)
        fine_piece_length = 1.02 * 250.0
        fine_budget = curvature_upper * fine_piece_length**2 / 8.0
        angle_bound = curvature_upper * (maximum_piece_length + fine_piece_length)
        endpoint_bound = 2.0 * distance * math.sin(angle_bound / 2.0)
        arc_error = distance * (1.0 - math.cos(math.pi / (4.0 * 64)))
        # Distance functions and round Minkowski dilation are 1-Lipschitz in
        # input Hausdorff distance. The inscribed round-arc polygon contributes
        # d*(1-cos(pi/(4*q))); endpoint tangent displacement is separate.
        interior_bound = budget + fine_budget + arc_error
        result = source.buffer(
            distance, tolerance=abs(distance) * (1.0 - math.cos(math.pi / (4.0 * 64)))
        )
        reference = fine_input.buffer(
            distance, tolerance=abs(distance) * (1.0 - math.cos(math.pi / (4.0 * 64)))
        )
        actual_projected = shapely.from_wkt(
            result.to_space(gm.Space(crs=local, model='planar')).to_wkt()
        )
        reference_projected = shapely.from_wkt(
            reference.to_space(gm.Space(crs=local, model='planar')).to_wkt()
        )
        hausdorff = shapely.hausdorff_distance(actual_projected, reference_projected)
        assert hausdorff <= interior_bound

        actual_offset = line.offset_curve(
            distance,
            tolerance=abs(distance) * (1.0 - math.cos(math.pi / (4.0 * 64))),
            mode='raw',
        )
        reference_offset = fine_line.offset_curve(
            distance,
            tolerance=abs(distance) * (1.0 - math.cos(math.pi / (4.0 * 64))),
            mode='raw',
        )
        actual_offset_local = shapely.from_wkt(
            actual_offset.to_space(gm.Space(crs=local, model='planar')).to_wkt()
        )
        reference_offset_local = shapely.from_wkt(
            reference_offset.to_space(gm.Space(crs=local, model='planar')).to_wkt()
        )
        for actual_end, reference_end in (
            (actual_offset_local.coords[0], reference_offset_local.coords[0]),
            (actual_offset_local.coords[-1], reference_offset_local.coords[-1]),
        ):
            assert math.dist(actual_end, reference_end) <= endpoint_bound
        interior_samples = 0
        for start, end in pairwise(actual_offset_local.coords):
            for fraction in (0.0, 0.25, 0.5, 0.75):
                point = shapely.Point(
                    start[0] + fraction * (end[0] - start[0]),
                    start[1] + fraction * (end[1] - start[1]),
                )
                along = reference_offset_local.project(point)
                if (
                    maximum_piece_length
                    < along
                    < (reference_offset_local.length - maximum_piece_length)
                ):
                    interior_samples += 1
                    # TM scale changes projected distance. Measure the sampled
                    # chord back on the ellipsoid; inside the parallel's ends,
                    # the same-longitude meridian is its nearest connection.
                    longitude, latitude = geographic.transform(point.x, point.y)
                    assert LONG_PARALLEL_WEST <= longitude <= LONG_PARALLEL_EAST
                    physical_distance = GEOD.inv(
                        longitude, latitude, longitude, LONG_PARALLEL_SOUTH
                    )[2]
                    assert abs(physical_distance - distance) <= interior_bound
        assert interior_samples > 0

        if distance == 1_000.0:
            batch = gm.GeometryArray(
                [source, None, source], space=gm.Space(crs=4326)
            ).buffer(
                distance,
                tolerance=abs(distance) * (1.0 - math.cos(math.pi / (4.0 * 64))),
            )
            assert batch[0].to_wkb() == result.to_wkb()
            assert batch[1] is None
            assert batch[2].to_wkb() == result.to_wkb()

        if distance == 1_000.0:

            def maximum_relative_distance_error(
                geometry: gm.Geometry,
                operation_distance: float,
            ) -> float:
                samples = list(geometry.exterior.coords)
                errors = []
                for start, end in pairwise(samples):
                    for fraction in (0.0, 0.25, 0.5, 0.75):
                        longitude = start[0] + fraction * (end[0] - start[0])
                        latitude = start[1] + fraction * (end[1] - start[1])
                        errors.append(
                            abs(
                                _distance_to_long_parallel_boundary(longitude, latitude)
                                / operation_distance
                                - 1.0
                            )
                        )
                return max(errors)

            vertex_only = source.to_space_vertices(gm.Space(crs=local, model='planar'))
            assert vertex_only.num_coordinates == source.num_coordinates
            coarse_projected = vertex_only.buffer(
                distance,
                tolerance=abs(distance) * (1.0 - math.cos(math.pi / (4.0 * 64))),
            )
            coarse_result = coarse_projected.to_space(
                gm.Space(crs=4326, model='planar')
            )
            assert maximum_relative_distance_error(result, distance) <= 0.001
            assert maximum_relative_distance_error(coarse_result, distance) > 0.001


@pytest.mark.parametrize('operation', ['polylabel', 'inscribed', 'enclosing'])
def test_geographic_interior_searches_use_refined_boundary_support(
    operation: str,
) -> None:
    source = _six_hundred_kilometer_parallel()
    fine_input = source.segmentize(250.0)
    local = source.estimate_local_crs()
    assert local.to_epsg() == 32631
    projected_bounds = source.to_space(gm.Space(crs=local, model='planar')).bounds
    assert projected_bounds is not None
    extent = math.hypot(
        projected_bounds[2] - projected_bounds[0],
        projected_bounds[3] - projected_bounds[1],
    )
    input_budget = 1.0e-4 * extent

    if operation == 'enclosing':
        enclosing_circle = source.minimum_bounding_circle()
        actual_enclosing_radius = enclosing_circle.radius
        reference_enclosing_radius = (
            fine_input
            .to_space(gm.Space(crs=local, model='planar'))
            .minimum_bounding_circle(metric='cartesian')
            .radius
        )
        assert (
            abs(actual_enclosing_radius - reference_enclosing_radius)
            <= 4.0 * input_budget
        )
        realization_tolerance = 10.0
        realized = enclosing_circle.to_geometry(tolerance=realization_tolerance)
        assert realized.space == enclosing_circle.space == source.space
        assert enclosing_circle.metric is None
        assert enclosing_circle.unit == 'meters'
        assert enclosing_circle.center.space == source.space
        center = enclosing_circle.center
        circle_vertices = list(realized.exterior.coords)
        assert len(circle_vertices) >= 4
        # This Space is Planar: each emitted edge interpolates native longitude
        # and latitude affinely. The extra millimetre covers inverse/coordinate
        # evaluation rounding independently of the requested positional target.
        assert source.space.model == 'planar'
        for first, last in pairwise(circle_vertices):
            for fraction in (0.0, 0.25, 0.5, 0.75, 1.0):
                longitude = first[0] + fraction * (last[0] - first[0])
                latitude = first[1] + fraction * (last[1] - first[1])
                _, _, distance = GEOD.inv(center.x, center.y, longitude, latitude)
                assert abs(distance - actual_enclosing_radius) <= (
                    realization_tolerance + 0.001
                )
        return

    fine_polygon_local = shapely.from_wkt(
        fine_input.to_space(gm.Space(crs=local, model='planar')).to_wkt()
    )
    # Each input chord approximation perturbs both candidate clearance and
    # optimum radius; the candidate search can lose another tolerance.
    fine_input_budget = 2.0e-7 * (1.02 * 250.0) ** 2 / 8.0
    clearance_bound = 2.0 * (input_budget + fine_input_budget) + 1.0
    independent_radius_line = shapely.maximum_inscribed_circle(
        fine_polygon_local,
        tolerance=1.0,
    )
    reference_clearance = independent_radius_line.length
    if operation == 'polylabel':
        actual_label_local = source.polylabel(tolerance=1.0).to_space(
            gm.Space(crs=local, model='planar')
        )
        label_local = shapely.Point(actual_label_local.x, actual_label_local.y)
        assert fine_polygon_local.covers(label_local)
        actual_clearance = fine_polygon_local.boundary.distance(label_local)
        assert abs(actual_clearance - reference_clearance) <= clearance_bound
        return

    inscribed_circle = source.maximum_inscribed_circle(tolerance=1.0)
    actual_radius = inscribed_circle.radius
    reference_radius = fine_input.maximum_inscribed_circle(tolerance=1.0).radius
    assert abs(actual_radius - reference_clearance) <= clearance_bound
    assert abs(actual_radius - reference_radius) <= clearance_bound

    actual_circle = inscribed_circle.to_geometry()
    actual_circle_local = _projected_chart_outline(actual_circle, local)
    assert shapely.covers(
        shapely.buffer(fine_polygon_local, input_budget),
        actual_circle_local,
    )


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_large_polar_buffer_requires_a_geographic_space_for_full(
    model: str,
) -> None:
    point = gm.Point(0.0, 89.9999, space=gm.Space(crs=4326))
    with pytest.raises(gm.InvalidGeometryError, match='Planar Space'):
        point.buffer(50_000_000)

    geographic = gm.Space(crs=4326, model=model)
    result = point.to_space(geographic).buffer(50_000_000)
    assert result.space == geographic
    assert gm.equals(result, gm.Polygon.full(space=geographic))


LATITUDE_DOMAIN_MSG = r'invalid longitude/latitude \(0, 95\)'


def test_geodesic_distance_scalar_batch_latitude_domain_parity() -> None:
    outside = gm.Point(0.0, 95.0, space=gm.Space(crs=4326))
    end = gm.Point(1.0, 0.0, space=gm.Space(crs=4326))
    with pytest.raises(gm.InvalidGeometryError, match=LATITUDE_DOMAIN_MSG):
        gm.distance(outside, end)
    with pytest.raises(gm.InvalidGeometryError, match=LATITUDE_DOMAIN_MSG):
        gm.distance(gm.GeometryArray([outside]), end)


def test_line_interpolate_count_admits_source_before_ellipsoid_resolution() -> None:
    unsupported = '+proj=longlat +a=6378137 +f=0.1 +type=crs'

    invalid_source = gm.LineString(
        [(0.0, 0.0), (0.0, 95.0)], space=gm.Space(crs=unsupported)
    )
    two_faults = gm.GeometryArray([invalid_source], space=gm.Space(crs=unsupported))
    with pytest.raises(gm.InvalidGeometryError, match=LATITUDE_DOMAIN_MSG) as excinfo:
        two_faults.line_interpolate(count=1)
    assert excinfo.value.__notes__ == ['while processing array element 0']

    valid_source = gm.LineString(
        [(0.0, 0.0), (0.0, 1.0)], space=gm.Space(crs=unsupported)
    )
    with pytest.raises(
        gm.CRSError, match='order-six binary64 series domain'
    ) as excinfo:
        gm.GeometryArray(
            [valid_source], space=gm.Space(crs=unsupported)
        ).line_interpolate(count=1)
    assert excinfo.value.__notes__ == ['while processing array element 0']

    wgs84_invalid_source = gm.LineString(
        [(0.0, 0.0), (0.0, 95.0)], space=gm.Space(crs=4326)
    )
    with pytest.raises(gm.InvalidGeometryError, match=LATITUDE_DOMAIN_MSG) as excinfo:
        gm.GeometryArray(
            [wgs84_invalid_source], space=gm.Space(crs=4326)
        ).line_interpolate(count=1)
    assert excinfo.value.__notes__ == ['while processing array element 0']

    nullable = gm.GeometryArray([None, invalid_source], space=gm.Space(crs=unsupported))
    with pytest.raises(gm.InvalidGeometryError, match=LATITUDE_DOMAIN_MSG) as excinfo:
        nullable.line_interpolate(count=1)
    assert excinfo.value.__notes__ == ['while processing array element 1']


def test_packed_geodesic_measures_validate_present_line_and_polygon_rows() -> None:
    valid_line = gm.LineString([(0, 0), (1, 0)], space=gm.Space(crs=4326))
    invalid_line = gm.LineString([(0, 0), (0, 95)], space=gm.Space(crs=4326))
    lines = gm.GeometryArray([valid_line, None, invalid_line], space=gm.Space(crs=4326))
    with pytest.raises(gm.InvalidGeometryError, match=LATITUDE_DOMAIN_MSG):
        _ = lines.length

    valid_polygon = gm.from_wkt(
        'POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))',
        crs=4326,
    )
    invalid_polygon = gm.from_wkt(
        'POLYGON ((0 0, 2 0, 0 95, 0 0))',
        crs=4326,
    )
    polygons = gm.GeometryArray(
        [valid_polygon, None, invalid_polygon], space=gm.Space(crs=4326)
    )
    with pytest.raises(gm.InvalidGeometryError, match=LATITUDE_DOMAIN_MSG):
        _ = polygons.length


@pytest.mark.parametrize('method', ['to_space_vertices', 'to_space'])
def test_transform_broadcasts_source_epoch_to_every_vertex(method: str) -> None:
    # ITRF2014 -> GDA2020 moves each stored vertex with its epoch. The
    # continuous path also has to admit the spans between those vertices.
    verts = [(133.0 + i * 0.5, -25.0 - i * 0.3) for i in range(8)]
    target = gm.Space(crs=7844, model='planar')
    transformed = []
    for epoch in (2010.0, 2000.0):
        space = gm.Space(crs=9000, epoch=epoch)
        source = gm.LineString(verts, space=space)
        if method == 'to_space_vertices':
            line = source.to_space_vertices(target)
        else:
            line = source.to_space(target)
        xs, ys = line.coords.x, line.coords.y
        assert line.space == target
        matches = iter(zip(xs, ys, strict=True))
        for lon, lat in verts:
            scalar = gm.Point(lon, lat, space=space).to_space(target)
            assert any(
                float(x) == pytest.approx(scalar.x, rel=0.0, abs=1e-12)
                and float(y) == pytest.approx(scalar.y, rel=0.0, abs=1e-12)
                for x, y in matches
            ), f'missing transformed vertex {(lon, lat)} at epoch {epoch}'
        if method == 'to_space_vertices':
            assert len(xs) == len(verts)
        transformed.append(float(xs[0]))
    assert transformed[0] != pytest.approx(transformed[1], rel=0.0, abs=1e-9)

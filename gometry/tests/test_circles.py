"""Retained circle solutions, frames, and deferred polygon realization."""

import copy
import math
import pickle
import types
from collections.abc import Sequence

import gometry as gm
import numpy as np
import pytest
from numpy.testing import assert_array_equal


def _assert_point_position_and_fields(actual: gm.Point, expected: gm.Point) -> None:
    assert actual.space == expected.space
    assert (actual.x, actual.y) == (expected.x, expected.y)
    assert actual.has_z == expected.has_z
    assert actual.has_m == expected.has_m
    if expected.has_z:
        assert actual.z == expected.z
    if expected.has_m:
        assert actual.m == expected.m


def test_circle_truthiness_distinguishes_empty_from_zero_radius() -> None:
    circles = gm.GeometryArray([
        gm.Point(1, 2),
        None,
        gm.from_wkt('POINT EMPTY'),
    ]).minimum_bounding_circle()
    assert bool(circles[0])
    assert not circles[0].is_empty
    assert not bool(circles[2])
    assert circles[2].is_empty
    assert_array_equal(circles.is_empty, [False, False, True])
    assert_array_equal(circles.is_missing, [False, True, False])
    assert bool(circles)
    assert not bool(circles[:0])


def test_planar_bounding_circle_uses_selected_areal_support() -> None:
    cancelled = gm.from_wkt('POLYGON ((0 0,4 0,4 4,0 4,0 0),(0 0,4 0,4 4,0 4,0 0))')
    circle = cancelled.minimum_bounding_circle()
    assert circle.is_empty
    assert math.isnan(circle.radius)

    for wkt in [
        'POLYGON ((0 0,4 0,4 4,0 4,0 0),(100 100,101 100,101 101,100 101,100 100))',
        'POLYGON ((0 0,4 0,4 4,2 4,2 100,2 4,0 4,0 0))',
    ]:
        circle = gm.from_wkt(wkt).minimum_bounding_circle()
        assert circle.center.x == pytest.approx(2.0)
        assert circle.center.y == pytest.approx(2.0)
        assert circle.radius == pytest.approx(math.sqrt(8.0))


def test_spherical_metric_encloses_a_tiny_planar_area() -> None:
    width = 80 * math.ulp(0.0)
    space = gm.Space(crs=4326, model='planar')
    polygon = gm.Polygon(
        [(0, 0), (width, 0), (width, width), (0, width), (0, 0)],
        space=space,
    )
    circle = polygon.minimum_bounding_circle(metric=gm.Sphere(1e308))
    expected = (width * 1e308) * (math.pi / 360.0) * math.sqrt(2.0)
    assert circle.radius == pytest.approx(expected, rel=0.002, abs=0.0)
    assert circle.radius >= expected * (1.0 - 1e-14)
    assert 0.0 < circle.center.x < width
    assert 0.0 < circle.center.y < width
    for x, y in [(0.0, 0.0), (width, 0.0), (width, width), (0.0, width)]:
        distance = math.hypot(
            (circle.center.x - x) * 1e308,
            (circle.center.y - y) * 1e308,
        ) * (math.pi / 180.0)
        assert circle.radius >= distance * (1.0 - 1e-14)


@pytest.mark.parametrize(
    ('selection', 'rows'),
    [
        ([2, 0, 2], [2, 0, 2]),
        (np.array([-1, 0]), [2, 0]),
        ([False, True, True], [1, 2]),
        (np.array([True, False, True]), [0, 2]),
        ([], []),
    ],
)
def test_circle_array_selection_preserves_solution_and_frame(selection, rows) -> None:
    circles = gm.GeometryArray([
        gm.Point(9, 10, space=gm.Space(crs=4326, epoch=2020.5)),
        gm.Point(1, 2, space=gm.Space(crs=4326, epoch=2020.5)),
        None,
        gm.Point(3, 4, space=gm.Space(crs=4326, epoch=2020.5)),
    ]).minimum_bounding_circle()[1:]
    selected = circles[selection]
    assert list(selected) == [circles[row] for row in rows]
    assert selected.center.crs == circles.center.crs
    assert selected.center.epoch == circles.center.epoch
    assert selected.to_geometry() == circles.to_geometry()[selection]


@pytest.mark.parametrize(
    ('selection', 'error'),
    [
        (True, TypeError),
        (np.bool_(False), TypeError),
        ([True], IndexError),
        ([3], IndexError),
        (np.array([[0]]), TypeError),
    ],
)
def test_circle_array_rejects_invalid_row_selection(selection, error) -> None:
    circles = gm.GeometryArray([gm.Point(1, 2), None]).minimum_bounding_circle()
    with pytest.raises(error):
        circles[selection]


@pytest.mark.parametrize(
    ('wkt', 'crs', 'unit', 'operation'),
    [
        ('POINT ZM (1 -0 7 13)', None, None, 'minimum_bounding_circle'),
        ('POINT EMPTY', None, None, 'minimum_bounding_circle'),
        ('MULTIPOINT ((0 0), (3 0), (1 2))', None, None, 'minimum_bounding_circle'),
        ('MULTIPOINT ((-1e300 0), (1e300 0))', None, None, 'minimum_bounding_circle'),
        ('MULTIPOINT ((-1e-300 0), (1e-300 0))', None, None, 'minimum_bounding_circle'),
        ('POLYGON ((0 0, 4 0, 4 2, 0 2, 0 0))', None, None, 'maximum_inscribed_circle'),
        ('POLYGON ((0 0, 1 0, 2 0, 0 0))', None, None, 'maximum_inscribed_circle'),
        ('POINT ZM (10 20 7 13)', 4326, None, 'minimum_bounding_circle'),
        ('MULTIPOINT ((10 20), (10.1 20.1))', 4326, None, 'minimum_bounding_circle'),
        (
            'MULTIPOINT ((10 20), (10.1 20), (10 20.1))',
            4326,
            None,
            'minimum_bounding_circle',
        ),
        (
            'MULTIPOINT ((10 20), (10.1 20), (10 20.1))',
            4326,
            'planar',
            'minimum_bounding_circle',
        ),
        ('MULTIPOINT ((0 0), (3 0), (1 2))', 2227, 'meters', 'minimum_bounding_circle'),
    ],
)
def test_circle_pickle_retains_solution(wkt, crs, unit, operation) -> None:
    source = gm.from_wkt(wkt, crs=crs)
    if crs == 4326:
        source = source.with_space(source.space.__replace__(epoch=2020.5))
    metric = 'cartesian' if unit == 'planar' else None
    circle = getattr(source, operation)(
        metric=metric, unit=None if unit == 'planar' else unit
    )
    payload = pickle.dumps(circle)
    gm.crs_clear_cache()
    restored = pickle.loads(payload)
    assert restored == circle
    assert restored.center == circle.center
    assert restored.radius.hex() == circle.radius.hex()
    assert restored.space == circle.space
    assert restored.metric == circle.metric
    assert restored.unit == circle.unit
    tolerances = (
        [circle.radius * fraction for fraction in (0.01, 0.001)]
        if math.isfinite(circle.radius) and circle.radius > 0
        else [None]
    )
    for tolerance in tolerances:
        assert restored.to_geometry(tolerance=tolerance) == circle.to_geometry(
            tolerance=tolerance
        )


def test_circle_array_pickle_retains_selected_and_missing_rows() -> None:
    circles = gm.GeometryArray([
        gm.Point(1, 2),
        None,
        gm.from_wkt('POINT EMPTY'),
        gm.LineString([(0, 0), (3, 4)]),
    ]).minimum_bounding_circle()[::-1]
    restored = pickle.loads(pickle.dumps(circles))
    assert restored == circles
    assert restored.center == circles.center
    assert_array_equal(restored.radius, circles.radius)
    assert_array_equal(restored.is_missing, circles.is_missing)
    assert restored.to_geometry() == circles.to_geometry()


def test_circle_array_generic_alias_is_a_native_runtime_contract() -> None:
    dense = gm.CircleArray[gm.Circle]
    nullable = gm.CircleArray[gm.Circle | None]
    assert isinstance(dense, types.GenericAlias)
    assert dense.__origin__ is gm.CircleArray
    assert dense.__args__ == (gm.Circle,)
    assert nullable.__origin__ is gm.CircleArray
    assert nullable.__args__ == (gm.Circle | None,)


@pytest.mark.parametrize(
    ('crs', 'unit'),
    [(None, None), (None, 'planar'), (4326, None), (4326, 'planar'), (4326, 'meters')],
)
def test_single_site_bounding_circle_resolves_source_position_and_fields(
    crs: int | None,
    unit: str | None,
) -> None:
    source = gm.Point(370.125, -0.0, z=7.25, m=13.5, space=gm.Space(crs=crs))
    duplicate = gm.Point(370.125, -0.0, z=8.5, m=19.25, space=gm.Space(crs=crs))
    metric = 'cartesian' if unit == 'planar' else None
    resolved = gm.Point(370.125, -0.0, z=7.875, space=source.space)
    for shape, expected in [
        (source, source),
        (gm.MultiPoint([source, duplicate]), resolved),
    ]:
        circle = shape.minimum_bounding_circle(
            metric=metric, unit=None if unit == 'planar' else unit
        )
        assert circle.radius == 0
        _assert_point_position_and_fields(circle.center, expected)
        if shape is source:
            assert circle.center.to_wkb() == source.to_wkb()
        assert circle.to_geometry().to_wkb() == circle.center.to_wkb()
        assert circle.center.crs == source.crs


@pytest.mark.parametrize('crs', [None, 4326])
def test_circle_array_preserves_source_fields_beside_computed_centers(
    crs: int | None,
) -> None:
    first = gm.Point(0, -0.0, z=7.25, m=13.5, space=gm.Space(crs=crs))
    second = gm.Point(0.001, 0.001, z=8.5, m=19.25, space=gm.Space(crs=crs))
    circles = gm.GeometryArray([
        gm.MultiPoint([first]),
        gm.MultiPoint([first, second]),
        None,
    ]).minimum_bounding_circle()
    _assert_point_position_and_fields(circles.center[0], first)
    assert circles.to_geometry()[0].to_wkb() == circles.center[0].to_wkb()
    assert not circles.center[1].has_z
    assert not circles.center[1].has_m
    assert circles.center[2] is None


@pytest.mark.parametrize(
    'operation', ['maximum_inscribed_circle', 'minimum_bounding_circle']
)
def test_circle_exposes_the_solved_center_and_radius_at_multiple_resolutions(
    operation: str,
) -> None:
    source = gm.box(0, 0, 4, 4)
    circle = getattr(source, operation)()
    assert isinstance(circle, gm.Circle)
    assert isinstance(circle.center, gm.Point)
    assert gm.equals(circle.center, gm.Point(2, 2))
    expected_radius = 2 if operation == 'maximum_inscribed_circle' else math.sqrt(8)
    assert circle.radius == pytest.approx(expected_radius)
    assert circle.unit is None
    assert circle.space == source.space
    for tolerance in [0.2, 0.05, 0.01]:
        polygon = circle.to_geometry(tolerance=tolerance)
        if operation == 'maximum_inscribed_circle':
            assert gm.covers(source, polygon)
        else:
            assert gm.covers(polygon, source)
    assert circle.radius == pytest.approx(expected_radius)
    assert copy.copy(circle) is circle
    assert copy.deepcopy(circle) is circle
    assert 'radius=' in repr(circle)


@pytest.mark.parametrize(
    'operation', ['maximum_inscribed_circle', 'minimum_bounding_circle']
)
def test_circle_array_preserves_missing_empty_and_sliced_rows(operation: str) -> None:
    source = gm.GeometryArray([gm.box(0, 0, 4, 4), None, gm.Polygon()])
    circles = getattr(source, operation)()
    assert isinstance(circles, gm.CircleArray)
    assert isinstance(circles, Sequence)
    assert len(circles) == 3
    assert isinstance(circles[0], gm.Circle)
    assert circles[0] == circles[0]
    assert circles[0] in circles
    assert circles.count(circles[0]) == 1
    assert circles.count(None) == 1
    assert circles.index(None) == 1
    assert circles.index(circles[0], -3, -1) == 0
    assert None in circles
    assert circles[:] == circles
    assert circles != circles[::-1]
    assert circles[1] is None
    assert circles[-1].center.is_empty
    assert math.isnan(circles[-1].radius)
    assert_array_equal(circles.is_missing, [False, True, False])
    assert_array_equal(np.isnan(circles.radius), [False, True, True])
    assert_array_equal(circles.center.is_missing, [False, True, False])
    assert circles.center[2].is_empty
    assert circles.to_geometry()[2].to_wkt() == 'POLYGON EMPTY'
    assert circles.to_geometry()[1] is None
    assert_array_equal(circles[::-1].is_missing, [False, True, False])
    assert_array_equal(circles[1:].is_missing, [True, False])
    assert len(circles[2:1]) == 0
    assert len(circles[:0]) == 0
    assert not circles[:0]
    assert list(circles)[1] is None
    assert next(reversed(circles)).center.is_empty
    with pytest.raises(IndexError):
        _ = circles[3]
    with pytest.raises(ValueError, match='not in CircleArray'):
        circles.index(circles[0], 1)


def test_circle_value_equality_uses_the_retained_disk() -> None:
    source = gm.MultiPoint([(0, 0), (4, 0), (1, 3)])
    first = source.minimum_bounding_circle()
    second = gm.MultiPoint([(1, 3), (4, 0), (0, 0)]).minimum_bounding_circle()
    assert first == second
    assert first != gm.MultiPoint([(0, 0), (5, 0)]).minimum_bounding_circle()
    assert first != object()
    with pytest.raises(TypeError):
        hash(first)


def test_zero_radius_circle_equality_uses_values_across_solvers() -> None:
    polygon = gm.Polygon([(0, 0), (1, 1), (2, 2), (0, 0)]).maximum_inscribed_circle()
    point = polygon.center.minimum_bounding_circle()
    assert point.center == polygon.center
    assert point.radius == polygon.radius == 0
    assert point == polygon


def test_finite_numeric_circle_realizes_at_large_coordinate_offset() -> None:
    center = 2.0**60
    source = gm.Polygon([
        (center, center),
        (center + 2.0**20, center),
        (center, center + 2.0**12),
    ])
    circle = source.maximum_inscribed_circle()
    assert math.isfinite(circle.radius)
    assert circle.radius > 0
    before = circle.radius
    geometry = circle.to_geometry()
    assert gm.covers(source, geometry)
    assert circle.radius == before
    assert not circle.center.is_empty


@pytest.mark.parametrize(
    ('coordinates', 'expected_radius'),
    [
        ([(0, 0), (0, 1)], 55287.19427889939),
        ([(0, 0), (120, 0)], 6679169.447596414),
        ([(0, 0), (360, 0), (120, 0)], 6679169.447596414),
        ([(0, 0), (180, 0)], 10001965.729312724),
        ([(179.8, 0), (-179.8, 0)], 22263.898158653446),
    ],
)
def test_geographic_two_point_circle_retains_ellipsoidal_midpoint_and_radius(
    coordinates: list[tuple[float, float]],
    expected_radius: float,
) -> None:
    space = gm.Space(crs=4326, model='chart')
    points = gm.MultiPoint(coordinates, space=space)
    circle = points.minimum_bounding_circle()
    assert circle.unit == 'meters'
    assert circle.space == points.space
    assert circle.radius == pytest.approx(expected_radius, rel=0.002)
    assert circle.center.crs == points.crs
    for point in coordinates:
        assert gm.distance(
            circle.center, gm.Point(point, space=space)
        ) <= circle.radius * (1 + 1e-12)


def test_geographic_two_point_circle_can_realize_its_retained_disk() -> None:
    points = gm.MultiPoint([(0, 0), (0, 1)], space=gm.Space(crs=4326))
    circle = points.minimum_bounding_circle()
    polygon = circle.to_geometry()
    assert polygon.crs == points.crs
    assert polygon.geometry_type == 'Polygon'
    assert circle.radius == pytest.approx(55287.19427889939, rel=0.002)


def test_chart_circle_realization_covers_sites_across_the_seam() -> None:
    space = gm.Space(crs=4326, model='chart')
    points = gm.MultiPoint([(179.8, 0.0), (-179.8, 0.0)], space=space)
    circle = points.minimum_bounding_circle()
    polygon = circle.to_geometry()
    assert polygon.space == space
    assert gm.covers(polygon, points)


def test_geographic_two_point_circle_honors_native_angular_axes() -> None:
    # EPSG:4807 uses grads and the Paris prime meridian.
    left = gm.Point(0, 0, space=gm.Space(crs=4807))
    right = gm.Point(0, 1, space=gm.Space(crs=4807))
    circle = gm.MultiPoint([left, right]).minimum_bounding_circle()
    assert circle.unit == 'meters'
    assert circle.center.crs == left.crs
    assert circle.radius == pytest.approx(gm.distance(left, right) / 2, rel=0.002)
    assert gm.distance(circle.center, left) <= circle.radius * (1 + 1e-12)
    assert gm.distance(circle.center, right) <= circle.radius * (1 + 1e-12)


def test_geographic_wide_two_point_circle_realizes_in_its_source_space() -> None:
    circle = gm.MultiPoint(
        [(0, 0), (120, 0)], space=gm.Space(crs=4326)
    ).minimum_bounding_circle()
    geometry = circle.to_geometry()
    assert geometry.space == circle.space
    assert circle.radius == pytest.approx(6679169.447596414, rel=0.002)


def test_circle_projected_units_remain_explicit() -> None:
    source = gm.box(0, 0, 10, 10, space=gm.Space(crs=2263))
    native = source.maximum_inscribed_circle()
    meters = source.maximum_inscribed_circle(unit='meters')
    assert native.unit is None
    assert meters.unit == 'meters'
    assert meters.radius == pytest.approx(native.radius * 0.30480060960121924)
    assert native.center.crs == source.crs
    assert meters.center.crs == source.crs
    assert native.space == meters.space
    assert gm.equals(native.center, meters.center)


def test_circle_center_and_polygon_preserve_source_epoch() -> None:
    source = gm.Point(2, 39, space=gm.Space(crs=7912, epoch=2020))
    circle = source.minimum_bounding_circle()
    assert circle.center.epoch == source.epoch
    assert circle.center.crs == source.crs
    assert circle.to_geometry().epoch == source.epoch


@pytest.mark.parametrize('tolerance', [-1.0, math.inf])
def test_circle_rejects_invalid_realization_tolerance(tolerance: float) -> None:
    circle = gm.box(0, 0, 2, 2).maximum_inscribed_circle()
    with pytest.raises(gm.GeometryError):
        circle.to_geometry(tolerance=tolerance)

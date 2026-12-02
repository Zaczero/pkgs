"""Physical centroids preserve surface, source-curve and logical-member mass."""

import math

import gometry as gm
import numpy as np
import pytest


def _rectangle_moment(bounds, polar_axis):
    """Independent interior quadrature of ECEF position times surface area."""
    west, south, east, north = map(math.radians, bounds)
    nodes, weights = np.polynomial.legendre.leggauss(32)
    latitude = south + (nodes + 1.0) * (north - south) / 2.0
    sine, cosine = np.sin(latitude), np.cos(latitude)
    denominator = cosine**2 + polar_axis**2 * sine**2
    horizontal = np.sum(weights * polar_axis**2 * cosine**2 / denominator**2.5)
    vertical = np.sum(weights * polar_axis**4 * sine * cosine / denominator**2.5)
    latitude_scale = (north - south) / 2.0
    return (
        np.array([
            (math.sin(east) - math.sin(west)) * horizontal,
            (math.cos(west) - math.cos(east)) * horizontal,
            (east - west) * vertical,
        ])
        * latitude_scale
    )


def _project(moment, polar_axis):
    x, y, z = moment
    return (
        math.degrees(math.atan2(y, x)),
        math.degrees(math.atan2(z, polar_axis**2 * math.hypot(x, y))),
    )


def _assert_point(point, expected):
    assert not point.is_empty
    assert point.coordinate_axes == 'XY'
    # A nanodegree is well below a millimetre on an Earth-sized surface.
    if abs(expected[1]) != 90.0:
        longitude_error = math.remainder(point.x - expected[0], 360.0)
        assert longitude_error == pytest.approx(0.0, abs=1e-9)
    assert point.y == pytest.approx(expected[1], abs=1e-9)


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_point_mass_uses_equal_weights_on_the_selected_surface(model):
    space = gm.Space(crs='+proj=longlat +a=7 +b=6.9 +type=crs', model=model)
    points = gm.MultiPoint([(0, 0), (0, 90)], space=space)
    # ECEF source sites are (7, 0, 0) and (0, 0, 6.9). Radial projection
    # of their sum onto that ellipse has geodetic tangent 7/6.9.
    expected = (0.0, math.degrees(math.atan2(7.0, 6.9)))
    _assert_point(points.centroid(), expected)
    _assert_point(gm.GeometryArray([points]).centroid()[0], expected)
    _assert_point(points.centroid(metric=gm.Sphere(11.0)), (0.0, 45.0))


@pytest.mark.parametrize('model', ['planar', 'chart'])
def test_geographic_region_centroid_integrates_physical_surface_area(model):
    space = gm.Space(crs='+proj=longlat +a=7 +b=6.9 +type=crs', model=model)
    bounds = (10.0, 15.0, 70.0, 65.0)
    polygon = gm.Polygon([(10, 15), (70, 15), (70, 65), (10, 65)], space=space)
    expected = _project(_rectangle_moment(bounds, 6.9 / 7.0), 6.9 / 7.0)
    packed = gm.GeometryArray([polygon, polygon])
    gathered = gm.GeometryArray([None, polygon, polygon])[[2, 0, 1]]

    for point in (polygon.centroid(), packed.centroid()[0], gathered.centroid()[2]):
        _assert_point(point, expected)
        assert point.space == space
    assert gathered.centroid()[1] is None
    assert abs(expected[1] - 40.0) > 0.1


def test_selected_sphere_centroid_uses_its_own_surface_and_radial_projection():
    space = gm.Space(crs='+proj=longlat +a=7 +b=6.9 +type=crs', model='chart')
    polygon = gm.Polygon([(10, 15), (70, 15), (70, 65), (10, 65)], space=space)
    expected = _project(_rectangle_moment((10, 15, 70, 65), 1.0), 1.0)
    for point in (
        polygon.centroid(metric=gm.Sphere(11.0)),
        gm.GeometryArray([polygon]).centroid(metric=gm.Sphere(11.0))[0],
    ):
        _assert_point(point, expected)
        assert point.space == space
    assert abs(polygon.centroid().y - expected[1]) > 0.01


def test_spherical_curve_region_centroid_uses_original_minor_normal_arcs():
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model='spherical')
    polygon = gm.Polygon([(0, 0), (90, 0), (0, 60)], space=space)
    # On the unit sphere, each oriented great-circle edge contributes its
    # arc angle times its unit normal to twice the region's spatial moment.
    expected = _project([math.sqrt(3) * math.pi / 4, math.pi / 3, math.pi / 4], 1.0)
    _assert_point(polygon.centroid(), expected)
    _assert_point(gm.GeometryArray([polygon]).centroid()[0], expected)


@pytest.mark.parametrize('model', ['planar', 'chart'])
def test_parallel_curve_centroid_averages_surface_positions_by_curve_length(model):
    space = gm.Space(crs='+proj=longlat +a=7 +b=6.9 +type=crs', model=model)
    line = gm.LineString([(0, 30), (120, 30)], space=space)
    half_span = math.pi / 3
    expected_latitude = math.degrees(
        math.atan2(0.5, math.cos(math.pi / 6) * math.sin(half_span) / half_span)
    )
    expected = (60.0, expected_latitude)
    for point in (line.centroid(), gm.GeometryArray([line]).centroid()[0]):
        _assert_point(point, expected)
    assert expected_latitude > 34.0


def test_curve_centroid_preserves_lengths_occurrences_and_lower_dimension_exclusion():
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model='chart')
    equator = gm.LineString([(0, 0), (90, 0)], space=space)
    parallel = gm.LineString([(0, 60), (90, 60)], space=space)
    collection = gm.GeometryCollection([
        equator,
        equator,
        parallel,
        gm.Point(-90, -80, space=space),
    ])
    # The 60-degree parallel has half the equatorial arclength. Integrating
    # its ECEF position gives (1/4, 1/4, sqrt(3)*pi/8).
    expected = _project([2.25, 2.25, math.sqrt(3) * math.pi / 8], 1.0)
    _assert_point(collection.centroid(), expected)
    _assert_point(gm.GeometryArray([collection]).centroid()[0], expected)


def test_literal_geographic_centroid_retains_multiple_source_longitude_sheets():
    crs = '+proj=longlat +a=7 +b=7 +type=crs'
    planar = gm.Space(crs=crs, model='planar')
    chart = gm.Space(crs=crs, model='chart')
    records = [(0, 10), (380, 10), (380, 40), (0, 40)]
    literal = gm.Polygon(records, space=planar)
    periodic = gm.Polygon(records, space=chart)
    _assert_point(
        literal.centroid(), _project(_rectangle_moment((0, 10, 380, 40), 1.0), 1.0)
    )
    _assert_point(
        periodic.centroid(), _project(_rectangle_moment((0, 10, 20, 40), 1.0), 1.0)
    )
    assert literal.centroid().y > periodic.centroid().y + 40.0


@pytest.mark.parametrize('kind', ['line', 'region'])
def test_literal_centroid_keeps_extreme_parallel_travel_without_turn_enumeration(kind):
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model='planar')
    geometry = (
        gm.LineString([(0, 30), (1e308, 30)], space=space)
        if kind == 'line'
        else gm.Polygon([(0, 10), (1e308, 10), (1e308, 40), (0, 40)], space=space)
    )
    # Complete turns cancel horizontal moments while their northern mass
    # continues to accumulate; the bounded endpoint remainder cannot move the
    # radial direction observably away from the north pole at this scale.
    _assert_point(geometry.centroid(), (0.0, 90.0))
    _assert_point(gm.GeometryArray([geometry]).centroid()[0], (0.0, 90.0))


def test_region_centroid_preserves_holes_occurrences_and_highest_dimension():
    space = gm.Space(crs='+proj=longlat +a=7 +b=6.9 +type=crs', model='chart')
    first = gm.Polygon(
        [(0, 0), (40, 0), (40, 50), (0, 50)],
        holes=[[(5, 10), (5, 30), (20, 30), (20, 10)]],
        space=space,
    )
    second = gm.Polygon([(60, 10), (80, 10), (80, 30), (60, 30)], space=space)
    collection = gm.GeometryCollection([
        first,
        first,
        second,
        gm.Point(-120, -70, space=space),
        gm.LineString([(-100, -40), (-80, -20)], space=space),
    ])
    first_moment = _rectangle_moment((0, 0, 40, 50), 6.9 / 7) - _rectangle_moment(
        (5, 10, 20, 30), 6.9 / 7
    )
    expected = _project(
        2 * first_moment + _rectangle_moment((60, 10, 80, 30), 6.9 / 7), 6.9 / 7
    )
    _assert_point(collection.centroid(), expected)
    _assert_point(gm.GeometryArray([collection]).centroid()[0], expected)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('kind', ['point', 'line'])
def test_collapsed_geographic_polygons_use_their_model_support_dimension(model, kind):
    space = gm.Space(crs=4326, model=model)
    records = (
        [(50, 20)] * 4 if kind == 'point' else [(-10, 0), (10, 0), (30, 0), (-10, 0)]
    )
    polygon = gm.Polygon(records, space=space)
    expected = (50.0, 20.0) if kind == 'point' else (10.0, 0.0)
    _assert_point(polygon.centroid(), expected)
    _assert_point(gm.GeometryArray([polygon]).centroid()[0], expected)

    companion = (
        gm.LineString([(0, 0), (20, 0)], space=space)
        if kind == 'point'
        else gm.Point(-40, 10, space=space)
    )
    collection = gm.GeometryCollection([polygon, companion])
    _assert_point(collection.centroid(), (10.0, 0.0))
    _assert_point(gm.GeometryArray([collection]).centroid()[0], (10.0, 0.0))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('latitude', [0.0, 30.0], ids=['hemisphere', 'cap'])
def test_constant_latitude_full_laps_keep_areal_support(model, latitude):
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model=model)
    polygon = gm.Polygon(
        [(0, latitude), (120, latitude), (240, latitude), (360, latitude)],
        space=space,
    )
    companion = gm.LineString([(0, -30), (60, -30)], space=space)
    collection = gm.GeometryCollection([polygon, companion])
    for geometry in (polygon, collection):
        _assert_point(geometry.centroid(), (0.0, 90.0))
        _assert_point(gm.GeometryArray([geometry]).centroid()[0], (0.0, 90.0))


@pytest.mark.parametrize('model', ['planar', 'spherical'])
def test_zero_algebraic_area_does_not_lower_self_crossing_support(model):
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model=model)
    polygon = gm.Polygon(
        [(0, 0), (-20, 10), (-20, -10), (0, 0), (20, 10), (20, -10), (0, 0)],
        space=space,
    )
    # Longitude reflection cancels every latitude-weighted algebraic area,
    # while both lobes still occupy faces.
    companion = gm.LineString([(80, -10), (100, 10)], space=space)
    expected = polygon.centroid()
    collection = gm.GeometryCollection([polygon, companion])
    for point in (collection.centroid(), gm.GeometryArray([collection]).centroid()[0]):
        _assert_point(point, (expected.x, expected.y))


def test_chart_centroid_requires_admitted_region_before_measuring() -> None:
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model='chart')
    polygon = gm.Polygon(
        [(0, 0), (-20, 10), (-20, -10), (0, 0), (20, 10), (20, -10), (0, 0)],
        space=space,
    )
    assert not polygon.is_valid
    with pytest.raises(gm.InvalidGeometryError, match='single-sheet region'):
        polygon.centroid()
    with pytest.raises(gm.InvalidGeometryError, match='single-sheet region') as error:
        gm.GeometryArray([None, polygon]).centroid()
    assert error.value.__notes__ == ['while processing array element 1']

    repaired = polygon.make_valid(method='linework')
    assert repaired.is_valid
    # Explicit repair occupies the reflected lobes, whose combined moment
    # points along longitude and latitude zero. The companion must not count.
    companion = gm.LineString([(80, -10), (100, 10)], space=space)
    _assert_point(repaired.centroid(), (0.0, 0.0))
    combined = gm.GeometryCollection([repaired, companion])
    _assert_point(combined.centroid(), (0.0, 0.0))
    rows = gm.GeometryArray([None, combined]).centroid()
    assert rows[0] is None
    _assert_point(rows[1], (0.0, 0.0))


def test_chart_zero_native_shoelace_cap_contributes_area_moment() -> None:
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model='chart')
    # The raw records are collinear, but the oriented physical parallel
    # closes a simple ring and encloses the northern cap.
    cap = gm.Polygon([(0, 30), (120, 30), (240, 30), (360, 30)], space=space)
    rectangle = gm.Polygon([(10, 0), (40, 0), (40, 20), (10, 20)], space=space)
    assert cap.is_valid
    # On the unit sphere, integrating z over the cap gives pi*cos(latitude)^2.
    moment = _rectangle_moment((10, 0, 40, 20), 1.0)
    moment[2] += math.pi * math.cos(math.radians(30)) ** 2
    expected = _project(moment, 1.0)
    collection = gm.GeometryCollection([cap, rectangle])
    _assert_point(collection.centroid(), expected)
    _assert_point(gm.GeometryArray([collection]).centroid()[0], expected)


def test_zero_physical_curve_mass_does_not_merge_literal_planar_positions():
    space = gm.Space(crs=4326, model='planar')
    line = gm.LineString([(0, 90), (360, 90)], space=space)
    collection = gm.GeometryCollection([line, gm.Point(40, 20, space=space)])
    # The literal coordinate-plane curve remains one-dimensional, even though
    # its physical length and spatial moment vanish at the pole.
    _assert_point(line.centroid(), (0.0, 0.0))
    _assert_point(collection.centroid(), (0.0, 0.0))


def test_positive_area_that_rounds_to_zero_still_outranks_line_mass():
    space = gm.Space(crs='+proj=longlat +a=7 +b=7 +type=crs', model='chart')
    tiny = gm.Polygon([(0, 0), (1e-170, 0), (1e-170, 1e-170), (0, 1e-170)], space=space)
    line = gm.LineString([(80, 0), (100, 0)], space=space)
    collection = gm.GeometryCollection([tiny, line])
    assert gm.area(tiny) == 0.0
    _assert_point(collection.centroid(), (0.0, 0.0))
    _assert_point(gm.GeometryArray([collection]).centroid()[0], (0.0, 0.0))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_complement_centroid_reverses_the_excluded_region_moment(model):
    space = gm.Space(crs='+proj=longlat +a=7 +b=6.9 +type=crs', model=model)
    records = [(10, 10), (50, 10), (30, 60)]
    small = gm.Polygon(records, space=space)
    complement = gm.Polygon(list(reversed(records)), space=space)
    centroid = small.centroid()
    expected = (math.remainder(centroid.x + 180.0, 360.0), -centroid.y)
    _assert_point(complement.centroid(), expected)
    _assert_point(small.reverse().centroid(), (centroid.x, centroid.y))


def test_full_and_balanced_moments_remain_nonempty_with_native_zero_convention():
    space = gm.Space(crs=4326, model='chart')
    full = gm.Polygon.full(space=space)
    balanced = gm.MultiPoint([(0, 0), (180, 0)], space=space)
    nested = gm.GeometryCollection([
        gm.GeometryCollection([full]),
        gm.Point(40, 70, space=space),
    ])
    for geometry in (full, balanced, nested):
        _assert_point(geometry.centroid(), (0.0, 0.0))
        _assert_point(gm.GeometryArray([geometry]).centroid()[0], (0.0, 0.0))


def test_nearly_balanced_centroid_keeps_a_computed_nonzero_direction():
    space = gm.Space(crs=4326, model='chart')
    points = gm.MultiPoint([(0, 0), (180, 1e-10)], space=space)
    _assert_point(points.centroid(), (0.0, 90.0))


def test_full_centroid_convention_uses_native_zero_in_a_prime_meridian_frame():
    space = gm.Space(crs=4807, model='chart')
    _assert_point(gm.Polygon.full(space=space).centroid(), (0.0, 0.0))


def test_shared_collection_multiplicity_does_not_expand_or_overflow_mass():
    space = gm.Space(crs=4326, model='chart')
    shared = gm.GeometryCollection([
        gm.Point(0, 0, space=space),
        gm.Point(180, 0, space=space),
    ])
    # 4**64 occurrences exceed u128 while keeping the stored nesting depth
    # below the geometry collection's admission limit.
    for _ in range(64):
        shared = gm.GeometryCollection([shared, shared, shared, shared])
    collection = gm.GeometryCollection([shared, gm.Point(60, 20, space=space)])
    _assert_point(collection.centroid(), (60.0, 20.0))


def test_centroid_ignores_carried_ordinates_and_preserves_empty_missing_rows():
    space = gm.Space(crs=4326, model='chart')
    point = gm.Point(370, 20, z=1e100, m=-1e100, space=space)
    empty = gm.from_wkt('POINT EMPTY', space=space)
    rows = gm.GeometryArray([point, None, empty])[[2, 0, 1]]
    result = rows.centroid()
    assert result[0].is_empty
    _assert_point(result[1], (10.0, 20.0))
    assert result[2] is None
    assert result.space == space


def test_coordinate_editing_centroid_origin_keeps_its_coordinate_plane_mean():
    space = gm.Space(crs=4326, model='planar')
    line = gm.LineString([(0, 30), (60, 30)], space=space)
    rotated = line.rotate(180, origin='centroid')
    np.testing.assert_allclose(list(rotated.coords), [(60, 30), (0, 30)], atol=1e-12)
    assert line.centroid().y > 30.0

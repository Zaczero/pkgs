"""Randomness and CRS-aware measures on the source geometry."""

import math

import gometry as gm
import numpy as np
import pytest


def test_sample_points_accepts_fresh_entropy_and_numpy_generator() -> None:
    shape = gm.box(0, 0, 10, 10)
    assert len(shape.sample_points(3)) == 3
    assert len(shape.sample_points(3, seed=None)) == 3
    first = np.random.default_rng(197)
    second = np.random.default_rng(197)
    assert (
        shape.sample_points(12, seed=first).to_wkt()
        == shape.sample_points(12, seed=second).to_wkt()
    )
    rows = gm.GeometryArray([shape, shape])
    assert [group.to_wkt() for group in rows.sample_points(3, seed=first)] == [
        group.to_wkt() for group in rows.sample_points(3, seed=second)
    ]


def test_spherical_octant_sampling_uses_surface_measure_and_row_zero_stream() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    octant = gm.Polygon([(0, 0), (90, 0), (0, 90)], space=space)
    samples = octant.sample_points(8192, seed=127, metric=gm.Sphere(1))
    normal = np.array([
        (
            math.cos(math.radians(point.y)) * math.cos(math.radians(point.x)),
            math.cos(math.radians(point.y)) * math.sin(math.radians(point.x)),
            math.sin(math.radians(point.y)),
        )
        for point in samples
    ])
    assert np.all(normal >= -1e-14)
    np.testing.assert_allclose(normal.mean(axis=0), [0.5, 0.5, 0.5], atol=0.02)
    # This sum has standard error about 0.0017 for 8192 spherical draws.
    # A uniform gnomonic cube proposal biases it upward to about 1.547.
    assert normal.sum(axis=1).mean() == pytest.approx(1.5, abs=0.01)
    groups = gm.GeometryArray([octant, None]).sample_points(
        [8192, 0], seed=[127, 3], metric=gm.Sphere(1)
    )
    assert groups[0].to_wkt() == samples.to_wkt()
    assert groups[1] is None
    assert len(octant.sample_points(0, seed=127, metric=gm.Sphere(1))) == 0


def test_spherical_sampling_preserves_full_and_octant_member_weights() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    octant = gm.Polygon([(0, 0), (90, 0), (0, 90)], space=space)
    mixed = gm.GeometryCollection([gm.Polygon.full(space=space), octant])
    samples = mixed.sample_points(8192, seed=149, metric=gm.Sphere(1))
    in_octant = sum(0 <= point.x <= 90 and 0 <= point.y <= 90 for point in samples)
    # The Full member contributes one octant and the second member another.
    assert in_octant / len(samples) == pytest.approx(2 / 9, abs=0.02)


def test_spherical_octant_sampling_uses_oblate_density() -> None:
    flattening = 1 / 60
    crs = '+proj=longlat +a=6378137 +rf=60 +type=crs'
    space = gm.Space(crs=crs, model='spherical')
    octant = gm.Polygon([(0, 0), (90, 0), (0, 90)], space=space)
    samples = octant.sample_points(8192, seed=163)
    sine_latitudes = np.array([math.sin(math.radians(point.y)) for point in samples])
    eccentricity = math.sqrt(1 - (1 - flattening) ** 2)
    eccentricity_squared = eccentricity**2
    normalizer = (
        1 / (1 - eccentricity_squared) + math.atanh(eccentricity) / eccentricity
    ) / 2
    expected_mean = (1 / (1 - eccentricity_squared) - 1) / (
        2 * eccentricity_squared * normalizer
    )
    assert sine_latitudes.mean() == pytest.approx(expected_mean, abs=0.02)
    sphere = octant.sample_points(8192, seed=163, metric=gm.Sphere(1))
    assert sphere.to_wkt() != samples.to_wkt()


def test_geographic_area_sampling_is_uniform_on_sphere_not_chart() -> None:
    band = gm.box(
        0, 0, 20, 80, space=gm.Space(crs='+proj=longlat +R=6371000 +type=crs')
    )
    samples = band.sample_points(4096, seed=17)
    # Surface area is d(longitude) d(sin(latitude)) on a sphere.
    mean = sum(math.sin(math.radians(point.y)) for point in samples) / len(samples)
    assert mean == pytest.approx(math.sin(math.radians(80)) / 2, abs=0.025)
    chart = band.sample_points(4096, seed=17, metric='cartesian')
    chart_mean = sum(math.sin(math.radians(point.y)) for point in chart) / len(chart)
    assert chart_mean == pytest.approx(
        (1 - math.cos(math.radians(80))) / math.radians(80), abs=0.025
    )


def test_sample_points_metric_selector_matches_scalar_and_array_paths() -> None:
    space = gm.Space(crs=4326, model='planar')
    band = gm.box(0, 0, 20, 80, space=space)
    selected = band.sample_points(64, seed=17, metric='cartesian')

    rows = gm.GeometryArray([band, band], space=space)
    groups = rows.sample_points(64, seed=17, metric='cartesian')
    assert groups[0].to_wkt() == selected.to_wkt()
    assert len(groups[1]) == 64
    assert groups[1].to_wkt() != selected.to_wkt()
    repeated = rows.sample_points(64, seed=17, metric='cartesian')
    assert repeated[1].to_wkt() == groups[1].to_wkt()
    assert all(gm.covers(band, point) for point in groups[1])

    sphere = band.sample_points(32, seed=19, metric=gm.Sphere(radius=1_000_000))
    assert len(sphere) == 32
    assert all(gm.covers(band, point) for point in sphere)


def test_sample_points_sphere_selection_changes_curve_weights() -> None:
    crs = '+proj=longlat +a=6378137 +f=0.02 +type=crs'
    space = gm.Space(crs=crs, model='chart')
    meridian = gm.LineString(
        [(0, latitude) for latitude in range(0, 81, 10)],
        space=space,
    )

    sphere = meridian.sample_points(4096, seed=37, metric=gm.Sphere(radius=1_000))
    sphere_mean_latitude = sum(point.y for point in sphere) / len(sphere)
    assert sphere_mean_latitude == pytest.approx(40, abs=1)

    ellipsoid = meridian.sample_points(4096, seed=37)
    ellipsoid_mean_latitude = sum(point.y for point in ellipsoid) / len(ellipsoid)
    assert ellipsoid_mean_latitude > sphere_mean_latitude + 0.15

    groups = gm.GeometryArray([meridian], space=space).sample_points(
        4096,
        seed=37,
        metric=gm.Sphere(radius=1_000),
    )
    assert groups[0].to_wkt() == sphere.to_wkt()


def test_geographic_line_sampling_weights_physical_source_arclength() -> None:
    lines = gm.MultiLineString(
        [[(0, 0), (20, 0)], [(0, 60), (20, 60)]],
        space=gm.Space(crs='+proj=longlat +R=6371000 +type=crs'),
    )
    samples = lines.sample_points(2048, seed=37)
    fraction = sum(point.y == 0 for point in samples) / len(samples)
    assert fraction == pytest.approx(2 / 3, abs=0.04)
    chart = lines.sample_points(2048, seed=37, metric='cartesian')
    assert sum(point.y == 0 for point in chart) / len(chart) == pytest.approx(
        0.5, abs=0.04
    )


def test_planar_geographic_sampling_preserves_extreme_latitude_span() -> None:
    crs = (
        'GEOGCRS["WGS 84 tiny latitude",'
        'DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],'
        'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
        'CS[ellipsoidal,2],'
        'AXIS["Longitude",east,ORDER[1],ANGLEUNIT["degree",0.017453292519943295]],'
        'AXIS["Latitude",north,ORDER[2],ANGLEUNIT["tiny",1e-308]]]'
    )
    line = gm.LineString(
        [(170, -1e308), (-170, 1e308)], space=gm.Space(crs=crs, model='planar')
    )
    ordinary = gm.LineString([(170, -1), (-170, 1)], space=gm.Space(crs=4326))
    expected = ordinary.sample_points(8, seed=17, metric='cartesian')
    actual = line.sample_points(8, seed=17, metric='cartesian')
    np.testing.assert_allclose(
        [(point.x, point.y * 1e-308) for point in actual],
        [(point.x, point.y) for point in expected],
        rtol=1e-14,
        atol=1e-14,
    )
    packed = gm.GeometryArray([line]).sample_points(8, seed=17, metric='cartesian')
    assert packed[0].to_wkt() == actual.to_wkt()
    lines = gm.MultiLineString(
        [[(170, -1e308), (-170, 1e308)], [(150, 0), (-150, 1e308)]],
        space=line.space,
    )
    points = lines.sample_points(4096, seed=37, metric='cartesian')
    x = np.array([point.x for point in points])
    y = np.array([point.y * 1e-308 for point in points])
    # These are literal segments; neither folds across the antimeridian.
    first = (abs(x) <= 170) & np.isclose(y, -x / 170, rtol=0, atol=1e-14)
    second = (abs(x) <= 150) & np.isclose(y, (150 - x) / 300, rtol=0, atol=1e-14)
    assert np.all(first ^ second)
    # Cartesian lengths are dominated by latitude displacements in ratio 2:1.
    assert second.mean() == pytest.approx(1 / 3, abs=0.04)
    assert (second & (abs(x) < 100)).mean() == pytest.approx(2 / 9, abs=0.04)
    groups = gm.GeometryArray([lines, None]).sample_points(
        4096, seed=37, metric='cartesian'
    )
    assert groups[0].to_wkt() == points.to_wkt()
    assert groups[1] is None


def test_geographic_physical_sampling_keeps_seams_poles_and_row_streams() -> None:
    chart = gm.Space(crs=4326, model='chart')
    line = gm.LineString([(170, 80), (-170, 85)], z=[7, 9], m=[1, 8], space=chart)
    points = line.sample_points(24, seed=13)
    assert len(points) == 24
    for point in points:
        assert abs(point.x) >= 170
        assert 80 <= point.y <= 85
        unwrapped = point.x + 360 if point.x < 0 else point.x
        assert point.y == pytest.approx(80 + (unwrapped - 170) / 4, rel=0, abs=1e-12)
        assert point.space == chart
        assert point.coordinate_axes == 'XY'
    rows = gm.GeometryArray([line, None, line])
    groups = rows.sample_points([24, 0, 24], seed=[13, 99, 14])
    assert groups[0].to_wkt() == points.to_wkt()
    assert groups[1] is None
    assert groups[2].to_wkt() == line.sample_points(24, seed=14).to_wkt()

    planar = gm.Space(crs=4326, model='planar')
    literal = gm.LineString([(170, 80), (-170, 85)], space=planar)
    samples = literal.sample_points(24, seed=13)
    assert len(samples) == 24
    assert all(abs(point.x) < 170 for point in samples)
    for point in samples:
        assert point.y == pytest.approx(80 + (170 - point.x) / 68, rel=0, abs=1e-12)

    pole = gm.LineString([(0, 90), (90, 90)], space=chart)
    pole_samples = pole.sample_points(4, seed=1)
    assert len(pole_samples) == 4
    assert all(point.y == 90 and point.x in (0, 90) for point in pole_samples)

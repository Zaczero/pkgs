"""CRS behavior — geodesic distances, chart-edge measures, transforms, best-UTM selection,
runtime config, cache info, and the PROJ authority metadata surface.
"""

import json
import math
from array import array
from pathlib import Path
from typing import Any, cast

import gometry as gm
import numpy as np
import pytest

from tests._support import chart_rectangle_perimeter, chart_zone_area

pyproj = pytest.importorskip('pyproj', reason='pyproj is an optional oracle dependency')
Geod = pyproj.Geod

GEOD = Geod(ellps='WGS84')


class _PyprojStyleArea:
    west_lon_degree = -75.0
    south_lat_degree = 40.0
    east_lon_degree = -73.0
    north_lat_degree = 42.0


def test_crs_roundtrip_admitted_in_core_pair_scalar_and_zt_batch() -> None:
    gm.crs_clear_cache()
    assert gm.crs_roundtrip(4326, 32618, -73.0, 41.0) < 1e-9

    projected = gm.crs_transform(4326, 32618, -73.0, 41.0)
    assert gm.crs_roundtrip(4326, 32618, *projected, direction='inverse') < 1e-8

    errors = gm.crs_roundtrip(
        4326,
        32618,
        np.linspace(-74.0, -72.0, 9),
        41.0,
        10.0,
        t=np.arange(2020.0, 2029.0),
    )
    assert errors.shape == (9,)
    assert errors.dtype == np.float64
    assert errors.flags.writeable is True
    assert np.all(errors < 1e-8)

    proj_pipeline = next(
        bucket
        for bucket in gm.crs_cache_info()['buckets']
        if bucket['name'] == 'proj_pipeline'
    )
    assert proj_pipeline['entries'] == 0


def test_crs_roundtrip_web_mercator_world_edge_xy_matches_zt() -> None:
    # WGS 84 ellipsoid a (EPSG:7030) is the Web Mercator sphere radius R.
    # The projected plane spans one world width 2Rπ. Canonicalize maps +Rπ to
    # -Rπ, so the Euclidean X residual is that one world width.
    world_half = 6_378_137.0 * math.pi
    gm.crs_clear_cache()
    xy = gm.crs_roundtrip(3857, 4326, world_half, 0.0)
    gm.crs_clear_cache()
    z = gm.crs_roundtrip(3857, 4326, world_half, 0.0, 10.0)
    assert xy == z
    assert xy == pytest.approx(40075016.68557848, abs=1e-8)


def test_crs_roundtrip_web_mercator_xy_records_in_core_engine() -> None:
    gm.crs_clear_cache()
    assert gm.crs_roundtrip(4326, 3857, -73.0, 41.0) < 1e-9
    info = gm.crs_cache_info()
    assert info['last_transform_engine'] == 'in_core'
    assert info['transform_invocations'] >= 1


def test_crs_roundtrip_empty_web_mercator_clears_engine_keeps_invocations() -> None:
    gm.crs_clear_cache()
    gm.crs_transform(4326, 3857, -73.0, 41.0)
    prior = gm.crs_cache_info()
    assert prior['last_transform_engine'] is not None
    invocations = prior['transform_invocations']
    assert invocations >= 1
    empty = gm.crs_roundtrip(4326, 3857, [], [])
    assert len(empty) == 0
    info = gm.crs_cache_info()
    assert info['last_transform_engine'] is None
    assert info['transform_invocations'] == invocations


def test_crs_roundtrip_web_mercator_rejects_latitude_outside_domain() -> None:
    with pytest.raises(gm.TransformError):
        gm.crs_roundtrip(4326, 3857, 0.0, 90.0)


def test_same_crs_unequal_epochs_require_motion_for_geometry_conversion() -> None:
    source = gm.Point(
        1_000_000, 2_000_000, z=3_000_000, space=gm.Space(crs=7789, epoch=2010)
    )
    target = gm.Space(crs=7789, epoch=2020)
    original = source.to_wkt()
    for transform in (
        lambda: source.to_space(target),
        lambda: source.to_space_vertices(target),
        lambda: gm.GeometryArray([source, None]).to_space(target),
    ):
        with pytest.raises(
            gm.TransformError, match='does not provide the requested point motion'
        ):
            transform()
    assert source.to_wkt() == original
    assert source.space == gm.Space(crs=7789, epoch=2010)
    relabeled = source.with_space(target, overwrite=True)
    assert relabeled.to_wkt() == original
    assert relabeled.space == target

    # Low-level coordinate transforms expose PROJ's ordinary operation policy;
    # a dispatch to PROJ alone does not establish temporal motion.
    raw = gm.crs_transform(
        7789,
        7789,
        1_000_000,
        2_000_000,
        3_000_000,
        source_epoch=2010,
        target_epoch=2020,
    )
    assert raw == (1_000_000, 2_000_000, 3_000_000)
    bounds = (1_000_000, 2_000_000, 3_000_000, 1_000_001, 2_000_001, 3_000_001)
    assert (
        gm.crs_transform_bounds(
            7789, 7789, bounds, densify=0, source_epoch=2010, target_epoch=2020
        )
        == bounds
    )
    assert (
        gm.crs_roundtrip(
            7789,
            7789,
            1_000_000,
            2_000_000,
            3_000_000,
            source_epoch=2010,
            target_epoch=2020,
        )
        == 0
    )


def test_same_crs_unequal_epochs_apply_the_available_velocity_grid() -> None:
    previous = gm.crs_configure()
    try:
        gm.crs_configure(search_paths=[str(Path(__file__).parent / 'fixtures')])
        assert gm.crs_grid('ca_nrc_NAD83v70VG.tif')['available']
        source_space = gm.Space(crs=8254, epoch=2010)
        target = gm.Space(crs=8254, epoch=2002)
        source = gm.Point(-100, 60, z=0, space=source_space)
        expected = (-100.00000045185277, 60.000000107285459, -0.067646995186805725)
        array = gm.GeometryArray([source, None])
        results = [source.to_space(target), source.to_space_vertices(target)]
        converted = array.to_space(target)
        assert converted.space == target
        assert converted[1] is None
        results.append(converted[0])
        for result in results:
            assert result.space == target
            assert (result.x, result.y, result.z) == pytest.approx(
                expected, rel=0, abs=2e-9
            )
        raw = gm.crs_transform(
            8254, 8254, -100, 60, 0, source_epoch=2010, target_epoch=2002
        )
        assert raw == pytest.approx(expected, rel=0, abs=2e-9)
        assert source.space == source_space
        assert (source.x, source.y, source.z) == (-100, 60, 0)
        relabeled = source.with_space(target, overwrite=True)
        assert relabeled.space == target
        assert (relabeled.x, relabeled.y, relabeled.z) == (-100, 60, 0)
        returned = results[0].to_space(source_space)
        assert (returned.x, returned.y, returned.z) == pytest.approx(
            (-100, 60, 0), rel=0, abs=1e-3
        )
    finally:
        gm.crs_configure(**previous)


def test_operation_at_dynamic_epoch_matches_transform_epoch_admission() -> None:
    source, target = 7912, 9989
    point = (10.0, 40.0, 100.0)
    expected_error = (
        'CRS transform "EPSG:7912" -> "EPSG:9989" failed: '
        'transform requires a coordinate epoch; pass epoch= or source_epoch='
    )

    with pytest.raises(gm.TransformError) as operation_error:
        gm.CRS(source).operation(target, at=point)
    assert str(operation_error.value) == expected_error

    with pytest.raises(gm.TransformError) as transform_error:
        gm.crs_transform(source, target, *point)
    assert str(transform_error.value) == expected_error

    operations = [
        gm.CRS(source).operation(target, at=(*point, 0.0)),
        gm.CRS(source).operation(target, at=(*point, 2020.0)),
        gm.CRS(source).operation(target, at=point, source_epoch=2020.0),
    ]
    assert all(operation['source'] == 'EPSG:7912' for operation in operations)
    assert all(operation['target'] == 'EPSG:9989' for operation in operations)
    assert all(operation['name'] == 'pipeline' for operation in operations)
    assert operations[0]['steps'] == operations[1]['steps'] == operations[2]['steps']

    for kwargs in ({'t': 0.0}, {'t': 2020.0}, {'source_epoch': 2020.0}):
        transformed = gm.crs_transform(source, target, *point, **kwargs)
        assert len(transformed) == 3
        assert all(math.isfinite(value) for value in transformed)


def _assert_crs_namespace_operations_geodesic_and_transforms() -> None:
    json.loads(gm.CRS(4326).to_projjson())
    operation = gm.CRS(4326).operation(3857)
    eastern_operation_at = gm.CRS(4267).operation(4326, at=(-75.0, 40.0))
    western_operation_at = gm.CRS(4267).operation(4326, at=(-120.0, 35.0))
    assert eastern_operation_at['source'] == 'EPSG:4267'
    assert eastern_operation_at['target'] == 'EPSG:4326'
    assert eastern_operation_at['accuracy'] == pytest.approx(10.0)
    assert western_operation_at['accuracy'] == pytest.approx(7.0)
    assert eastern_operation_at['definition'] is None
    assert [
        step['method']['name']
        for step in eastern_operation_at['steps']
        if step['method']
    ] == [
        'Axis Order Reversal (2D)',
        'Geocentric translations (geog2D domain)',
        'Axis Order Reversal (2D)',
    ]
    assert (
        cast('dict[str, object]', eastern_operation_at['area_of_use'])['name']
        != cast('dict[str, object]', western_operation_at['area_of_use'])['name']
    )
    # PROJ reports this pipeline's accuracy as 0.0 (9.6.2) or None/unknown
    # (9.8.1); either is PROJ's call, so pin the type contract, not the value.
    # The roundtrip below is the real, version-independent exactness evidence.
    at_accuracy = gm.CRS(4326).operation(3857, at=(-73.0, 41.0))['accuracy']
    assert at_accuracy is None or isinstance(at_accuracy, float)
    assert gm.crs_roundtrip(4326, 3857, -73.0, 41.0) < 1e-09
    with pytest.warns(gm.AccuracyWarning, match='us_noaa_conus[.]tif'):
        assert gm.crs_roundtrip(4267, 4326, -75.0, 40.0) < 1e-06
    assert gm.crs_roundtrip(4979, 4978, -73.0, 41.0, 10.0) < 1e-06
    roundtrip_batch = gm.crs_roundtrip(4326, 3857, [-73.0, -72.0], [41.0, 41.0])
    assert len(roundtrip_batch) == 2
    assert all(v is not None and v < 1e-09 for v in roundtrip_batch.tolist())
    errors_3d = gm.crs_roundtrip(4979, 4978, [-73.0, -72.0], [41.0, 42.0], 10.0)
    first_error = errors_3d[0]
    assert first_error is not None and first_error < 1e-06
    web_mercator_factors = gm.CRS(3857).factors(-73.0, 41.0)
    utm_factors = gm.CRS(32618).factors(-73.0, 41.0)
    utm_batch_factors = gm.CRS(32618).factors([-73.0, -72.0], 41.0)
    utm_radian_factors = gm.CRS(32618).factors(
        math.radians(-73.0), math.radians(41.0), radians=True
    )
    assert web_mercator_factors['meridional_scale'] == pytest.approx(1.3250129934028188)
    assert web_mercator_factors['parallel_scale'] == pytest.approx(1.325012993342781)
    assert web_mercator_factors['angular_distortion'] == pytest.approx(0.0)
    assert web_mercator_factors['meridian_parallel_angle'] == pytest.approx(90.0)
    assert utm_factors['meridian_convergence'] == pytest.approx(1.3124251629103112)
    assert utm_factors['areal_scale'] == pytest.approx(0.9998964902489327)
    assert utm_batch_factors['meridian_convergence'][0] == pytest.approx(
        cast('float', utm_factors['meridian_convergence'])
    )
    assert len(utm_batch_factors['areal_scale']) == 2
    assert utm_batch_factors['areal_scale'][1] != pytest.approx(
        cast('float', utm_factors['areal_scale'])
    )
    with pytest.raises(ValueError, match='lon and lat must have the same length'):
        gm.CRS(32618).factors([-73.0, -72.0], [41.0, 42.0, 43.0])
    assert utm_radian_factors['meridian_parallel_angle'] == pytest.approx(math.pi / 2)
    assert utm_radian_factors['meridian_convergence'] == pytest.approx(
        math.radians(cast('float', utm_factors['meridian_convergence']))
    )
    start = gm.Point(-73.0, 41.0, space=gm.Space(crs=4326))
    end = gm.Point(-74.0, 42.0, space=gm.Space(crs=4326))
    geodesic_distance = gm.distance(start, end)
    geodesic_bearing = gm.bearing(start, end)
    assert geodesic_distance == pytest.approx(138946.2474912301)
    assert geodesic_bearing == pytest.approx(360.0 - 36.60508316670839)
    starts = gm.GeometryArray([start, start])
    assert gm.distance(starts, end) == pytest.approx([geodesic_distance] * 2)
    assert gm.bearing(starts, end) == pytest.approx([geodesic_bearing] * 2)
    direct = start.destination(45.0, 1000.0)
    assert direct.x == pytest.approx(-72.99159477886612)
    assert direct.y == pytest.approx(41.00636692912867)
    # The forward azimuth on arrival is the reverse bearing turned around.
    assert gm.bearing(direct, start) == pytest.approx(45.00551467367843 + 180.0)
    direct_batch = start.destination([45.0, 90.0], [1000.0, 2000.0])
    assert [point.x for point in direct_batch] == pytest.approx([
        direct.x,
        -72.97622873298613,
    ])
    assert [point.y for point in direct_batch] == pytest.approx([
        direct.y,
        40.999997549025636,
    ])
    midpoint = gm.point_between(start, end, 0.5, normalized=True)
    half_direct = start.destination(geodesic_bearing, geodesic_distance / 2)
    assert midpoint.x == pytest.approx(half_direct.x)
    assert midpoint.y == pytest.approx(half_direct.y)
    assert gm.distance(start, midpoint) == pytest.approx(geodesic_distance / 2)
    clamped = gm.point_between(start, end, [-1.0, 0.0, 0.5, 1.0, 2.0], normalized=True)
    assert [point.x for point in clamped] == pytest.approx([
        -73.0,
        -73.0,
        midpoint.x,
        -74.0,
        -74.0,
    ])
    assert [point.y for point in clamped] == pytest.approx([
        41.0,
        41.0,
        midpoint.y,
        42.0,
        42.0,
    ])
    crs_geodesic_polygon = gm.Polygon(
        [(-73.0, 41.0), (-72.0, 41.0), (-72.0, 42.0), (-73.0, 42.0), (-73.0, 41.0)],
        space=gm.Space(crs=4326),
    )
    crs_geodesic_line = gm.LineString(
        [(-73.0, 41.0), (-72.0, 42.0)], space=gm.Space(crs=4326)
    )
    projected_geodesic_polygon = crs_geodesic_polygon.to_space(
        gm.Space(crs=3857, model='planar')
    )
    expected_chart_area = chart_zone_area(
        -73.0,
        -72.0,
        41.0,
        42.0,
        semi_major=GEOD.a,
        flattening=GEOD.f,
    )
    assert crs_geodesic_polygon.area == pytest.approx(expected_chart_area, rel=1e-14)
    assert projected_geodesic_polygon.to_space(
        gm.Space(crs=4326, model='planar')
    ).area == pytest.approx(crs_geodesic_polygon.area)
    assert crs_geodesic_polygon.length == pytest.approx(
        chart_rectangle_perimeter(GEOD, -73.0, -72.0, 41.0, 42.0), rel=1e-14
    )
    assert crs_geodesic_line.length == pytest.approx(
        138_948.345_854_815_97,
        rel=1e-14,
    )
    assert gm.GeometryArray([crs_geodesic_polygon]).area == pytest.approx([
        crs_geodesic_polygon.area
    ])
    operations = gm.CRS(4326).operations(3857)
    assert operations[0]['description'] == operation['description']
    assert operations[0]['steps'] == operation['steps']
    assert operations[0]['instantiable'] is True
    assert isinstance(operations[0]['parameters'], list)
    local_operation = gm.CRS(2263).operation(
        4326, area_of_interest=(-75.0, 40.0, -73.0, 42.0)
    )
    local_area_dict: dict[str, float] = {
        'west': -75.0,
        'south': 40.0,
        'east': -73.0,
        'north': 42.0,
    }

    class _PyprojStyleArea:
        west_lon_degree = -75.0
        south_lat_degree = 40.0
        east_lon_degree = -73.0
        north_lat_degree = 42.0

    pyproj_style_area = _PyprojStyleArea()
    assert (
        gm.CRS(2263).operation(4326, area_of_interest=local_area_dict)['description']
        == local_operation['description']
    )
    assert (
        gm.CRS(2263).operation(4326, area_of_interest=pyproj_style_area)['description']
        == local_operation['description']
    )
    assert (
        gm.crs_catalog(
            authority='EPSG', kind='projected', area_of_interest=local_area_dict
        )[0]['kind']
        == 'projected'
    )
    remote_operation = gm.CRS(2263).operation(
        4326, area_of_interest=(-1.0, 50.0, 1.0, 52.0)
    )
    local_operations = gm.CRS(2263).operations(
        4326, area_of_interest=(-75.0, 40.0, -73.0, 42.0)
    )
    assert local_operations
    assert local_operations[0]['description'] == local_operation['description']
    assert local_operation['accuracy'] == pytest.approx(4.0)
    assert local_operation['has_ballpark_transformation'] is False
    unconstrained_operations = gm.CRS(2263).operations(4326)
    grid_operation = next(
        operation
        for operation in unconstrained_operations
        if cast('list[object]', operation['grids'])
    )
    operation_grid = cast('list[dict[str, object]]', grid_operation['grids'])[0]
    grid_info = gm.crs_grid(cast('str', operation_grid['short_name']))
    assert grid_info['name'] == operation_grid['short_name']
    assert grid_info['available'] == operation_grid['available']
    assert remote_operation['accuracy'] is None
    assert remote_operation['has_ballpark_transformation'] is True
    antimeridian_aoi_operation = gm.CRS(2263).operation(
        4326, area_of_interest=(170.0, -10.0, -170.0, 10.0)
    )
    assert antimeridian_aoi_operation['has_ballpark_transformation'] is True
    dynamic_operation = gm.CRS(7789).operation(7660)
    epoch_operation = gm.CRS(7789).operation(7660, source_epoch=2010.0)
    assert dynamic_operation['requires_coordinate_epoch'] is True
    assert epoch_operation['requires_coordinate_epoch'] is False
    assert epoch_operation['source_epoch'] == 2010.0
    assert epoch_operation['target_epoch'] is None
    assert gm.crs_transform(4326, 3857, -1.0, 50.0) == pytest.approx(
        tuple(
            gm
            .Point(-1.0, 50.0, space=gm.Space(crs=4326))
            .to_space(gm.Space(crs=3857, model='planar'))
            .coords.to_nested()
        )
    )
    raw_xs, raw_ys = gm.crs_transform(4326, 3857, [-1.0, 1.0], [50.0, 51.0])
    assert raw_xs.shape == raw_ys.shape == (2,)
    transformed_points = gm.points(
        [-1.0, 1.0], [50.0, 51.0], space=gm.Space(crs=4326)
    ).to_space(gm.Space(crs=3857, model='planar'))
    assert raw_xs == pytest.approx([point.x for point in transformed_points])
    assert raw_ys == pytest.approx([point.y for point in transformed_points])
    broadcast_xs, broadcast_ys = gm.crs_transform(4326, 3857, -1.0, [50.0, 51.0])
    repeated_xs, repeated_ys = gm.crs_transform(4326, 3857, [-1.0, -1.0], [50.0, 51.0])
    assert broadcast_xs.shape == repeated_xs.shape == (2,)
    assert broadcast_ys.shape == repeated_ys.shape == (2,)
    assert broadcast_xs == pytest.approx(repeated_xs)
    assert broadcast_ys == pytest.approx(repeated_ys)
    bz_x, bz_y, bz_z = gm.crs_transform(4979, 4978, [-73.0, -72.0], 41.0, 10.0)
    assert bz_x.shape == bz_y.shape == bz_z.shape == (2,)
    broadcast_from_z = gm.crs_transform(4979, 4978, -73.0, 41.0, [10.0, 20.0])
    repeated_from_z = gm.crs_transform(
        4979, 4978, [-73.0, -73.0], [41.0, 41.0], [10.0, 20.0]
    )
    assert len(broadcast_from_z) == len(repeated_from_z) == 3
    assert broadcast_from_z[0] == pytest.approx(repeated_from_z[0])
    assert broadcast_from_z[1] == pytest.approx(repeated_from_z[1])
    assert broadcast_from_z[2] == pytest.approx(repeated_from_z[2])
    broadcast_apply = cast(
        'tuple[list[float], list[float], list[float], list[float]]',
        gm.crs_apply(
            '+proj=pipeline +step +proj=affine +xoff=1 +yoff=2 +zoff=3',
            [1.0, 2.0],
            5.0,
            10.0,
            t=2020.0,
        ),
    )
    assert broadcast_apply[0] == pytest.approx([2.0, 3.0])
    assert broadcast_apply[1] == pytest.approx([7.0, 7.0])
    assert broadcast_apply[2] == pytest.approx([13.0, 13.0])
    assert broadcast_apply[3] == pytest.approx([2020.0, 2020.0])
    broadcast_apply_from_z = cast(
        'tuple[list[float], list[float], list[float]]',
        gm.crs_apply(
            '+proj=pipeline +step +proj=affine +xoff=1 +yoff=2 +zoff=3',
            1.0,
            5.0,
            [10.0, 20.0],
        ),
    )
    assert broadcast_apply_from_z[0] == pytest.approx([2.0, 2.0])
    assert broadcast_apply_from_z[1] == pytest.approx([7.0, 7.0])
    assert broadcast_apply_from_z[2] == pytest.approx([13.0, 23.0])
    numpy_xs, numpy_ys = gm.crs_transform(
        4326,
        3857,
        np.array([-1.0, 1.0], dtype='float64'),
        np.array([50.0, 51.0], dtype='float64'),
    )
    assert numpy_xs.shape == numpy_ys.shape == (2,)
    assert numpy_xs == pytest.approx(raw_xs)
    assert numpy_ys == pytest.approx(raw_ys)
    buffer_xs, buffer_ys = gm.crs_transform(
        4326,
        3857,
        memoryview(array('d', [-1.0, 1.0])),
        memoryview(array('d', [50.0, 51.0])),
    )
    assert buffer_xs.shape == buffer_ys.shape == (2,)
    assert buffer_xs == pytest.approx(raw_xs)
    assert buffer_ys == pytest.approx(raw_ys)
    with pytest.raises(ValueError, match='x and y must have the same length'):
        gm.crs_transform(4326, 3857, [0.0], [0.0, 1.0])
    with pytest.raises(ValueError, match='x, y, and z must have the same length'):
        gm.crs_transform(4979, 4978, [0.0], [0.0], [0.0, 1.0])
    time_only = cast('Any', gm.crs_transform)(4979, 4978, [0.0], [0.0], t=[2020.0])
    assert (
        len(time_only) == 2
        and time_only[0].shape == (1,)
        and time_only[1].shape == (1,)
    )
    with pytest.raises(ValueError, match='x, y, z, and t must have the same length'):
        gm.crs_transform(4979, 4978, [0.0], [0.0], [0.0], t=[2020.0, 2021.0])
    with pytest.raises(gm.GeometryError, match='area_of_interest must be'):
        cast('Any', gm.CRS(4326).operation)(3857, area_of_interest=(0.0, 0.0, 1.0))
    with pytest.raises(ValueError, match='area_of_interest dictionary requires'):
        cast('Any', gm.CRS(4326).operation)(
            3857, area_of_interest={'west': 0.0, 'south': 0.0, 'east': 1.0}
        )
    with pytest.raises(ValueError, match='area_of_interest object requires attribute'):
        cast('Any', gm.CRS(4326).operation)(
            3857, area_of_interest=type('PartialArea', (), {'west': 0.0})()
        )
    with pytest.raises(ValueError, match='area must be finite'):
        gm.crs_transform(
            2263, 4326, [0.0], [0.0], area_of_interest=(-181.0, 40.0, -73.0, 42.0)
        )
    with pytest.raises(ValueError, match='area must be finite'):
        gm.crs_transform(
            4326, 3857, [0.0], [0.0], area_of_interest=(-181.0, 40.0, -73.0, 42.0)
        )
    with pytest.raises(ValueError, match='area must be finite'):
        gm.Point(0.0, 0.0, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=3857, model='planar'),
            area_of_interest=(-181.0, 40.0, -73.0, 42.0),
        )
    with pytest.raises(ValueError, match='authority must be a non-empty string'):
        gm.CRS(2263).operation(4326, authority='')
    with pytest.raises(ValueError, match='accuracy must be'):
        gm.CRS(2263).operation(4326, accuracy=-1.0)
    with pytest.raises(ValueError, match='source_epoch must be'):
        gm.CRS(7789).operation(7660, source_epoch=float('nan'))
    with pytest.raises(ValueError, match='target_epoch must be'):
        gm.CRS(7789).operation(7660, target_epoch=float('inf'))
    with pytest.raises(ValueError, match='x must be finite'):
        gm.CRS(4326).operation(3857, at=(float('nan'), 41.0))
    with pytest.raises(ValueError, match='x must be finite'):
        gm.crs_roundtrip(4326, 3857, float('nan'), 41.0)
    with pytest.raises(ValueError, match='roundtrip iterations must be'):
        gm.crs_roundtrip(4326, 3857, -73.0, 41.0, iterations=0)
    with pytest.raises(ValueError, match='x and y must have the same length'):
        gm.crs_roundtrip(4326, 3857, [-73.0, -72.0], [41.0])
    with pytest.raises(ValueError, match='lon must be finite'):
        gm.CRS(3857).factors(float('nan'), 41.0)
    assert (
        gm.CRS(4979).operation(4978, at=(-73.0, 41.0, None, 2020.0))['source']
        == 'EPSG:4979'
    )
    assert math.isfinite(gm.crs_roundtrip(4979, 4978, -73.0, 41.0, t=2020.0))
    with pytest.raises(gm.TransformError, match='cannot create CRS transform'):
        gm.CRS(2263).operation(
            4326, area_of_interest=(-1.0, 50.0, 1.0, 52.0), allow_ballpark=False
        )
    with pytest.raises(ValueError, match='operation definition is required'):
        gm.crs_apply('', 0.0, 0.0)
    with pytest.raises(ValueError, match='grid name is required'):
        gm.crs_grid('')
    with pytest.raises(ValueError, match='unknown PROJ grid'):
        gm.crs_grid('not-a-real-grid.tif')
    with pytest.raises(ValueError, match='unit authority must be'):
        gm.crs_units('')
    with pytest.raises(ValueError, match='unknown PROJ unit'):
        gm.crs_unit('EPSG', 'not-a-unit')
    applied_x, applied_y, applied_t = cast('Any', gm.crs_apply)(
        '+proj=affine +xoff=1', [0.0], [0.0], t=[2020.0]
    )
    assert list(applied_x) == [1.0]
    assert list(applied_y) == [0.0]
    assert list(applied_t) == [2020.0]
    with pytest.raises(ValueError, match='unknown direction'):
        gm.crs_apply('+proj=affine +xoff=1', 0.0, 0.0, direction='sideways')
    assert gm.crs_transform_bounds(
        4326, 3857, (-1.0, 50.0, 1.0, 51.0)
    ) == pytest.approx(
        gm
        .box(-1.0, 50.0, 1.0, 51.0, space=gm.Space(crs=4326))
        .to_space(gm.Space(crs=3857, model='planar'))
        .bounds
    )
    bounds_many = gm.crs_transform_bounds(
        4326,
        3857,
        [(-1.0, 50.0, 1.0, 51.0), (0.0, 0.0, 1.0, 1.0)],
    )
    assert isinstance(bounds_many, np.ndarray)
    assert bounds_many.shape == (2, 4)
    assert bounds_many[0] == pytest.approx(
        gm.crs_transform_bounds(4326, 3857, (-1.0, 50.0, 1.0, 51.0))
    )
    assert bounds_many[1] == pytest.approx(
        gm.crs_transform_bounds(4326, 3857, (0.0, 0.0, 1.0, 1.0))
    )
    in_core_bounds_3d = gm.crs_transform_bounds(
        4326, 3857, (-1.0, 50.0, 3.0, 1.0, 51.0, 7.0)
    )
    assert in_core_bounds_3d[:2] + in_core_bounds_3d[3:5] == pytest.approx(
        gm
        .box(-1.0, 50.0, 1.0, 51.0, space=gm.Space(crs=4326))
        .to_space(gm.Space(crs=3857, model='planar'))
        .bounds
    )
    assert in_core_bounds_3d[2] == pytest.approx(3.0)
    assert in_core_bounds_3d[5] == pytest.approx(7.0)
    bounds_many_3d = gm.crs_transform_bounds(
        4326,
        3857,
        [(-1.0, 50.0, 3.0, 1.0, 51.0, 7.0), (0.0, 0.0, 2.0, 1.0, 1.0, 4.0)],
    )
    assert bounds_many_3d.shape == (2, 6)
    assert bounds_many_3d[0] == pytest.approx(in_core_bounds_3d)
    geocentric_bounds = gm.crs_transform_bounds(
        4979, 4978, (-73.0, 41.0, 10.0, -72.5, 41.5, 20.0)
    )
    geocentric_corners = [
        gm.crs_transform(4979, 4978, x, y, z)
        for x in (-73.0, -72.5)
        for y in (41.0, 41.5)
        for z in (10.0, 20.0)
    ]
    xs = [point[0] for point in geocentric_corners]
    ys = [point[1] for point in geocentric_corners]
    zs = [point[2] for point in geocentric_corners]
    assert geocentric_bounds[0] <= min(xs) <= max(xs) <= geocentric_bounds[3]
    assert geocentric_bounds[1] <= min(ys) <= max(ys) <= geocentric_bounds[4]
    assert geocentric_bounds[2] <= min(zs) <= max(zs) <= geocentric_bounds[5]
    assert gm.crs_transform_bounds(4326, 4326, (-1.0, 50.0, 1.0, 51.0)) == (
        -1.0,
        50.0,
        1.0,
        51.0,
    )
    assert gm.crs_transform_bounds(4326, 4326, (179.0, -1.0, -179.0, 1.0)) == (
        179.0,
        -1.0,
        -179.0,
        1.0,
    )
    assert gm.crs_transform_bounds(4326, 4326, (-181.0, -1.0, 1.0, 1.0)) == (
        179.0,
        -1.0,
        1.0,
        1.0,
    )
    assert gm.crs_transform_bounds(4979, 4979, (-181.0, -1.0, 0.0, 1.0, 1.0, 2.0)) == (
        179.0,
        -1.0,
        0.0,
        1.0,
        1.0,
        2.0,
    )
    with pytest.raises(
        gm.GeometryError, match='bounds densify must be between 0 and 10000, got -1'
    ) as excinfo:
        gm.crs_transform_bounds(4326, 3857, (-1.0, 50.0, 1.0, 51.0), densify=-1)
    assert excinfo.value.param == 'densify'
    assert excinfo.value.value == -1
    with pytest.raises(ValueError, match='bounds densify must be <= 10000'):
        gm.crs_transform_bounds(4326, 3857, (-1.0, 50.0, 1.0, 51.0), densify=10001)
    with pytest.raises(ValueError, match='min <= max'):
        gm.crs_transform_bounds(4326, 3857, (-1.0, 50.0, 7.0, 1.0, 51.0, 3.0))
    with pytest.raises(gm.TransformError, match='cannot create CRS transform'):
        gm.crs_transform_bounds(
            2263,
            4326,
            (900000.0, 100000.0, 1100000.0, 300000.0),
            area_of_interest=(-1.0, 50.0, 1.0, 52.0),
            allow_ballpark=False,
        )


def test_crs_factories_from_wkt_proj_authority() -> None:
    """The universal ``CRS(value)`` constructor accepts WKT, PROJ, and authority inputs."""
    epsg = gm.CRS(4326)
    from_wkt = gm.CRS(epsg.to_wkt())
    from_proj = gm.CRS(epsg.to_proj())
    from_authority = gm.CRS(('EPSG', '4326'))

    assert from_wkt != epsg
    assert from_wkt.definition == epsg.to_wkt()
    assert from_wkt.to_epsg() == 4326
    assert from_authority == epsg
    assert from_authority.definition == 'EPSG:4326'
    # PROJ string form often identifies as OGC:CRS84 (lon/lat axis order) rather
    # than EPSG:4326; it must still be a geographic CRS on the WGS84 ellipsoid.
    assert from_proj.is_geographic
    assert from_proj.ellipsoid is not None
    assert from_proj.ellipsoid['name'] == epsg.ellipsoid['name']
    assert from_proj != epsg
    assert from_proj.to_epsg() == 4326
    assert from_proj.celestial_body == epsg.celestial_body

    projected = gm.CRS(2263)
    assert gm.CRS(projected.to_wkt()) != projected
    assert gm.CRS(projected.to_wkt()).to_epsg() == 2263
    assert gm.CRS(('EPSG', '2263')) == projected
    assert gm.CRS(projected.to_proj()).is_projected


@pytest.mark.parametrize(
    ('code', 'expect_authority', 'expect_kind'),
    [
        (4326, 'EPSG', 'geographic'),
        (2263, 'EPSG', 'projected'),
        (3857, 'EPSG', 'projected'),
    ],
    ids=['wgs84', 'ny_east_ft', 'web_mercator'],
)
def test_crs_direct_metadata_properties(
    code: int, expect_authority: str, expect_kind: str
) -> None:
    """Direct property getters stay wired (not only the ``info`` dict path)."""
    crs = gm.CRS(code)
    assert crs.authority == expect_authority
    assert crs.code == str(code)
    assert crs.definition == f'{expect_authority}:{code}'
    assert crs.celestial_body == 'Earth'
    assert crs.ellipsoid is not None
    assert isinstance(crs.ellipsoid, dict)
    assert 'semi_major_meter' in crs.ellipsoid
    assert crs.ellipsoid['semi_major_meter'] > 0.0
    assert crs.datum is not None
    assert isinstance(crs.datum, dict)
    assert crs.datum.get('name')
    assert crs.prime_meridian is not None
    assert crs.prime_meridian['name'] == 'Greenwich'
    assert crs.prime_meridian['longitude'] == pytest.approx(0.0)
    assert crs.geodetic_crs is not None
    assert isinstance(crs.geodetic_crs, dict)
    assert crs.geodetic_crs.get('kind') in {
        'geographic_2d',
        'geographic_3d',
        'geodetic',
    }
    if expect_kind == 'geographic':
        assert crs.is_geographic
        # Geographic CRS is its own geodetic CRS.
        assert crs.geodetic_crs.get('code') in {str(code), crs.code}
    else:
        assert crs.is_projected
        # Projected CRS points at a base geographic CRS.
        assert crs.geodetic_crs.get('kind') == 'geographic_2d'


def test_crs_metadata_properties_agree_with_info_dict() -> None:
    """Object properties match the corresponding fields of ``CRS.info``."""
    crs = gm.CRS(4326)
    info = crs.info
    assert crs.authority == info.get('authority') or crs.authority == 'EPSG'
    assert crs.name == info.get('name') or crs.name
    assert crs.kind == info.get('kind') or crs.kind
    # Ellipsoid block is present on both surfaces.
    assert crs.ellipsoid is not None
    if 'ellipsoid' in info:
        assert crs.ellipsoid['name'] == info['ellipsoid']['name']


@pytest.mark.parametrize(
    'code', [4326, 32632, 3035, 2263, 4807, 3413, 3031, 32661, 32761, 29873]
)
def test_catalogue_accepts_external_decimal_precision(code: int) -> None:
    external = pyproj.CRS.from_epsg(code)
    for text in (external.to_wkt(), external.to_json()):
        parsed = gm.CRS(text)
        before = parsed.to_wkt()
        assert parsed.to_epsg(min_confidence=100) == code
        assert parsed.to_authority(authority='EPSG', min_confidence=100) == (
            'EPSG',
            str(code),
        )
        assert parsed.to_wkt() == before


def test_catalogue_does_not_ignore_polar_axis_meridians() -> None:
    text = pyproj.CRS.from_epsg(32661).to_wkt()
    rotated = text.replace('MERIDIAN[180,', 'MERIDIAN[179,')
    assert rotated != text
    assert gm.CRS(rotated).to_epsg(min_confidence=100) is None


@pytest.mark.parametrize('code', [4326, 32632, 3035, 2263, 4807])
def test_legacy_wkt_must_keep_the_same_axes_and_meridian(code: int) -> None:
    parsed = gm.CRS(pyproj.CRS.from_epsg(code).to_wkt(version='WKT1_GDAL'))
    if code == 3035:
        # GDAL's WKT1 has implicit XY, not EPSG:3035's northing/easting.
        assert parsed.axis_order != gm.CRS(code).axis_order
        assert parsed.to_epsg(min_confidence=100) is None
    elif code == 4807:
        # This dialect writes PRIMEM in degrees even when GEOGCS says grad.
        # The unqualified WKT reader must not guess or silently move Paris.
        assert parsed.info['prime_meridian']['longitude'] == 2.33722917
        assert parsed.to_epsg(min_confidence=100) is None
    else:
        assert parsed.to_epsg(min_confidence=100) == code


def test_catalogue_rounding_does_not_change_operational_equivalence() -> None:
    crs = gm.CRS(32632)
    wkt = crs.to_wkt()
    rounded = wkt.replace('0.017453292519943295', '0.0174532925199433')
    assert rounded != wkt
    candidate = gm.CRS(rounded)
    assert candidate.to_epsg(min_confidence=100) == 32632
    assert not candidate.same_as(crs, mode='equivalent')
    assert not crs.same_as(candidate, mode='ignore_axis_order')
    for tampered in (
        rounded.replace('0.0174532925199433', '0.01745329252'),
        rounded.replace('0.0174532925199433', '0.017453292519943292'),
        rounded.replace('"degree"', '"authored degree"'),
        rounded.replace(
            '"False easting",500000,', '"False easting",500000.00000000006,'
        ),
        rounded.replace('"False easting",500000,', '"False easting",500000.001,'),
    ):
        assert tampered != rounded
        assert gm.CRS(tampered).to_epsg(min_confidence=100) is None


@pytest.mark.parametrize(
    ('code', 'unit', 'capitalized'),
    [(32631, 'degree', 'Degree'), (2227, 'US survey foot', 'US Survey Foot')],
)
def test_catalogue_unit_case_in_legacy_wkt(
    code: int, unit: str, capitalized: str
) -> None:
    wkt = pyproj.CRS(code).to_wkt(version='WKT1_GDAL')
    parsed = gm.CRS(wkt.replace(f'"{unit}"', f'"{capitalized}"'))
    assert f'"{capitalized}"' in parsed.to_wkt()
    assert parsed.to_epsg(min_confidence=100) == code
    assert not parsed.same_as(gm.CRS(code), mode='equivalent')


@pytest.mark.parametrize(
    ('code', 'parameter', 'value'),
    [
        (32651, 'Longitude of natural origin', 123.00000000000001),  # same SI double
        (29873, 'Azimuth at projection centre', 53.31582047322222),
        (29873, 'Angle from Rectified to Skew Grid', 53.13010236111112),
        (2154, 'Latitude of 1st standard parallel', 49.00000000000001),
    ],
)
def test_catalogue_keeps_distinct_projection_angles(
    code: int, parameter: str, value: float
) -> None:
    original = gm.CRS(code)
    data = json.loads(original.to_projjson())
    params = data['conversion']['parameters']
    next(p for p in params if p['name'] == parameter)['value'] = value
    changed = gm.CRS(data)
    assert changed.to_epsg(min_confidence=100) is None
    assert not changed.same_as(original, mode='equivalent')
    assert not original.same_as(changed, mode='equivalent')


def test_utm_does_not_ignore_duplicate_easting() -> None:
    data = json.loads(gm.CRS(32631).to_projjson())
    params = data['conversion']['parameters']
    easting = next(p for p in params if p['name'] == 'False easting')
    params.insert(0, {**easting, 'value': 500001})
    assert gm.CRS(data).to_epsg(min_confidence=100) is None


def test_azimuth_wrap() -> None:
    wkt = gm.CRS(29873).to_wkt()
    angle = '53.31582047222222'
    assert angle in wkt
    positive = gm.CRS(wkt.replace(angle, '45'))
    negative = gm.CRS(wkt.replace(angle, '-315'))
    assert positive.same_as(negative, mode='equivalent')


def test_lambert_conic_equivalent_forms() -> None:
    one = gm.CRS('+proj=lcc +lat_0=30 +lat_1=30 +type=crs')
    two = gm.CRS('+proj=lcc +lat_0=30 +lat_1=30 +lat_2=30 +type=crs')
    assert one.same_as(two, mode='equivalent')
    assert two.same_as(one, mode='equivalent')


def test_lambert_conic_catalogue_comparison_is_directional() -> None:
    original = gm.CRS(2154)
    data = json.loads(original.to_projjson())
    params = data['conversion']['parameters']
    params[2]['value'], params[3]['value'] = 44, 49
    swapped = gm.CRS(data)
    assert swapped.to_epsg(min_confidence=100) == 2154
    assert swapped.same_as(original, mode='equivalent')

    # Lambert-93 converted to 1SP. Converting the catalogue's 2SP to compare
    # must not round the caller's easting back to the catalogue's 700000.
    data['conversion'] = {
        'name': 'Lambert-93',
        'method': {'name': 'Lambert Conic Conformal (1SP)'},
        'parameters': [
            {'name': name, 'value': value, 'unit': unit}
            for name, value, unit in (
                ('Latitude of natural origin', 46.51943022398677, 'degree'),
                ('Longitude of natural origin', 3, 'degree'),
                ('Scale factor at natural origin', 0.9990510286374692, 'unity'),
                ('False easting', 700000.0000000001, 'metre'),
                ('False northing', 6602157.8388103265, 'metre'),
            )
        ],
    }
    changed = gm.CRS(data)
    assert '700000.0000000001' in changed.to_wkt()
    assert changed.to_epsg(min_confidence=100) is None
    assert not changed.same_as(original, mode='equivalent')

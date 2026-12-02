"""Reusable source admission is independent of later tile selection."""

import math
import shutil
import warnings
from pathlib import Path
from typing import Literal

import gometry as gm
import pytest


@pytest.mark.parametrize('multipoint', [False, True], ids=['point', 'multipoint'])
def test_prepared_point_index_and_render_keep_one_actual_grid_outcome(
    tmp_path: Path, multipoint: bool
) -> None:
    configuration = gm.crs_configure()
    fixtures = Path(__file__).with_name('fixtures')
    for name in ('us_noaa_conus.tif', 'us_noaa_nbhpgn.tif'):
        shutil.copyfile(fixtures / name, tmp_path / name)
    try:
        gm.crs_configure(search_paths=[tmp_path])
        with warnings.catch_warnings(record=True):
            warnings.simplefilter('always', gm.AccuracyWarning)
            source_space = gm.Space(crs=4267, model='planar')
            target = gm.Space(crs=3857, model='planar')
            point = gm.Point(-104, 40, space=source_space)
            original = point.to_space(target)
            geometry = (
                gm.MultiPoint([(-104, 40), (-103.999999, 40)], space=source_space)
                if multipoint
                else point
            )
            features = gm.Features(
                gm.GeometryArray([None, geometry]),
                properties=[{'name': 'missing'}, {'name': 'frozen'}],
                ids=[4, 9],
            )
            source = gm.MVTSource(features, target_space=target, extent=256, buffer=0)
            original_frame = gm.TileBounds(
                (
                    original.x - 0.5,
                    original.y - 0.5,
                    original.x + 0.5,
                    original.y + 0.5,
                ),
                space=target,
            )
            before = gm.mvt_prepare(source, frame=original_frame)
            assert before.features.ids == (9,)

            # Replace a real operation resource, then make a fresh operation
            # observe the changed outcome. The prepared source must not follow it.
            (tmp_path / 'us_noaa_conus.tif').write_bytes(b'II*\x00' + b'\x00' * 64)
            assert gm.crs_grid('us_noaa_conus.tif')['available'] is False
            gm.crs_clear_cache()
            changed = point.to_space(target)
            assert abs(changed.x - original.x) > 1
            changed_frame = gm.TileBounds(
                (changed.x - 0.5, changed.y - 0.5, changed.x + 0.5, changed.y + 0.5),
                space=target,
            )
            after = gm.mvt_prepare(source, frame=original_frame)
            assert after.features.ids == (9,)
            assert after.features[0].properties == {'name': 'frozen'}
            assert gm.to_mvt({'sites': after}) == gm.to_mvt({'sites': before})
            assert len(gm.mvt_prepare(source, frame=changed_frame).features) == 0
            fresh = gm.MVTSource(features, target_space=target, extent=256, buffer=0)
            assert gm.mvt_prepare(fresh, frame=changed_frame).features.ids == (9,)
    finally:
        gm.crs_configure(**configuration)


def test_point_snapshot_maps_physical_xyz_before_permitted_dimension_loss() -> None:
    longitude, latitude = map(math.radians, (20, 30))
    radius = 6_378_137
    flattening = 1 / 298.257223563
    eccentricity_squared = flattening * (2 - flattening)
    normal = radius / math.sqrt(1 - eccentricity_squared * math.sin(latitude) ** 2)
    height = 789
    point = gm.Point(
        (normal + height) * math.cos(latitude) * math.cos(longitude),
        (normal + height) * math.cos(latitude) * math.sin(longitude),
        z=(normal * (1 - eccentricity_squared) + height) * math.sin(latitude),
        space=gm.Space(crs=4978, model='planar'),
    )
    target = gm.Space(crs=3857, model='planar')
    x, y = radius * longitude, radius * math.asinh(math.tan(latitude))
    source = gm.MVTSource(
        gm.Features([point], ids=[31]), target_space=target, drop_zm=True, buffer=0
    )
    layer = gm.mvt_prepare(
        source,
        frame=gm.TileBounds((x - 100, y - 100, x + 100, y + 100), space=target),
    )
    assert layer.features.ids == (31,)
    assert layer.features.geometries[0].x == 2048
    assert layer.features.geometries[0].y == 2048
    assert not layer.features.geometries[0].has_z


def test_source_admits_missing_physical_height_before_any_tile_selection() -> None:
    space = gm.Space(crs=4978, model='planar')
    point = gm.Point(6_000_000, 1_000_000, space=space)
    with pytest.raises(gm.TransformError, match='physical Z'):
        gm.MVTSource(gm.Features([point]), target_space=space)


def test_source_admits_height_dependent_continuum_before_any_tile_selection() -> None:
    line = gm.LineString(
        [(6_000_000, 0, 0), (6_000_000, 100, 100)],
        space=gm.Space(crs=4978, model='planar'),
    )
    with pytest.raises(gm.TransformError, match='to_space_vertices'):
        gm.MVTSource(gm.Features([line]), drop_zm=True)


def test_mapping_warning_precedes_grid_publication_failure(tmp_path: Path) -> None:
    configuration = gm.crs_configure()
    try:
        gm.crs_configure(search_paths=[tmp_path])
        source = gm.MVTSource(
            gm.Features([
                gm.LineString(
                    [(-104, 40), (-104.1, 40)],
                    space=gm.Space(crs=4267, model='planar'),
                )
            ]),
            clip=False,
        )
        frame = gm.TileBounds((0, 0, 1, 1), space=gm.Space(crs=3857, model='planar'))
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter('always', gm.AccuracyWarning)
            with pytest.raises(gm.GeometryError, match='geometry delta out of range'):
                gm.mvt_prepare(source, frame=frame)
        assert any(item.category is gm.AccuracyWarning for item in seen)
        with warnings.catch_warnings():
            warnings.simplefilter('error', gm.AccuracyWarning)
            with pytest.raises(gm.AccuracyWarning):
                gm.mvt_prepare(source, frame=frame)
    finally:
        gm.crs_configure(**configuration)


def test_source_rejects_unsupported_property_outside_any_requested_tile() -> None:
    features = gm.Features(
        [
            gm.Point(0, 0, space=gm.Space(crs=3857)),
            gm.Point(10000000, 10000000, space=gm.Space(crs=3857)),
        ],
        properties=[{'name': 'ok'}, {'unsupported': [1, 2]}],
    )
    with pytest.raises(TypeError, match='unsupported'):
        gm.MVTSource(features)


def test_mvt_source_projects_planar_geographic_points_without_chart_presplitting() -> (
    None
):
    point = gm.Point(
        21.0,
        52.0,
        space=gm.Space(crs=4326, model='planar'),
    )
    source = gm.MVTSource(gm.Features([point], ids=[7]))
    tile = gm.Tile(x=0, y=0, zoom=0)

    payload = gm.to_mvt({'points': source}, tile=tile)
    decoded = gm.from_mvt(payload, layer='points')

    assert decoded.features.ids == (7,)
    assert decoded.features.geometries[0].geometry_type == 'Point'


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_full_original_source_is_restricted_before_mercator_projection(
    model: Literal['chart', 'spherical'],
) -> None:
    full = gm.Polygon.full(space=gm.Space(crs=4326, model=model))
    source = gm.MVTSource(
        gm.Features([full], properties=[{'region': 'all'}], ids=[23]),
        extent=256,
        buffer=0,
    )
    for x in (0, 7):
        layer = gm.mvt_prepare(source, tile=gm.Tile(x=x, y=3, zoom=3))
        assert layer.features.ids == (23,)
        assert layer.features[0].properties == {'region': 'all'}
        assert layer.features.geometries[0].area == 256 * 256


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('reverse', [False, True])
def test_tile_restricts_original_vertices_before_executing_a_projection_horizon(
    model: Literal['chart', 'spherical'], reverse: bool
) -> None:
    space = gm.Space(crs=4326, model=model)
    target = gm.Space(
        crs='+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs'
    )
    with pytest.raises(gm.TransformError):
        gm.Point(100, 0, space=space).to_space(target)
    coordinates = [(0, 0), (100, 0)]
    if reverse:
        coordinates.reverse()
    source = gm.MVTSource(
        gm.Features(
            [gm.LineString(coordinates, space=space)],
            properties=[{'path': 'equator'}],
            ids=[0],
        ),
        target_space=target,
        extent=256,
        buffer=0,
    )
    frame = gm.TileBounds((-100_000, -100_000, 100_000, 100_000), space=target)
    for prepared, buffer in [
        (source, 0),
        (source.with_options(buffer=32), 32),
        (source, 0),
    ]:
        layer = gm.mvt_prepare(prepared, frame=frame)
        assert layer.features.ids == (0,)
        assert layer.features[0].properties == {'path': 'equator'}
        # Both source models follow the equator here. Its finite tile portion
        # extends to the actual buffered frame edge. Returning to the original
        # source must restore its own extent rather than retain another view's.
        assert gm.equals(
            layer.features.geometries[0],
            gm.LineString([(128, 128), (256 + buffer, 128)]),
        )
    unbounded = source.with_options(clip=False)
    with pytest.raises(gm.TransformError):
        gm.mvt_prepare(unbounded, frame=frame)


def test_reusable_spherical_source_uses_the_requested_tile_precision() -> None:
    arc = gm.LineString(
        [(-53, 60), (67, 60)],
        space=gm.Space(crs=4326, model='spherical'),
    )
    source = gm.MVTSource(gm.Features([arc], ids=[31]), buffer=2)
    # The symmetric great-circle midpoint has longitude 7 degrees and
    # tan(latitude) = tan(60 degrees) / cos(60 degrees).
    latitude = math.atan(math.tan(math.pi / 3) / math.cos(math.pi / 3))
    scale = 1 << 26
    tile_x = (7 + 180) / 360 * scale
    tile_y = (1 - math.asinh(math.tan(latitude)) / math.pi) / 2 * scale
    tile = gm.Tile(x=math.floor(tile_x), y=math.floor(tile_y), zoom=26)
    midpoint = gm.Point((tile_x - tile.x) * 4096, (tile_y - tile.y) * 4096)
    for _ in range(2):
        layer = gm.mvt_prepare(source, tile=tile)
        assert layer.features.ids == (31,)
        # The continuum objective is 0.1 grid units, followed by nearest
        # integer quantization, whose two-axis displacement is at most sqrt(1/2).
        assert gm.distance(layer.features.geometries[0], midpoint) <= 0.1 + math.sqrt(
            0.5
        )

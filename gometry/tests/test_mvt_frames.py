"""Custom and XYZ frames preserve the declared original curve model."""

import math

import gometry as gm
import pytest


def test_source_matches_complete_target_space_and_keeps_it_across_tile_options() -> (
    None
):
    space = gm.Space(crs=3857, model='planar', epoch=2020.5)
    features = gm.Features([gm.Point(2, 3, space=space)], ids=[11])
    source = gm.MVTSource(features, target_space=space, extent=8, buffer=0)
    frame = gm.TileBounds((0, 0, 8, 8), space=space)
    assert gm.mvt_prepare(
        source.with_options(tolerance=1), frame=frame
    ).features.ids == (11,)
    with pytest.raises(gm.CRSError):
        gm.mvt_prepare(
            source,
            frame=gm.TileBounds((0, 0, 8, 8), space=gm.Space(crs=3857, model='planar')),
        )


@pytest.mark.parametrize(
    ('source_crs', 'frame_crs'),
    [('OGC:CRS84', 'EPSG:4326'), ('EPSG:4326', 'OGC:CRS84')],
)
def test_source_accepts_operationally_compatible_frame_labels(
    source_crs: str, frame_crs: str
) -> None:
    source_space = gm.Space(crs=source_crs, model='planar')
    frame_space = gm.Space(crs=frame_crs, model='planar')
    features = gm.Features([gm.Point(2, 3, space=source_space)], ids=[11])
    source = gm.MVTSource(features, target_space=source_space, extent=8, buffer=0)
    original = gm.mvt_prepare(
        source, frame=gm.TileBounds((0, 0, 8, 8), space=source_space)
    )
    alias = gm.mvt_prepare(source, frame=gm.TileBounds((0, 0, 8, 8), space=frame_space))
    assert source_space != frame_space
    assert alias.features == original.features
    assert alias.features.ids == (11,)
    with pytest.raises(gm.CRSError):
        gm.mvt_prepare(
            source,
            frame=gm.TileBounds((0, 0, 8, 8), space=gm.Space(crs=3857, model='planar')),
        )


def test_planar_geographic_source_keeps_literal_travel_in_both_frame_modes() -> None:
    world = math.pi * 6_378_137
    line = gm.LineString(
        [(170, 10), (-170, 10)], space=gm.Space(crs=4326, model='planar')
    )
    features = gm.Features([line], ids=[7])
    frame = gm.TileBounds(
        (-world, -world, world, world), space=gm.Space(crs=3857, model='planar')
    )
    tile = gm.Tile(x=0, y=0, zoom=0)
    projected = gm.Features(
        [line.to_space(gm.Space(crs=3857, model='planar'))], ids=[7]
    )
    expected_custom = gm.mvt_prepare(projected, frame=frame, extent=4096, buffer=0)
    expected_xyz = gm.mvt_prepare(features, tile=tile, extent=4096, buffer=0)
    direct_custom = gm.mvt_prepare(features, frame=frame, extent=4096, buffer=0)
    source = gm.MVTSource(features, extent=4096, buffer=0)
    source_custom = gm.mvt_prepare(source, frame=frame)
    source_xyz = gm.mvt_prepare(source, tile=tile)
    assert expected_custom.features.geometries.to_wkt() == [
        'LINESTRING (3982 1934, 114 1934)'
    ]
    assert (
        direct_custom.features.geometries.to_wkt()
        == expected_custom.features.geometries.to_wkt()
    )
    assert (
        source_custom.features.geometries.to_wkt()
        == expected_custom.features.geometries.to_wkt()
    )
    assert (
        source_xyz.features.geometries.to_wkt()
        == expected_xyz.features.geometries.to_wkt()
    )
    assert (
        expected_xyz.features.geometries.to_wkt()
        == expected_custom.features.geometries.to_wkt()
    )


def test_geographic_batch_source_shares_both_frame_modes() -> None:
    world = math.pi * 6_378_137
    batches = [
        gm.Features([gm.Point(0, 0, space=gm.Space(crs=4326))], ids=[0]),
        gm.Features(
            [
                gm.LineString(
                    [(170, 10), (-170, 10)], space=gm.Space(crs=4326, model='planar')
                )
            ],
            ids=[7],
        ),
    ]
    source = gm.MVTSource(iter(batches), extent=4096, buffer=0)
    frame = gm.TileBounds(
        (-world, -world, world, world), space=gm.Space(crs=3857, model='planar')
    )
    tile = gm.Tile(x=0, y=0, zoom=0)
    custom = gm.mvt_prepare(source.with_options(tolerance=0), frame=frame)
    xyz = gm.mvt_prepare(source, tile=tile)
    assert custom.features.ids == xyz.features.ids == (0, 7)
    assert isinstance(custom.features.geometries[1], gm.LineString)
    assert xyz.features.geometries[1] == custom.features.geometries[1]

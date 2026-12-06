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


@pytest.mark.parametrize('coverage', [False, True], ids=['independent', 'coverage'])
def test_xyz_index_and_traversal_accept_equivalent_mercator_target(
    *, coverage: bool
) -> None:
    # The feature is four local grid units west of the world seam, halfway
    # down the northern tile. The western neighbour sees its buffered copy.
    space = gm.Space(crs='ESRI:102100', model='planar')
    world = math.pi * 6_378_137
    x, y = world * (1 - 4 / 256), world / 2
    step = world / 256 if coverage else 0
    geometry = (
        gm.box(x - step, y - step, x + step, y + step, space=space)
        if coverage
        else gm.Point(x, y, space=space)
    )
    features = gm.Features([geometry, None], ids=[0, 7])[[1, 0]]
    source = gm.MVTSource(
        features, target_space=space, coverage=coverage, extent=256, buffer=8
    )
    tiles = [gm.Tile(x=col, y=0, zoom=1) for col in (0, 1)]
    for tile, center in zip(tiles, (-4, 252), strict=True):
        expected = (
            (center - 1, 127, center + 1, 129)
            if coverage
            else (center, 128, center, 128)
        )
        direct = gm.mvt_prepare(features, tile=tile, extent=256, buffer=8)
        prepared = gm.mvt_prepare(source, tile=tile)
        for layer in (direct, prepared):
            assert layer.features.ids == (0,)
            assert layer.features.geometries[0].bounds == expected

    explicit = list(gm.mvt_tiles({'sites': source}, tiles=tiles))
    automatic = list(gm.mvt_tiles({'sites': source}, min_zoom=1, max_zoom=1))
    assert [tile for tile, _ in automatic] == tiles
    assert explicit == automatic
    for _, payload in automatic:
        assert gm.from_mvt(payload, layer='sites').features.ids == (0,)


def test_automatic_xyz_traversal_validates_zoom_and_clipping() -> None:
    space = gm.Space(crs=3857, model='planar')
    features = gm.Features([gm.Point(0, 0, space=space)])
    sources = {'site': gm.MVTSource(features, clip=False)}
    with pytest.raises(gm.GeometryError, match='zoom range'):
        gm.mvt_tiles(sources, min_zoom=0, max_zoom=30)
    with pytest.raises(gm.GeometryError, match='requires clip=True'):
        gm.mvt_tiles(sources, min_zoom=0, max_zoom=0)


def test_xyz_traversal_rejects_a_mercator_alias_with_an_epoch() -> None:
    space = gm.Space(crs='ESRI:102100', model='planar', epoch=2020.5)
    source = gm.MVTSource(
        gm.Features([gm.Point(10, 12, space=space)]), target_space=space
    )
    with pytest.raises(gm.CRSError, match='epoch'):
        gm.mvt_tiles({'site': source}, min_zoom=1, max_zoom=1)

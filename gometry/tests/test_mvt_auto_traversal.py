"""Automatic traversal prunes by source bounds, not coarse-tile output."""

import gometry as gm
import pytest


def test_fine_tile_survives_when_ancestor_collapses() -> None:
    line = gm.LineString([(1000, 1000), (1100, 1000)], space=gm.Space(crs=3857))
    source = gm.MVTSource(gm.Features([line], ids=[5]), extent=16, buffer=0)
    assert not gm.mvt_prepare(source, tile=gm.Tile(x=0, y=0, zoom=0)).features
    tiles = list(gm.mvt_tiles({'roads': source}, min_zoom=20, max_zoom=20))
    assert tiles
    assert all(
        gm.from_mvt(payload, layer='roads').features.ids == (5,) for _, payload in tiles
    )
    assert all(
        0 <= tile.x < 1 << tile.zoom and 0 <= tile.y < 1 << tile.zoom
        for tile, _ in tiles
    )


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_coverage_traversal_uses_retained_groups_and_original_recipients(
    model: str,
) -> None:
    space = gm.Space(crs=4326, model=model)
    features = gm.Features(
        [
            None,
            gm.box(10, 10, 15, 20, space=space),
            gm.Polygon([], space=space),
            gm.box(15, 10, 20, 20, space=space),
        ],
        properties=[{}, {'owner': 'west'}, {}, {'owner': 'east'}],
        ids=[2, 0, 13, 7],
    )
    source = gm.MVTSource(features, coverage=True, extent=256, buffer=0)
    tiles = list(gm.mvt_tiles({'coverage': source}, min_zoom=2, max_zoom=2))
    assert [tile for tile, _ in tiles] == [gm.Tile(x=2, y=1, zoom=2)]
    layer = gm.from_mvt(tiles[0][1], layer='coverage')
    assert layer.features.ids == (0, 7)
    assert layer.features.column('owner')[:] == ('west', 'east')
    assert gm.coverage_is_valid(layer.features.geometries)

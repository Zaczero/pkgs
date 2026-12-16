"""Closed spherical contacts use the admitted angles, not decoded unit rays."""

import gometry as gm
import pytest

from tests._support import EAST_DEGREE_SOUTH_LATITUDE_CRS


@pytest.mark.parametrize(
    ('edge', 'inside', 'outside', 'pole', 'token'),
    [
        (85.0511287798066, 85.05112877980659, 85.05112877980662, 90, '100'),
        (-85.0511287798066, -85.05112877980659, -85.05112877980662, -90, '322'),
    ],
)
def test_tile_cover_closed_limit(
    edge: float, inside: float, outside: float, pole: int, token: str
) -> None:
    sphere = gm.Space(crs=4326, model='spherical')
    south = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='spherical')
    # The meridian extends away from the tile grid. Its sole point in the
    # root tile is the authored endpoint. The neighbouring float misses it.
    for source in (
        gm.Point(10, edge, space=sphere),
        gm.Point(10, inside, space=sphere),
        gm.Point(10, -edge, space=south),
        gm.LineString([(10, edge), (10, pole)], space=sphere),
    ):
        assert list(gm.tile_cover(source, 0).token) == ['']
        assert list(gm.tile_cover(source, 3).token) == [token]
    miss = gm.LineString([(10, outside), (10, pole)], space=sphere)
    assert len(gm.tile_cover(miss, 3)) == 0


def test_geohash_corner_closed_on_four_cells_but_not_across_adjacent_angles() -> None:
    sphere = gm.Space(crs=4326, model='spherical')
    corner = gm.Point(45, 45, space=sphere)
    west = gm.Point(44.99999999999999, 45, space=sphere)
    north = gm.Point(45, 45.00000000000001, space=sphere)
    covers = gm.geohash_cover(gm.GeometryArray([corner, west, north]), 1)
    assert [set(row.token) for row in covers] == [
        {'s', 't', 'u', 'v'},
        {'s', 'u'},
        {'u', 'v'},
    ]


def test_spherical_geohash_within_distinguishes_coincident_and_interior_edge() -> None:
    sphere = gm.Space(crs=4326, model='spherical')
    # 's' occupies [0,45] x [0,45]. The upper arc bows north, so a flush
    # east meridian leaves the cell covered, unlike one moved one float west.
    flush = gm.Polygon([(0, 0), (45, 0), (45, 45), (0, 45)], space=sphere)
    inset = gm.Polygon(
        [(0, 0), (44.99999999999999, 0), (44.99999999999999, 45), (0, 45)],
        space=sphere,
    )
    assert list(gm.geohash_cover(flush, 1, cell_rule='within').token) == ['s']
    assert len(gm.geohash_cover(inset, 1, cell_rule='within')) == 0

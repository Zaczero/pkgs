"""Independent shared-boundary witnesses for tile preparation."""

import gometry as gm
import pytest


def test_interior_lines_still_route_intersections_and_omit_collapsed_parts() -> None:
    frame = gm.TileBounds((0, 0, 64, 64))
    rows = gm.Features(
        gm.from_wkt([
            'MULTILINESTRING ((0 60,63 60),(12.5 63,12.5 0),(20.1 40,20.2 40))',
            'LINESTRING (60 60,68 56)',
        ])
    )
    # The first row needs joint rounding, but no clip. The second needs
    # both the tile-edge anchor at 64 and the buffered cut at 66.
    expected = [
        'MULTILINESTRING ((0 4, 13 4, 63 4), (13 1, 13 4, 13 64))',
        'LINESTRING (60 4, 64 6, 66 7)',
    ]
    layer = gm.mvt_prepare(rows, frame=frame, extent=64, buffer=2)
    assert layer.features.geometries.to_wkt() == expected
    tile = gm.to_mlt(rows, layer='roads', frame=frame, extent=64, buffer=2)
    assert (
        gm.from_mlt(tile, layer='roads').to_features().geometries.to_wkt() == expected
    )
    with pytest.raises(gm.GeometryError, match='collapsed'):
        gm.mvt_prepare(rows, frame=frame, extent=64, buffer=2, on_collapse='raise')


@pytest.mark.parametrize(
    ('wkt', 'expected'),
    [
        (
            'POLYGON ((-5 15.8,40 8.2,40 2,-5 2,-5 15.8))',
            [4, 14],
        ),
        (
            'POLYGON ((-5 15.8,40 8.2,40 2,-5 2,-5 15.8),(14 8,14 6,18 6,18 8,14 8))',
            [4, 8, 10, 14],
        ),
        (
            'POLYGON ((10 10,22 10,16.49 -0.49,10 10))',
            [6, 16],
        ),
    ],
)
@pytest.mark.parametrize('buffer', [0, 1, 2])
def test_adjacent_polygon_tiles_share_visible_boundary_trace(
    wkt: str, expected: list[int], buffer: int
) -> None:
    source = gm.Features([gm.from_wkt(wkt)], properties=[{'kind': 'polygon'}], ids=[7])
    frames = (
        gm.TileBounds((0, 0, 16, 16)),
        gm.TileBounds((16, 0, 32, 16)),
    )
    for frame, edge_x in zip(frames, (16, 0), strict=True):
        layer = gm.mvt_prepare(source, frame=frame, extent=16, buffer=buffer)
        assert layer.features.ids == (7,)
        shape = layer.features.geometries[0]
        assert shape.is_valid
        edge = gm.LineString([(edge_x, 0), (edge_x, 16)])
        intersection = gm.intersection(shape, edge)
        assert intersection.length == sum(
            end - start
            for start, end in zip(expected[::2], expected[1::2], strict=True)
        )
        assert sorted(y for _, y in intersection.coords) == expected

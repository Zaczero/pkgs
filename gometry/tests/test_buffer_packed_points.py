"""Packed point-buffer behavior and fallback counter-cases."""

import math

import gometry as gm
import numpy as np
import pytest


@pytest.mark.parametrize('cap_style', ['round', 'flat', 'square'])
@pytest.mark.parametrize('join_style', ['round', 'miter', 'bevel'])
def test_packed_point_buffer_matches_scalar_and_preserves_frame(
    cap_style: str, join_style: str
) -> None:
    points = gm.GeometryArray(
        [
            gm.Point(0.0, 0.0, space=gm.Space(crs=3857, epoch=2020.5)),
            gm.Point(10.0, 20.0, space=gm.Space(crs=3857, epoch=2020.5)),
            gm.Point(-4.0, 8.0, space=gm.Space(crs=3857, epoch=2020.5)),
        ],
        space=gm.Space(crs=3857, epoch=2020.5),
    )
    buffered = points.buffer(
        2.0,
        cap_style=cap_style,
        join_style=join_style,
        tolerance=2.0 * (1.0 - math.cos(math.pi / (4.0 * 4))),
    )

    assert buffered.crs == gm.CRS('EPSG:3857')
    assert buffered.epoch == pytest.approx(2020.5)
    assert [row.to_wkt() for row in buffered] == [
        point.buffer(
            2.0,
            cap_style=cap_style,
            join_style=join_style,
            tolerance=2.0 * (1.0 - math.cos(math.pi / (4.0 * 4))),
        ).to_wkt()
        for point in points
    ]


def test_packed_point_buffer_preserves_missing_and_empty_rows() -> None:
    points = gm.GeometryArray(
        [
            gm.Point(0.0, 0.0, space=gm.Space(crs=3857, epoch=2020.5)),
            None,
            gm.Point(2.0, 3.0, space=gm.Space(crs=3857, epoch=2020.5)),
        ],
        space=gm.Space(crs=3857, epoch=2020.5),
    )
    buffered = points.buffer(1.0, tolerance=1.0 * (1.0 - math.cos(math.pi / (4.0 * 2))))

    assert buffered.is_missing.tolist() == [False, True, False]
    assert buffered.to_wkt()[1] is None
    np.testing.assert_allclose(
        [buffered[0].area, buffered[2].area],
        [
            points[0]
            .buffer(1.0, tolerance=1.0 * (1.0 - math.cos(math.pi / (4.0 * 2))))
            .area,
            points[2]
            .buffer(1.0, tolerance=1.0 * (1.0 - math.cos(math.pi / (4.0 * 2))))
            .area,
        ],
    )

    empty = gm.GeometryArray(
        [
            gm.Point(0.0, 0.0, space=gm.Space(crs=3857)),
            gm.from_wkt('POINT EMPTY', space=gm.Space(crs=3857)),
        ],
        space=gm.Space(crs=3857),
    ).buffer(1.0, tolerance=1.0 * (1.0 - math.cos(math.pi / (4.0 * 2))))
    assert empty[1].is_empty


def test_buffer_point_fast_path_does_not_drop_polygon_holes() -> None:
    holed = gm.from_wkt(
        'POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (3 3, 3 7, 7 7, 7 3, 3 3))',
        crs=3857,
    )
    result = gm.GeometryArray([holed]).buffer(
        1.0, tolerance=1.0 * (1.0 - math.cos(math.pi / (4.0 * 4)))
    )

    assert result[0].area == pytest.approx(
        holed.buffer(1.0, tolerance=1.0 * (1.0 - math.cos(math.pi / (4.0 * 4)))).area
    )

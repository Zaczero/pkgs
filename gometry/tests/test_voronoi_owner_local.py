"""Public Voronoi polygon output for many shell-tangent clip holes."""

from __future__ import annotations

import gometry as gm
import pytest


@pytest.mark.parametrize(
    ('hole_count', 'part_count', 'output_hole_count'),
    [
        (667, 4, 666),
        (1334, 5, 1332),
    ],
    ids=['667-tangent-holes', '1334-tangent-holes'],
)
def test_noncollinear_tangent_hole_clip_preserves_public_output(
    hole_count: int, part_count: int, output_hole_count: int
) -> None:
    holes = []
    for index in range(hole_count):
        x = 1.0 + index * 1.4
        holes.append([(x, 10.0), (x + 0.25, 9.5), (x - 0.25, 9.5), (x, 10.0)])
    clip = gm.Polygon(
        [(0.0, 0.0), (2000.0, 0.0), (2000.0, 10.0), (0.0, 10.0), (0.0, 0.0)],
        holes=holes,
    )
    points = [(500.0, 5.0), (1500.0, 5.0), (1000.0, 7.0)]
    sites = gm.MultiPoint(points)

    cells = sites.voronoi(output='polygons', clip=clip)

    parts = []
    for cell, site in zip(cells, points, strict=True):
        assert cell.is_valid
        assert gm.covers(cell, gm.Point(*site))
        if isinstance(cell, gm.MultiPolygon):
            parts.extend(cell)
        else:
            assert isinstance(cell, gm.Polygon)
            parts.append(cell)
    assert len(parts) == part_count
    assert sum(len(part.interiors) for part in parts) == output_hole_count
    assert sum(cell.area for cell in cells) == pytest.approx(clip.area, abs=1e-9)

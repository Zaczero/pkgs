"""API discoverability and consistency contracts."""

from __future__ import annotations

import gometry as gm
import pytest


def test_crosses_antimeridian_is_property() -> None:
    chart = gm.Space(crs=4326, model='chart')
    line = gm.LineString([(170.0, 0.0), (-170.0, 0.0)], space=chart)
    assert line.crosses_antimeridian is True
    with pytest.raises(TypeError):
        line.crosses_antimeridian()
    arr = gm.GeometryArray([line], space=chart)
    assert arr.crosses_antimeridian.tolist() == [True]


def test_hausdorff_rejects_densify_and_preserves_continuous_support() -> None:
    baseline = gm.LineString([(0, 0), (10, 0)])
    peak = gm.LineString([(0, 1), (5, 8), (10, 1)])
    with pytest.raises(TypeError, match=r"unexpected keyword argument 'densify'"):
        gm.hausdorff_distance(baseline, peak, densify=0.5)
    with pytest.raises(TypeError, match=r"unexpected keyword argument 'densify'"):
        gm.hausdorff_distance(gm.GeometryArray([baseline]), peak, densify=[0.5])

    assert gm.hausdorff_distance(baseline, peak, max_error=1e-12) == pytest.approx(
        8.0, rel=0.0, abs=1e-12
    )
    assert gm.hausdorff_distance(
        gm.GeometryArray([baseline, baseline]),
        gm.GeometryArray([peak, gm.LineString([(0, 1), (10, 1)])]),
        max_error=1e-12,
    ) == pytest.approx([8.0, 1.0], rel=0.0, abs=1e-12)


def test_array_frechet_densify_per_row() -> None:
    left = gm.GeometryArray(
        [
            gm.LineString([(0, 0), (10, 0)], space=gm.Space(crs=3857)),
            gm.LineString([(0, 0), (0, 10)], space=gm.Space(crs=3857)),
        ],
        space=gm.Space(crs=3857),
    )
    right = gm.LineString([(0, 1), (10, 1)], space=gm.Space(crs=3857))
    expected_f = [
        gm.frechet_distance(left[0], right, densify=0.5),
        gm.frechet_distance(left[1], right, densify=1.0),
    ]
    assert gm.frechet_distance(left, right, densify=[0.5, 1.0]) == pytest.approx(
        expected_f
    )


def test_cell_children_neighbors_return_cell_array() -> None:
    h3 = gm.H3Cell(13.4, 52.5, resolution=7)
    children = h3.children(8)
    assert type(children).__name__ == 'CellArray'
    assert len(children) == 7
    assert type(children[0]).__name__ == 'H3Cell'
    neighbors = h3.neighbors
    assert type(neighbors).__name__ == 'CellArray'
    assert all(type(n).__name__ == 'H3Cell' for n in neighbors)


def test_geometry_dir_lists_only_real_members() -> None:
    pt = gm.Point(0, 0)
    names = dir(pt)
    assert 'buffer' in names
    assert callable(type(pt).buffer)
    assert 'distance' not in names
    assert 'intersects' not in names


def test_geometry_array_dir_lists_only_real_members() -> None:
    arr = gm.points([0, 1], [0, 1])
    names = dir(arr)
    assert 'buffer' in names
    assert callable(type(arr).buffer)
    assert 'dwithin' not in names

"""Materialization preserves interpretation while detaching geometry payloads."""

from __future__ import annotations

import gometry as gm
import numpy as np


def test_scalar_materialize_detaches_coordinates_and_preserves_space() -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.25)
    source = gm.LineString([(1, 2, 3, 4), (5, 6, 7, 8)], space=space)
    detached = source.materialize()

    assert detached is not source
    assert detached == source
    assert detached.space == space
    assert detached.coordinate_axes == source.coordinate_axes
    assert (
        detached.coords.x.__array_interface__['data'][0]
        != source.coords.x.__array_interface__['data'][0]
    )


def test_array_materialize_preserves_nullable_gather_and_region_selection() -> None:
    space = gm.Space(crs=4326, model='chart')
    selected_polygon = gm.Polygon(
        [(170, -5), (-170, -5), (-170, 5), (170, 5), (170, -5)],
        space=space,
    ).reverse()
    source = gm.GeometryArray(
        [
            gm.LineString([(1, 2), (3, 4)], space=space),
            None,
            selected_polygon,
        ],
        space=space,
    )
    selected = source[[2, 1, 0, 2]]
    detached = selected.materialize()

    assert detached is not selected
    assert detached.space == selected.space == space
    assert detached.is_missing.tolist() == [False, True, False, False]
    assert detached[0] == selected[0]
    assert detached[3] == selected[3]
    inside = gm.Point(179, 0, space=space)
    outside = gm.Point(0, 0, space=space)
    assert gm.contains(detached[0], inside) == gm.contains(selected[0], inside)
    assert gm.contains(detached[0], outside) == gm.contains(selected[0], outside)
    np.testing.assert_array_equal(detached[2].coords.x, selected[2].coords.x)
    assert (
        detached[2].coords.x.__array_interface__['data'][0]
        != selected[2].coords.x.__array_interface__['data'][0]
    )

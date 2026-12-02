"""Planar smoothing curves, tolerance, and ordinate transport."""

from itertools import pairwise

import gometry as gm
import numpy as np
import pytest


def test_chaikin_clamped_quadratic_and_tolerance() -> None:
    line = gm.LineString([(0, 0), (1, 2), (2, 0)])
    coarse = line.smooth(tolerance=0.25)
    fine = line.smooth(tolerance=0.01)
    np.testing.assert_allclose(
        coarse.coords.to_nested(), [(0, 0), (1, 1), (2, 0)], rtol=0, atol=0
    )
    assert len(fine.coords) > len(coarse.coords)
    assert fine.coords[0] == line.coords[0]
    assert fine.coords[-1] == line.coords[-1]
    coordinates = list(fine.coords)
    chords = list(pairwise(coordinates))
    for step in range(101):
        t = step / 100
        x, y = 2 * t, 4 * t * (1 - t)
        distances = []
        for (ax, ay), (bx, by) in chords:
            dx, dy = bx - ax, by - ay
            u = max(
                0.0, min(1.0, ((x - ax) * dx + (y - ay) * dy) / (dx * dx + dy * dy))
            )
            distances.append(np.hypot(x - (ax + u * dx), y - (ay + u * dy)))
        assert min(distances) <= 0.01 + 1e-14


def test_chaikin_preserves_measure_anchor_on_a_flat_curve() -> None:
    line = gm.from_wkt('LINESTRING M (0 0 0, 1 0 10, 2 0 0)')
    result = line.smooth(tolerance=10)
    assert list(result.coords) == [(0, 0, 0), (1, 0, 10), (2, 0, 0)]


def test_chaikin_closed_ring_and_geographic_planar_ordinates() -> None:
    square = gm.box(0, 0, 2, 2).smooth()
    assert square.exterior.coords[0] == square.exterior.coords[-1]
    assert square.is_valid

    line = gm.LineString(
        [(10, -30, -0.0, 101), (1010, 70, 47, 701), (1110, 80, 57, 801)],
        space=gm.Space(crs='+proj=longlat +a=7000000 +rf=150 +type=crs'),
    )
    result = line.smooth(tolerance=1_000)
    assert result.coords[0] == (10, -30, -0.0, 101)
    assert result.coords[1] == (785, 47.5, 47, 701)
    assert result.coords[-1] == (1110, 80, 57, 801)


def test_catmull_preserves_controls_and_array_parity() -> None:
    line = gm.LineString([(0, 0), (1, 1), (2, 0), (3, 1)])
    scalar = line.smooth(tolerance=0.01, method='catmull_rom', keep_endpoints=False)
    array = gm.GeometryArray([line, None]).smooth(
        tolerance=0.01, method='catmull_rom', keep_endpoints=False
    )
    for vertex in line.coords:
        assert vertex in scalar.coords
    assert list(array[0].coords) == list(scalar.coords)
    assert array[1] is None


def test_catmull_retains_stationary_records_with_distinct_measures() -> None:
    line = gm.from_wkt('LINESTRING M (0 0 0, 1 0 1, 1 0 2, 2 0 3)')
    result = line.smooth(tolerance=10, method='catmull_rom')
    records = list(result.coords)
    first = records.index((1.0, 0.0, 1.0))
    assert records[first + 1] == (1.0, 0.0, 2.0)


@pytest.mark.parametrize('tolerance', [-1.0, float('nan'), float('inf')])
def test_invalid_tolerance_is_rejected(tolerance: float) -> None:
    line = gm.LineString([(0, 0), (1, 1), (2, 0)])
    with pytest.raises(gm.GeometryError, match='tolerance'):
        line.smooth(tolerance=tolerance)


def test_tolerance_is_one_scalar_for_the_array() -> None:
    line = gm.LineString([(0, 0), (1, 1), (2, 0)])
    values = gm.GeometryArray([line, line])
    assert len(values.smooth(tolerance=np.array(0.1))) == 2
    with pytest.raises(gm.GeometryError, match='scalar'):
        values.smooth(tolerance=[0.1, 0.2])
    with pytest.raises(gm.GeometryError, match='scalar'):
        values.smooth(tolerance=np.array([0.1]))


def test_zero_tolerance_keeps_exact_straight_curve() -> None:
    line = gm.LineString([(0, 0), (1, 0), (2, 0)])
    assert list(line.smooth(tolerance=0).coords) == [(0, 0), (2, 0)]


def test_smooth_preserves_space_and_degenerate_inputs() -> None:
    line = gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326, epoch=2020))
    result = line.smooth()
    assert list(result.coords) == list(line.coords)
    assert result.crs == line.crs
    assert result.epoch == line.epoch
    assert gm.Point(1, 2).smooth() == gm.Point(1, 2)

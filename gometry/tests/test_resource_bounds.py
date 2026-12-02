"""Deterministic resource-bound regressions for amplifying operations."""

from __future__ import annotations

import gometry as gm
import pytest


def test_geometry_amplification_returns_errors_before_allocation() -> None:
    line = gm.LineString([(0.0, 0.0), (1.0, 0.0)])
    with pytest.raises(gm.ResourceLimitError, match='max_length') as output_limit:
        line.segmentize(float.fromhex('0x0.0000000000001p-1022'))
    assert (
        output_limit.value.code,
        output_limit.value.operation,
        output_limit.value.parameter,
    ) == ('output_limit', 'segmentize', 'max_length')
    assert output_limit.value.produced > output_limit.value.limit
    with pytest.raises(gm.ResourceLimitError, match='count'):
        line.sample_points(16_000_001, seed=0)
    with pytest.raises(gm.ResourceLimitError, match='count'):
        line.line_interpolate(count=16_000_001)


def test_h3_fanout_and_traversal_have_explicit_output_budgets() -> None:
    cell = gm.H3Cell(0.0, 0.0, resolution=0)
    assert len(cell.children(2)) == cell.children_count(2)
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        cell.grid_disk(1_000, max_cells=100)


def test_cell_array_neighbors_cross_the_old_ragged_collector_limit() -> None:
    """Ragged cell output is governed by allocation, not a hidden cell cap."""
    cell = gm.H3Cell(13.4, 52.5, resolution=7)
    rows = 167_000
    cells = gm.CellArray([cell] * rows)

    neighbors = cells.neighbors

    assert len(neighbors) == rows
    assert len(neighbors.values) > 1_000_000


def test_constrained_refinement_accepts_zero_angle() -> None:
    polygon = gm.box(0.0, 0.0, 10.0, 10.0)
    result = polygon.triangulate(method='constrained', min_angle=0.0)
    assert sum(triangle.area for triangle in result) == pytest.approx(polygon.area)


@pytest.mark.parametrize('min_angle', [60.0001, 90.0, 180.0])
def test_impossible_planar_angle_has_a_finite_frontier(min_angle: float) -> None:
    polygon = gm.box(0.0, 0.0, 20.0, 2.0)
    result = polygon.triangulate(method='constrained', min_angle=min_angle)
    assert len(result) > 0
    assert sum(triangle.area for triangle in result) == pytest.approx(polygon.area)
    assert all(gm.covered_by(triangle, polygon) for triangle in result)
    assert gm.equals(gm.union_all(result), polygon)


def test_impossible_angle_does_not_starve_area_refinement() -> None:
    polygon = gm.box(0.0, 0.0, 20.0, 20.0)
    baseline = polygon.triangulate(method='constrained')
    result = polygon.triangulate(method='constrained', min_angle=180.0, max_area=25.0)
    assert len(result) > len(baseline)
    assert max(triangle.area for triangle in result) <= 25.0
    assert sum(triangle.area for triangle in result) == pytest.approx(polygon.area)
    assert all(gm.covered_by(triangle, polygon) for triangle in result)
    assert gm.equals(gm.union_all(result), polygon)


def test_unattainable_area_target_keeps_useful_complete_output() -> None:
    polygon = gm.box(0.0, 0.0, 20.0, 20.0)
    baseline = polygon.triangulate(method='constrained')
    result = polygon.triangulate(method='constrained', max_area=1.0e-20)
    assert len(result) > len(baseline)
    assert max(triangle.area for triangle in result) < max(
        triangle.area for triangle in baseline
    )
    assert gm.equals(gm.union_all(result), polygon)
    assert sum(triangle.area for triangle in result) == pytest.approx(polygon.area)

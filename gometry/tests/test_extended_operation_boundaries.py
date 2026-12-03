"""Simple-feature consumers must not silently discard curves or surfaces."""

import gometry as gm
import pytest


def test_aggregate_overlays_require_explicit_linearization() -> None:
    arc = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    point = gm.Point(10, 10)
    rows = gm.GeometryArray([gm.GeometryCollection([arc]), None, point])[[2, 1, 0]]
    for operation in (gm.union_all, gm.intersection_all, gm.symmetric_difference_all):
        for value in (arc, rows, [point, arc]):
            with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
                operation(value)
    for operation in (gm.intersection_all, gm.symmetric_difference_all):
        for value in (arc, rows):
            with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
                operation(value, grid_size=0.125)
        assert operation(rows[:2], grid_size=0.125) == point
    assert gm.union_all(rows[:2]) == point
    assert gm.union_all(rows.linearize()).bounds == (0, 0, 10, 10)


@pytest.mark.parametrize('diagnostics', [False, True])
def test_polygonize_all_linearizes_explicitly(*, diagnostics: bool) -> None:
    arc = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    closing_edge = gm.LineString([(2, 0), (0, 0)])
    rows = gm.GeometryArray([gm.GeometryCollection([arc]), None, closing_edge])[
        [2, 1, 0]
    ]
    for value in (arc, rows):
        with pytest.raises(
            gm.GeometryTypeError, match=r'polygonize_all.*linearize\(\)'
        ):
            gm.polygonize_all(value, diagnostics=diagnostics)
    drawing = rows.linearize(quadrant_segments=1)
    assert len(gm.polygonize_all(drawing)) == 1
    assert gm.polygonize_all(drawing, diagnostics=True).dangles[1] is None


def test_grid_covers_reject_extended_values_but_bounding_cells_do_not() -> None:
    space = gm.Space(crs=4326)
    # The north extremum lies beyond the control points.
    arc = gm.CircularString([(5, 0), (3, 4), (-5, 0)], space=space)
    surface = gm.Triangle([(0, 0), (1, 0), (0, 1)], space=space)
    rows = gm.GeometryArray([gm.GeometryCollection([arc]), None, surface])[[1, 0, 2]]
    for cover, level in (
        (gm.h3_cover, 2),
        (gm.s2_cover, 3),
        (gm.tile_cover, 3),
        (gm.geohash_cover, 2),
    ):
        for value in (arc, surface, rows):
            with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
                cover(value, level)
        assert len(cover(arc.linearize(), level)) > 0
        covered = cover(rows.linearize(), level)
        assert covered[0] is None
        assert len(covered[1]) > 0
    with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
        gm.tile_cover(arc, 3, cell_rule='bbox')
    assert gm.s2_bounding_cell(arc) == gm.s2_bounding_cell(arc.envelope())
    assert gm.tile_bounding_cell(rows[:2]) == gm.tile_bounding_cell(arc)


def test_projected_grid_coverage_reports_the_first_failing_row() -> None:
    space = gm.Space(crs=3857)
    arc = gm.CircularString([(0, 0), (1000, 1000), (2000, 0)], space=space)
    line = gm.LineString([(0, 0), (500000, 500000)], space=space)
    rows = gm.GeometryArray([line, None, arc])
    with pytest.raises(gm.GeometryTypeError, match=r'h3_cover.*linearize\(\)'):
        gm.h3_cover(rows[[1, 2, 0]], 5, max_cells=1)
    with pytest.raises(
        gm.ResourceLimitError, match='covering would exceed max_cells=1'
    ):
        gm.h3_cover(rows, 5, max_cells=1)


def test_collection_area_preserves_curved_surfaces_without_chording() -> None:
    arc = gm.CircularString([(0, 0), (2, 0), (0, 0)])
    circle = gm.CurvePolygon(arc)
    box = gm.box(10, 10, 12, 12)
    nested = gm.GeometryCollection([circle, arc, gm.Point(1, 0)])
    assert nested.area == circle.area
    group = gm.GeometryCollection([circle, nested, box, box])
    assert group.area == circle.area + box.area
    assert gm.GeometryArray([group, None]).area[0] == group.area
    with pytest.raises(gm.GeometryTypeError, match=r'area.*linearize\(\)'):
        _ = gm.GeometryCollection([circle, gm.box(0, 0, 1, 1)]).area


def test_collection_area_unions_straight_sqlmm_patches() -> None:
    triangle = gm.Triangle([(0, 0), (2, 0), (0, 2)])
    tin = gm.TIN([triangle])
    box = gm.box(0, 0, 1, 1)
    patch = gm.CurvePolygon(list(box.exterior.coords))
    group = gm.GeometryCollection([tin, triangle, gm.GeometryCollection([patch]), box])
    assert group.area == triangle.area == 2

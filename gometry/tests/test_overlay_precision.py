"""Installed qualification for operation-scoped joint overlay reconstruction."""

from typing import Literal, cast

import gometry as gm
import pytest


def test_aligned_endpoints_still_reconstruct_an_off_grid_crossing() -> None:
    left = gm.LineString([(0, 0), (4, 4)])
    right = gm.LineString([(0, 2), (4, 1)])
    ordinary = gm.Point(1.6, 1.6)
    assert gm.equals(left & right, ordinary)
    assert gm.equals(gm.intersection(left, right, grid_size=0), ordinary)
    for a, b in [(left, right), (right, left)]:
        hit = gm.intersection(a, b, grid_size=1)
        assert isinstance(hit, gm.Point)
        assert (hit.x, hit.y) == (2.0, 2.0)


def test_tile_tip_retains_an_exact_half_cell_turn_in_batch() -> None:
    tip = gm.Polygon([(1, 3), (3, 1), (1, 2)])
    box = gm.box(2, -8, 4, 4)
    expected = gm.Polygon([(2, 2), (3, 1), (3, 2)])
    assert tip.is_valid and gm.intersection(tip, box).area == 0.25
    rows = gm.GeometryArray([None, tip, tip.reverse()])
    result = gm.intersection(rows, box, grid_size=1)
    assert result[0] is None
    for hit in [result[1], result[2], gm.intersection_all([box, tip], grid_size=1)]:
        assert hit.is_valid and hit.area == 0.5 and gm.equals(hit, expected)


def test_joint_reconstruction_induces_a_contact_not_found_by_separate_rounding() -> (
    None
):
    left = gm.LineString([(0, 0), (5, 2)])
    right = gm.LineString([(2, 1.1), (2, 3)])
    assert (left & right).is_empty
    assert (left.snap_to_grid(1) & right.snap_to_grid(1)).is_empty
    assert gm.equals(gm.intersection(left, right, grid_size=1), gm.Point(2, 1))
    third = gm.LineString([(2, 1), (3, 1)])
    for rows in [(left, right, third), (third, left, right), (right, third, left)]:
        assert gm.equals(gm.intersection_all(rows, grid_size=1), gm.Point(2, 1))


def test_rectangular_shifted_grid_preserves_space_and_source_ordinates() -> None:
    space = gm.Space(crs=3857, epoch=2020)
    point = cast('gm.Point', gm.from_wkt('POINT ZM (1.3 2.4 8 13)', space=space))
    hit = gm.intersection(point, point, grid_size=(2, 3), origin=(0.25, 0.5))
    assert hit.space == space
    assert (hit.x, hit.y, hit.z, hit.m) == (2.25, 3.5, 8, 13)
    with pytest.raises(gm.CRSMismatchError):
        gm.intersection(point, gm.Point(1, 2, space=gm.Space(crs=3857)), grid_size=1)


def test_collapsed_polygon_is_not_a_line_operand() -> None:
    collapsed = gm.box(0.1, 0.1, 0.2, 2.1)
    line = gm.LineString([(0, 0), (0, 2)])
    assert gm.intersection(collapsed, line, grid_size=1).is_empty
    assert gm.equals(gm.union(collapsed, line, grid_size=1), line)
    assert gm.equals(
        gm.intersection(gm.box(-2, 0, 0, 2), gm.box(0, 0, 2, 2), grid_size=1),
        line,
    )


def test_dissolve_keeps_first_present_keys_and_present_empty_groups() -> None:
    space = gm.Space(crs=3857, epoch=2020)
    first, same = ['shared'], ['shared']
    rows = gm.GeometryArray([
        None,
        gm.Point(0.4, 0.4, space=space),
        gm.Point(0.2, 0.1, space=space),
        gm.from_wkt('POINT EMPTY', space=space),
    ])
    output, keys = rows.dissolve([['missing'], first, same, ['empty']], grid_size=1)
    assert keys == [['shared'], ['empty']]
    assert keys[0] is first
    assert output.space == space
    merged = output[0]
    assert merged is not None
    assert gm.equals(merged, gm.Point(0, 0, space=space))
    empty = output[1]
    assert empty is not None
    assert empty.is_empty
    missing, keys = rows[:1].dissolve([first], grid_size=1)
    assert missing.space == space
    assert len(missing) == len(keys) == 0


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_native_aliases_keep_geographic_space(
    model: Literal['chart', 'spherical'],
) -> None:
    space = gm.Space(crs=4326, model=model, epoch=2020)
    left = gm.Point(180, 0, space=space)
    right = gm.Point(-180, 0, space=space)
    assert gm.equals(gm.intersection(left, right, grid_size=(2, 1)), left)


def test_missing_broadcast_rows_do_not_participate_in_grid_selection() -> None:
    box = gm.box(-2, -2, 2, 2)
    rows = gm.GeometryArray([gm.Point(1.4, 0.4), None, gm.Point(0.4, 0.4)])[::-1]
    hits = gm.intersection(box, rows, grid_size=1)
    first, missing, last = hits
    assert first is not None
    assert gm.equals(first, gm.Point(0, 0))
    assert missing is None
    assert last is not None
    assert gm.equals(last, gm.Point(1, 0))


def test_geographic_lattice_obstruction_has_logical_row_and_group_context() -> None:
    space = gm.Space(crs=4326, model='chart')
    valid = gm.Point(0, 4, space=space)
    obstructed = gm.Point(0, 89.75, space=space)
    rows = gm.GeometryArray([obstructed, None, valid])[::-1]
    with pytest.raises(gm.GeometryError) as scalar:
        gm.union(valid, obstructed, grid_size=(1, 10), origin=(0, 4))
    assert type(scalar.value) is gm.GeometryError
    assert scalar.value.code == 'precision_incompatible'
    assert scalar.value.operation == 'union'
    assert scalar.value.row is None
    assert scalar.value.group is None

    with pytest.raises(gm.GeometryError) as indexed:
        gm.union(valid, rows, grid_size=(1, 10), origin=(0, 4))
    assert type(indexed.value) is gm.GeometryError
    assert indexed.value.code == 'precision_incompatible'
    assert indexed.value.operation == 'union'
    assert indexed.value.row == 2
    assert indexed.value.group is None

    class Key:
        def __repr__(self) -> str:
            pytest.fail('a failing dissolve must not render the key')

    with pytest.raises(gm.GeometryError) as grouped:
        rows.dissolve([Key(), Key(), Key()], grid_size=(1, 10), origin=(0, 4))
    assert type(grouped.value) is gm.GeometryError
    assert grouped.value.code == 'precision_incompatible'
    assert grouped.value.operation == 'dissolve'
    assert grouped.value.row is None
    assert grouped.value.group == 1


def test_grid_spacing_axis_cannot_disable_only_half_the_lattice() -> None:
    point = gm.Point(0, 0)
    with pytest.raises(ValueError, match='grid_size'):
        gm.union(point, point, grid_size=(0, 1))


def test_chart_background_survives_grid_difference_and_grouped_union() -> None:
    space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020)
    full = gm.Polygon.full(space=space)
    cutter = gm.Polygon([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)], space=space)
    void = gm.Point(2, 2, space=space)
    outside = gm.Point(6, 2, space=space)
    background = gm.difference(full, cutter, grid_size=1)
    assert background.space == space
    assert not gm.covers(background, void)
    assert gm.contains(background, outside)
    output, keys = gm.GeometryArray([background, outside]).dissolve(
        ['surface'] * 2, grid_size=1
    )
    assert keys == ['surface']
    selected = output[0]
    assert not gm.covers(selected, void)
    assert gm.contains(selected, outside)


def test_chart_crossing_hole_requires_reconstruction_not_input_rejection() -> None:
    # On the left-side convention, the clockwise inner ring excludes the bounded triangle.
    space = gm.Space(crs='OGC:CRS84', model='chart')
    polygon = gm.from_wkt(
        'POLYGON((0.125 0.125,8.125 0.125,8.125 8.125,0.125 8.125,0.125 0.125),'
        '(0.0625 0.25,0.25 0.375,0.375 0.25,0.0625 0.25))',
        space=space,
    )
    line = gm.LineString([(1.25, 1), (5.25, 5)], space=space)
    interior = gm.Point(1, 2, space=space)
    exterior = gm.Point(10, 5, space=space)
    ordinary = polygon | line
    assert not gm.covers(ordinary, gm.Point(0.25, 0.30, space=space))
    assert gm.contains(ordinary, interior)
    assert not gm.covers(ordinary, exterior)
    selected = gm.union(polygon, line, grid_size=1)
    assert gm.contains(selected, gm.Point(0.25, 0.30, space=space))
    assert gm.contains(selected, interior)
    assert not gm.covers(selected, exterior)


def test_point_symmetric_difference_selects_after_reconstruction() -> None:
    left = gm.Point(0.1, 0.1)
    right = gm.Point(0.2, 0.2)
    survivor = gm.Point(2.1, 0.1)
    assert not (left ^ right).is_empty
    assert gm.symmetric_difference(left, right, grid_size=1).is_empty
    assert gm.equals(
        gm.symmetric_difference_all([left, None, survivor, right], grid_size=1),
        gm.Point(2, 0),
    )
    assert gm.equals(gm.union_all([left, right], grid_size=1), gm.Point(0, 0))

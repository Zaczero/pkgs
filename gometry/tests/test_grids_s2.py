"""H3 and S2 discrete global grids — cells, boundaries, coverage,
exact membership predicates, compaction, and antimeridian-aware bounds.
"""

import math
import operator

import gometry as gm
import numpy as np
import pytest


def _assert_seam_within_matches_linear_source(source: gm.Geometry) -> None:
    """``within`` is the exact raw lon/lat source relation, not S2's loop API.

    This is the independently enumerated finite L8 universe of true S2 cells
    wholly inside the stored 179°→181°, -1°→1° linear source. It is pinned by
    token rather than derived from the coverer, sampled points, or a cell's
    four-corner chord proxy; it includes the sub-ULP retained seam sheet.
    """
    overlap = gm.s2_cover(source, level=8, cell_rule='overlap')
    within = gm.s2_cover(source, level=8, cell_rule='within')
    expected = {
        '65545',
        '6554d',
        '6554f',
        '65551',
        '65553',
        '65555',
        '65557',
        '65559',
        '6555b',
        '6ffe3',
        '6ffe5',
        '6ffef',
        '6fff1',
        '6fff7',
        '6fff9',
        '6fffb',
        '6fffd',
        '6ffff',
        '70001',
        '70003',
        '70005',
        '70007',
        '70009',
        '7000f',
        '70011',
        '7001b',
        '7001d',
        '7aaa5',
        '7aaa7',
        '7aaa9',
        '7aaab',
        '7aaad',
        '7aaaf',
        '7aab1',
        '7aab3',
        '7aabb',
    }
    assert len(expected) == 36
    assert '6554d' in expected
    assert expected <= {cell.token for cell in overlap}
    assert {cell.token for cell in within} == expected


def test_s2_point_cell_boundary_and_parent() -> None:
    cell = gm.S2Cell(21.0, 52.0, level=12)
    geometry_cell = gm.S2Cell(gm.Point(21.0, 52.0, space=gm.Space(crs=4326)), level=12)
    projected_cell = gm.S2Cell(
        gm.Point(21.0, 52.0, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=32634, model='planar')
        ),
        level=12,
    )
    cells = gm.s2_cells([21.0, 22.0], [52.0, 53.0], level=12)
    projected_cells = gm.s2_cells([21.0, 22.0], [52.0, 53.0], level=12)
    boundary = cell.polygon
    assert cell.level == 12
    assert int(cell) == cell.id
    assert operator.index(cell) == cell.id
    assert geometry_cell.token == cell.token
    assert projected_cell.token == cell.token
    assert isinstance(cells, gm.CellArray)
    assert [value.token for value in projected_cells] == [
        value.token for value in cells
    ]
    assert len(cells) == 2
    assert all(isinstance(value, gm.S2Cell) for value in cells)
    assert str(cell) == cell.token
    parent = cell.parent(10)
    children = cell.parent(11).children()
    assert parent.level == 10
    assert len(children) == 4
    assert all(value.level == 12 for value in children)
    assert any(value == cell for value in children)
    assert parent.contains(cell)
    assert parent.contains(cell.token)
    assert parent.contains(cell.id)
    assert cell.intersects(parent)
    assert {cell, geometry_cell, parent} == {cell, parent}
    assert hash(cell) == hash(geometry_cell)
    assert cell.center.crs == gm.CRS('OGC:CRS84')
    assert boundary.geometry_type == 'Polygon'
    assert boundary.crs == gm.CRS('OGC:CRS84')
    assert boundary.space.model == 'spherical'
    assert gm.CellArray([cell]).to_polygon().space.model == 'spherical'
    assert (
        gm.CellArray([cell.token], type=gm.S2Cell).polygon[0].to_wkt()
        == boundary.to_wkt()
    )
    assert (
        gm.CellArray([cell.id], type=gm.S2Cell).polygon[0].to_wkt() == boundary.to_wkt()
    )
    with pytest.raises(gm.GeometryError):
        cell.parent(13)
    with pytest.raises(TypeError, match='lat must not be provided'):
        gm.S2Cell(gm.Point(21.0, 52.0, space=gm.Space(crs=4326)), 52.0, level=12)


def test_s2_bounds_coverage_membership() -> None:
    polygon = gm.box(20.99, 51.99, 21.01, 52.01, space=gm.Space(crs=4326))
    coverage = gm.s2_cover(polygon, level=12)
    projected_coverage = gm.s2_cover(
        polygon.to_space(gm.Space(crs=32634, model='planar')), level=12
    )
    assert coverage
    assert [value.token for value in projected_coverage] == [
        value.token for value in coverage
    ]
    assert all(cell.level == 12 for cell in coverage)
    assert coverage[0] in coverage
    assert int(coverage[0]) in coverage
    assert coverage[0].token in coverage
    assert gm.S2Cell(30.0, 52.0, level=12) not in coverage
    assert coverage.polygon.crs == gm.CRS('OGC:CRS84')
    np.testing.assert_array_equal(
        gm.contains(
            polygon, gm.points([21.0, 30.0], [52.0, 52.0], space=gm.Space(crs=4326))
        ),
        [True, False],
    )
    np.testing.assert_array_equal(
        gm.contains(
            polygon.to_space(gm.Space(crs=32634, model='planar')),
            gm.points([21.0, 30.0], [52.0, 52.0], space=gm.Space(crs=4326)).to_space(
                gm.Space(crs=32634, model='planar')
            ),
        ),
        [True, False],
    )
    assert not gm.contains(polygon, gm.Point(30.0, 52.0, space=gm.Space(crs=4326)))
    with pytest.raises(gm.GeometryError):
        gm.s2_cover(gm.box(0, 0, 1, 1), level=1, max_cells=0)


def test_s2_large_adaptive_targets_preserve_level_and_output_policy() -> None:
    class IndexTarget:
        def __init__(self, value: int) -> None:
            self.value = value
            self.calls = 0

        def __index__(self) -> int:
            self.calls += 1
            return self.value

    source = gm.box(40, -10, 50, 10, space=gm.Space(crs=4326))
    # Six faces with 4**4 cells each bound every possible level-4 result.
    refined = gm.s2_cover(source, max_level=4, target_cells=1536, max_cells=None)
    capped = gm.s2_cover(source, max_level=4, target_cells=1536, max_cells=2)
    assert any(cell.level > 0 for cell in refined)
    assert all(cell.level == 0 for cell in capped)
    assert list(refined) != list(capped)

    for limit, expected in ((None, refined), (2, capped)):
        target = IndexTarget(1 << 100)
        actual = gm.s2_cover(source, max_level=4, target_cells=target, max_cells=limit)
        assert list(actual) == list(expected)
        assert target.calls == 1
    groups = gm.s2_cover(
        gm.GeometryArray([source, None]), max_level=4, target_cells=1 << 100
    )
    assert list(groups[0]) == list(refined)
    assert groups[1] is None


def test_s2_adaptive_target_integer_admission_preserves_errors() -> None:
    source = gm.Point(1, 1, space=gm.Space(crs=4326))
    for invalid in (0, -(1 << 100)):
        with pytest.raises(gm.GeometryError, match='target_cells') as excinfo:
            gm.s2_cover(source, target_cells=invalid)
        assert excinfo.value.param == 'target_cells'
        assert excinfo.value.value == invalid
    for invalid in (True, 1.5, None):
        with pytest.raises(TypeError, match='target_cells'):
            gm.s2_cover(source, target_cells=invalid)

    failure = RuntimeError('target provider failed')

    class RaisingTarget:
        def __index__(self) -> int:
            raise failure

    with pytest.raises(RuntimeError, match='target provider failed') as excinfo:
        gm.s2_cover(source, target_cells=RaisingTarget())
    assert excinfo.value is failure
    assert gm.s2_cover(source, level=4, target_cells=8) == gm.s2_cover(source, level=4)
    with pytest.raises(
        gm.GeometryError, match='fixed S2 level cannot be combined with adaptive'
    ):
        gm.s2_cover(source, level=4, target_cells=1 << 100)


def test_s2_membership_is_exact_against_geometry_not_bounds() -> None:
    triangle = gm.Polygon([(0, 0), (10, 0), (0, 10)], space=gm.Space(crs=4326))
    inside = gm.Point(1.0, 1.0, space=gm.Space(crs=4326))
    bbox_only = gm.Point(8.0, 8.0, space=gm.Space(crs=4326))
    assert gm.covers(triangle, inside) is True
    assert gm.covers(triangle, bbox_only) is False
    np.testing.assert_array_equal(
        gm.covers(triangle, gm.GeometryArray([inside, bbox_only])), [True, False]
    )
    edge = gm.Point(5.0, 0.0, space=gm.Space(crs=4326))
    assert gm.covers(triangle, edge) is True
    assert not gm.contains(triangle, edge)
    assert gm.contains(triangle, inside) is True


def test_s2_cell_rule_overlap_is_exact_and_bbox_is_loose() -> None:
    triangle = gm.Polygon([(0, 0), (10, 0), (0, 10)], space=gm.Space(crs=4326))
    overlap = gm.s2_cover(triangle, level=8, cell_rule='overlap')
    bbox = gm.s2_cover(triangle, level=8, cell_rule='bbox')
    bbox_only = gm.S2Cell(8.0, 8.0, level=8)
    assert bbox_only not in overlap
    assert bbox_only in bbox
    assert {cell.token for cell in overlap} < {cell.token for cell in bbox}


def test_s2_coverage_compact_uncompact_round_trip() -> None:
    polygon = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326))
    coverage = gm.s2_cover(polygon, level=10)
    compacted = coverage.compact()
    assert len(compacted) <= len(coverage)
    assert max(c.level for c in compacted) <= max(c.level for c in coverage)
    expanded = compacted.uncompact(10)
    assert {c.token for c in coverage} <= {c.token for c in expanded}
    with pytest.raises(ValueError, match='uncompact level'):
        coverage.uncompact(2)
    assert gm.contains(polygon, gm.Point(21.0, 52.0, space=gm.Space(crs=4326))) is True
    assert gm.contains(polygon, gm.Point(30.0, 52.0, space=gm.Space(crs=4326))) is False


@pytest.mark.parametrize('level', [5, 12, 30])
def test_s2_cover_includes_closed_contacts_of_published_cell(level: int) -> None:
    cell = gm.S2Cell(92.282639, 19.142046, level=level)
    source = cell.polygon
    # This cell is away from face corners: four shared edges and four
    # additional corner contacts. Count actual shared sites, not a halo.
    expected = {cell}
    for neighbor in cell.neighbors:
        assert neighbor is not None
        expected.add(neighbor)
        for diagonal in neighbor.neighbors:
            assert diagonal is not None
            if gm.intersects(source, diagonal.polygon):
                expected.add(diagonal)
    assert len(expected) == 9
    assert set(gm.s2_cover(source, level=level)) == expected
    assert list(gm.s2_cover(source, level=level, cell_rule='within')) == [cell]
    with pytest.raises(gm.ResourceLimitError):
        gm.s2_cover(source, level=level, max_cells=8)


def test_s2_cover_shared_vertex_survives_parent_pruning() -> None:
    space = gm.Space(crs='OGC:CRS84', model='spherical')
    # Platform atan2 can round a published corner one ULP differently.
    # Test the shared vertex itself, not a nearby coordinate from another build.
    vertex = gm.Point(*gm.S2Cell('30a5385').polygon.exterior.coords[0], space=space)
    assert set(gm.s2_cover(vertex, level=12).token) == {
        '30a5385',
        '30a539b',
        '30a538f',
        '30a5391',
    }
    assert len(gm.s2_cover(vertex)) > 0
    # A published corner is not necessarily on the parent's rounded arc.
    corner = gm.Point(*gm.S2Cell('30a4').polygon.exterior.coords[1], space=space)
    assert gm.S2Cell('30a4') in gm.s2_cover(corner, min_level=5, max_level=5)


@pytest.mark.parametrize(
    ('xy', 'level', 'inside', 'outside'),
    [
        ((92.14502451692306, 19.556039037481103), 5, '30ac', '30a4'),
        ((92.14502451692306, 19.556039037481103), 6, '30af', '30a5'),
        ((92.2826390054286, 19.14204591774267), 26, '30a5384762e9e3', '30a5384762e9e5'),
        (
            (92.28263893026633, 19.142045918670778),
            29,
            '30a5384762e9e474',
            '30a5384762e9e38c',
        ),
    ],
)
def test_s2_rounded_rays_do_not_decide_the_side_of_a_curve(
    xy, level, inside, outside
) -> None:
    space = gm.Space(crs=4326, model='spherical')
    point = gm.Point(*xy, space=space)
    assert gm.covers(gm.S2Cell(inside).polygon, point)
    assert not gm.intersects(gm.S2Cell(outside).polygon, point)
    for source in (
        point,
        gm.GeometryCollection([point]),
        gm.LineString([xy, xy], space=space),
    ):
        assert gm.s2_cover(source, level, max_cells=1).token == [inside]
    assert gm.s2_cover(point, min_level=1, max_level=level, max_cells=1).token == [
        inside
    ]


def test_s2_rounded_corner_reappears_beyond_disjoint_parent() -> None:
    space = gm.Space(crs=4326, model='spherical')
    corner = gm.Point(92.28263893026633, 19.142045918670778, space=space)
    other = gm.Point(92.28273837007404, 19.141207643180653, space=space)
    fine = gm.s2_cover(corner, 30)
    assert len(fine) == 4 and all(gm.covers(fine.polygon, corner))
    assert list(gm.s2_cover(corner, min_level=29, max_cells=4)) == list(fine)
    assert gm.s2_cover(corner, min_level=1, level_mod=2).token == ['30a5384762e9e474']
    for point in (corner, other):
        coarse = gm.s2_cover(point, max_cells=1)
        assert len(coarse) == 1 and gm.covers(coarse[0].polygon, point)
    sites = gm.MultiPoint([corner, other, corner], space=space)
    cells = gm.s2_cover(sites, target_cells=8, max_cells=8)
    assert len(cells) == len(set(cells)) == 8
    assert all(c.level == 30 for c in cells)
    assert all(any(gm.covers(cells.polygon, point)) for point in (corner, other))
    rows = gm.GeometryArray([corner, None, gm.Point(space=space)])
    groups = gm.s2_cover(rows, max_cells=4)
    assert list(groups[0]) == list(fine) and groups[1] is None and not groups[2]
    with pytest.raises(gm.InvalidGeometryError, match='non-empty'):
        gm.s2_cover(gm.Point(space=space))


def test_s2_rounded_arc_endpoint_and_isolated_component() -> None:
    space = gm.Space(crs=4326, model='spherical')
    start = (92.14502451692306, 19.556039037481103)
    line = gm.LineString([start, (92.14502451692306, 19.5560390375811)], space=space)
    assert not gm.intersects(line, gm.S2Cell('30a4').polygon)
    assert gm.s2_cover(line, 5, max_cells=1).token == ['30ac']
    assert gm.s2_cover(line, max_level=5, target_cells=1).token == ['30ac']
    other = gm.Point(92.28263893026633, 19.142045918670778, space=space)
    mixed = gm.GeometryCollection([other, line])
    cells = gm.s2_cover(mixed, min_level=28, max_cells=8)
    # The line start and the isolated point each touch four level-30 cells.
    assert len(cells) == len(set(cells)) == 8
    assert all(cell.level == 30 for cell in cells)
    assert any(gm.covers(cells.polygon, other))
    assert all(gm.intersects(mixed, cell.polygon) for cell in cells)


def test_s2_refinement_keeps_hidden_parents_but_never_charges_them() -> None:
    space = gm.Space(crs=4326, model='spherical')
    x = 92.14502451692306
    line = gm.LineString([(x, 19.556039037481103), (x, 19.5560390375811)], space=space)
    # One real contact until level 7. A second parent is close enough to
    # contribute at level 8 but is itself disjoint. A cap of one must still
    # get to level 7; running out of frontier scratch must not end the search.
    assert not gm.intersects(gm.S2Cell('30a4').polygon, line)
    coarse = gm.s2_cover(line, min_level=5, max_cells=1)
    assert coarse.token == ['30afc']
    assert gm.covers(coarse[0].polygon, line)
    fine = ['30a55', '30a57', '30af9', '30aff']
    assert all(gm.intersects(gm.S2Cell(token).polygon, line) for token in fine)
    # The entire 3-level step fits or none of it does. An already over-target
    # minimum is legal, and a huge target must not drive up-front allocation.
    options = {'min_level': 5, 'max_level': 8, 'level_mod': 3}
    assert gm.s2_cover(line, target_cells=3, **options).token == ['30ac']
    assert gm.s2_cover(line, max_cells=4, **options).token == fine
    assert (
        gm.s2_cover(line, target_cells=1 << 100, max_cells=None, **options).token
        == fine
    )
    assert gm.s2_cover(line, min_level=8, target_cells=1).token == fine


def test_s2_refinement_replaces_published_interior_without_retaining_its_id() -> None:
    # A polygon covers its own cell, but *not* its widened search loop.
    # Retaining that interior ID along with its children would double-charge.
    cell = gm.S2Cell('30a4')
    source = cell.polygon
    fixed = gm.s2_cover(source, level=6)
    assert len(fixed) == 16
    assert all(gm.intersects(source, key.polygon) for key in fixed)
    refined = gm.s2_cover(
        source, min_level=5, max_level=6, target_cells=16, max_cells=16
    )
    assert list(refined) == list(fixed) and cell not in refined
    coarse = gm.s2_cover(source, min_level=5, max_level=6, target_cells=15)
    assert list(coarse) == list(gm.s2_cover(source, level=5))


def test_s2_rounded_corner_in_west_south_axes() -> None:
    crs = (
        'GEOGCRS["WGS 84 south-west",DATUM["World Geodetic System 1984",'
        'ELLIPSOID["WGS 84",6378137,298.257223563]],'
        'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
        'CS[ellipsoidal,2],AXIS["Longitude",west,ORDER[1]],'
        'AXIS["Latitude",south,ORDER[2]],ANGLEUNIT["degree",0.017453292519943295]]'
    )
    space = gm.Space(crs=crs, model='spherical')
    xy = (-92.14502451692306, -19.556039037481103)
    point = gm.Point(*xy, space=space)
    line = gm.LineString([xy, (xy[0], -19.5560390375811)], space=space)
    area = gm.Polygon([xy, (-92.15, -19.6), (-92.12, -19.6), xy], space=space)
    greenwich = gm.Polygon(
        [(-x, -y) for x, y in area.exterior.coords],
        space=gm.Space(crs=4326, model='spherical'),
    )
    assert not gm.intersects(greenwich, gm.S2Cell('30a4').polygon)
    for source in (point, line, area, greenwich):
        assert gm.s2_cover(source, level=5).token == ['30ac']
        assert gm.s2_cover(source, min_level=2, max_level=5, level_mod=3).token == [
            '30ac'
        ]
    center = gm.S2Cell('30a4').center
    native = gm.Point(-center.x, -center.y, space=space)
    meridian = gm.LineString([(-center.x, -16.9), (-center.x, -19)], space=space)
    assert gm.covers(meridian, native)
    assert gm.s2_cover(meridian, level=5, cell_rule='center').token == ['30a4']


@pytest.mark.parametrize('model', ['planar', 'chart', 'spherical'])
def test_s2_point_owners_at_and_beside_published_edge(model) -> None:
    space = gm.Space(crs=4326, model=model)
    west = gm.Point(math.nextafter(90, 0), 17, space=space)
    edge = gm.Point(90, 17, space=space)
    east = gm.Point(math.nextafter(90, 180), 17, space=space)
    assert gm.s2_cover(west, level=5).token == ['3a0c']
    assert gm.s2_cover(east, level=5).token == ['30a4']
    assert gm.s2_cover(edge, level=5).token == ['30a4', '3a0c']
    duplicate = gm.MultiPoint([edge, edge], space=space)
    assert gm.s2_cover(duplicate, level=5, max_cells=2).token == ['30a4', '3a0c']
    with pytest.raises(gm.ResourceLimitError):
        gm.s2_cover(duplicate, level=5, max_cells=1)
    center = gm.S2Cell('30a4').center
    probes = gm.MultiPoint([(90, 17), (center.x, center.y)], space=space)
    assert gm.s2_cover(probes, level=5, cell_rule='center', max_cells=1).token == [
        '30a4'
    ]


def test_s2_adaptive_near_edge_keeps_a_conforming_cover_under_cap() -> None:
    space = gm.Space(crs=4326, model='spherical')
    x = math.nextafter(90.0, 0.0)
    line = gm.LineString([(x, 16.6), (x, 19.0)], space=space)
    cells = gm.s2_cover(line, min_level=1, max_level=30, level_mod=3, max_cells=1)
    assert len(cells) == 1
    cell = cells[0]
    assert cell is not None and (cell.level - 1) % 3 == 0
    assert gm.covers(cell.polygon, line)


@pytest.mark.parametrize(
    ('longitude', 'expected'),
    [
        (math.nextafter(90, 0), ['3a0c']),
        (90, ['30a4', '3a0c']),
        (math.nextafter(90, 180), ['30a4']),
    ],
)
def test_s2_cover_includes_arc_interior_contact_across_carriers(
    longitude: float, expected: list[str]
) -> None:
    space = gm.Space(crs=4326, model='spherical')
    point = gm.Point(longitude, 17, space=space)
    line = gm.LineString([(longitude, 16.6), (longitude, 19)], space=space)
    for source in (point, gm.GeometryCollection([point]), line):
        assert [
            key
            for key in ('30a4', '3a0c')
            if gm.intersects(source, gm.S2Cell(key).polygon)
        ] == expected
        assert gm.s2_cover(source, level=5).token == expected
        assert (
            gm.s2_cover(source, min_level=2, max_level=5, level_mod=3).token == expected
        )
        assert not gm.s2_cover(source, level=5, cell_rule='center')
        assert not gm.s2_cover(source, level=5, cell_rule='within')
        assert set(expected) <= set(
            gm.s2_cover(source, level=5, cell_rule='bbox').token
        )


def test_s2_aligned_dateline_touches_short_span_but_not_one_ulp_away() -> None:
    space = gm.Space(crs=4326, model='spherical')
    adjacent = gm.S2Cell('574')
    for x, expected in ((180, ['574', '59c']), (math.nextafter(180, 0), ['59c'])):
        source = gm.Polygon(
            [(179, 60), (x, 60), (x, 61), (179, 61), (179, 60)], space=space
        )
        assert gm.intersects(source, adjacent.polygon) is (x == 180)
        assert not gm.covers(source, adjacent.center)
        assert gm.s2_cover(source, level=3).token == expected
        assert (
            gm.s2_cover(source, max_level=3, max_cells=len(expected)).token == expected
        )


def test_s2_aligned_dateline_distinguishes_contact_coverage_and_fringe_holes() -> None:
    space = gm.Space(crs=4326, model='spherical')
    shell = [(179, 60), (180, 60), (180, 61), (179, 61), (179, 60)]
    # The hole is between the external cell edge and the inner search probe.
    # Testing the center and all four corners cannot prove full coverage.
    hole = [
        (179.9999999999, 60.51),
        (179.9999999999, 60.55),
        (179.99999999995, 60.55),
        (179.99999999995, 60.51),
        (179.9999999999, 60.51),
    ]
    inside = gm.S2Cell('59df7f')
    adjacent = gm.S2Cell('5761d5')
    for source, full in (
        (gm.Polygon(shell, space=space), True),
        (gm.Polygon(shell, holes=[hole], space=space), False),
    ):
        assert gm.covers(source, inside.polygon) is full
        assert gm.intersects(source, adjacent.polygon)
        assert not gm.covers(source, adjacent.center)
        overlap = gm.s2_cover(source, 10)
        within = gm.s2_cover(source, 10, cell_rule='within')
        centered = gm.s2_cover(source, 10, cell_rule='center')
        assert inside in overlap and adjacent in overlap
        assert inside in centered and adjacent not in centered
        assert (inside in within) is full and adjacent not in within


def test_s2_spherical_cover_refines_the_normal_arc_not_its_chart_chord() -> None:
    coordinates = [(-45.0, 60.0), (45.0, 60.0)]
    spherical = gm.LineString(coordinates, space=gm.Space(crs=4326, model='spherical'))
    chart = gm.LineString(coordinates, space=gm.Space(crs=4326, model='chart'))
    # The normal arc reaches about 67.79 degrees north at longitude zero;
    # its chart counterpart stays at latitude 60.
    bulge = gm.S2Cell(0.0, 67.7, level=4)
    assert bulge in gm.s2_cover(spherical, level=4, cell_rule='overlap')
    assert bulge not in gm.s2_cover(chart, level=4, cell_rule='overlap')
    assert len(gm.s2_cover(spherical, level=4, cell_rule='within')) == 0


def test_s2_spherical_center_rule_includes_curve_interior() -> None:
    source = gm.LineString(
        [(-10.0, 0.0), (10.0, 0.0)],
        space=gm.Space(crs=4326, model='spherical'),
    )
    centered = gm.s2_cover(source, level=0, cell_rule='center')
    assert list(centered) == [gm.S2Cell(0.0, 0.0, level=0)]


def test_s2_center_rule_uses_original_meridian_at_and_beside_center() -> None:
    space = gm.Space(crs=4326, model='spherical')
    cell = gm.S2Cell('30a4')
    x = cell.center.x
    for longitude in (math.nextafter(x, 0), x, math.nextafter(x, 180)):
        line = gm.LineString([(longitude, 16.9), (longitude, 19)], space=space)
        assert gm.covers(line, cell.center) is (longitude == x)
        expected = [cell] if longitude == x else []
        assert list(gm.s2_cover(line, level=5, cell_rule='center')) == expected
        assert (
            list(
                gm.s2_cover(
                    line, min_level=2, max_level=5, level_mod=3, cell_rule='center'
                )
            )
            == expected
        )


def test_s2_planar_literal_seam_crossing_line_uses_actual_cell_center() -> None:
    planar = gm.Space(crs=4326, model='planar')
    chart = gm.Space(crs=4326, model='chart')
    cell = gm.S2Cell(0.0, 0.0, level=8)
    center = cell.center
    planar_center = gm.Point(center.x, center.y, space=planar)
    chart_center = gm.Point(center.x, center.y, space=chart)
    literal = gm.LineString([(170.0, center.y), (-170.0, center.y)], space=planar)
    seam = gm.LineString([(170.0, center.y), (-170.0, center.y)], space=chart)

    assert gm.covers(literal, planar_center)
    assert not gm.covers(seam, chart_center)
    assert cell in gm.s2_cover(literal, level=8, cell_rule='center')
    assert cell not in gm.s2_cover(seam, level=8, cell_rule='center')


def test_s2_planar_lap_alias_point_and_full_use_selected_source() -> None:
    planar = gm.Space(crs=4326, model='planar')
    chart = gm.Space(crs=4326, model='chart')
    far_cell = gm.S2Cell(100.0, 0.0, level=4)
    literal_lap = gm.LineString([(0.0, 0.0), (360.0, 0.0)], space=planar)
    chart_alias = gm.LineString([(0.0, 0.0), (360.0, 0.0)], space=chart)
    chart_lap = gm.LineString(
        [(0.0, 0.0), (120.0, 0.0), (240.0, 0.0), (360.0, 0.0)], space=chart
    )

    assert far_cell in gm.s2_cover(literal_lap, level=4, cell_rule='overlap')
    assert far_cell not in gm.s2_cover(chart_alias, level=4, cell_rule='overlap')
    assert far_cell in gm.s2_cover(chart_lap, level=4, cell_rule='overlap')

    owner = gm.S2Cell(0.0, 0.0, level=6)
    distant_point = gm.Point(720.0, 0.0, space=planar)
    assert owner in gm.s2_cover(distant_point, level=6, cell_rule='overlap')


def test_s2_planar_point_closed_owners_reduce_large_aliases_across_carriers() -> None:
    planar = gm.Space(crs=4326, model='planar')
    origin = gm.Point(0.0, 0.0, space=planar)
    longitude_alias = 360.0 * 10**12
    alias = gm.Point(longitude_alias, 0.0, space=planar)
    swapped_alias = gm.Point(0.0, longitude_alias).swap_xy().with_space(planar)
    options = {'level': 20, 'cell_rule': 'overlap', 'max_cells': 16}

    expected = {cell.token for cell in gm.s2_cover(origin, **options)}
    assert expected
    assert {cell.token for cell in gm.s2_cover(alias, **options)} == expected
    assert {cell.token for cell in gm.s2_cover(swapped_alias, **options)} == expected

    covers = gm.s2_cover(
        gm.GeometryArray([origin, None, alias, swapped_alias], space=planar),
        **options,
    )
    assert {cell.token for cell in covers[0]} == expected
    assert covers[1] is None
    assert {cell.token for cell in covers[2]} == expected
    assert {cell.token for cell in covers[3]} == expected


def test_s2_chart_selected_sides_and_holes_use_the_complete_source() -> None:
    chart = gm.Space(crs=4326, model='chart')
    excluded = gm.S2Cell(0.0, 0.0, level=0)
    center = excluded.center
    coordinates = [
        (center.x - 0.1, center.y - 0.1),
        (center.x - 0.1, center.y + 0.1),
        (center.x + 0.1, center.y + 0.1),
        (center.x + 0.1, center.y - 0.1),
        (center.x - 0.1, center.y - 0.1),
    ]
    ring = ', '.join(f'{x!r} {y!r}' for x, y in coordinates)
    reverse_ring = ', '.join(f'{x!r} {y!r}' for x, y in reversed(coordinates))
    large_side = gm.from_wkt(
        f'POLYGON (({ring}))', crs=4326, model='chart', convention='left'
    )
    small_side = gm.from_wkt(
        f'POLYGON (({reverse_ring}))', crs=4326, model='chart', convention='left'
    )
    all_base_cells = {
        cell.token
        for cell in gm.s2_cover(
            gm.Polygon.full(space=chart), level=0, cell_rule='within'
        )
    }
    assert len(all_base_cells) == 6
    assert (
        len(gm.s2_cover(gm.Polygon.full(space=chart), level=0, cell_rule='bbox')) == 6
    )
    assert {
        cell.token for cell in gm.s2_cover(large_side, level=0, cell_rule='within')
    } == (all_base_cells - {excluded.token})
    assert {
        cell.token for cell in gm.s2_cover(small_side, level=0, cell_rule='overlap')
    } == {excluded.token}

    shell = [(-5.0, -5.0), (5.0, -5.0), (5.0, 5.0), (-5.0, 5.0)]
    # The polygon interior is left of both traversals, so the hole is clockwise.
    hole = [(-1.0, -1.0), (-1.0, 1.0), (1.0, 1.0), (1.0, -1.0)]
    holed = gm.Polygon(shell, holes=[hole], space=chart)
    assert holed.is_valid
    assert not gm.covers(holed, gm.Point(0.0, 0.0, space=chart))
    assert gm.covers(holed, gm.Point(3.0, 0.0, space=chart))
    hole_cell = gm.S2Cell(0.0, 0.0, level=8)
    assert hole_cell not in gm.s2_cover(holed, level=8, cell_rule='within')


def test_s2_bbox_keeps_literal_wide_windows_and_spherical_curve_bounds() -> None:
    planar = gm.Space(crs=4326, model='planar')
    literal = gm.LineString([(170.0, 0.0), (-170.0, 0.0)], space=planar)
    central = gm.S2Cell(0.0, 0.0, level=6)
    assert central in gm.s2_cover(literal, level=6, cell_rule='bbox')

    spherical = gm.LineString(
        [(-45.0, 60.0), (45.0, 60.0)],
        space=gm.Space(crs=4326, model='spherical'),
    )
    arc_bulge = gm.S2Cell(0.0, 67.7, level=4)
    assert arc_bulge in gm.s2_cover(spherical, level=4, cell_rule='bbox')


def test_s2_cover_long_horizontal_includes_containing_cells() -> None:
    """Planar lon/lat source edges must not omit cells that intersect them.

    Face 0's true spherical footprint reaches lat -45° at lon 0 while the
    four-corner chord proxy has a southern edge at ≈-35.26°. Spans past
    2*acos(tan(40°)) ≈ 65.91° send both endpoints off face 0 and used to prune
    the entire face-0 subtree via an unsound proxy-negative certificate.
    """
    probe = gm.Point(0.0, -40.0, space=gm.Space(crs=4326))
    for span in (0.01, 1.0, 20.0, 65.9, 66.0, 100.0):
        half = span / 2.0
        source = gm.LineString(
            [(-half, -40.0), (half, -40.0)], space=gm.Space(crs=4326)
        )
        coverage = gm.s2_cover(source, level=10)
        source_tokens = {c.token for c in coverage}
        point_tokens = {c.token for c in gm.s2_cover(probe, level=10)}
        assert gm.contains(source, probe), f'span={span} contains(probe)'
        assert point_tokens <= source_tokens, (
            f'span={span}: probe cells {point_tokens} not subset of cover'
        )
    # Explicit witnesses at the face-0 midpoint cell.
    line100 = gm.LineString([(-50.0, -40.0), (50.0, -40.0)], space=gm.Space(crs=4326))
    assert '1d5' in {c.token for c in gm.s2_cover(line100, level=4)}
    assert '1d4aab' in {c.token for c in gm.s2_cover(line100, level=10)}
    # Collapse was independent of target level.
    for level in range(11):
        cov = gm.s2_cover(line100, level=level)
        tokens = {c.token for c in cov}
        pt = {c.token for c in gm.s2_cover(probe, level=level)}
        assert gm.contains(line100, probe), f'level={level} contains'
        assert pt <= tokens, f'level={level}: {pt} not in cover'


def test_spherical_s2_cover_uses_great_circle_source_for_scalar_and_array() -> None:
    space = gm.Space(crs=4326, model='spherical')
    source = gm.LineString([(-45.0, 30.0), (45.0, 30.0)], space=space)
    midpoint_latitude = math.degrees(
        math.atan2(
            math.sin(math.radians(30.0)),
            math.cos(math.radians(30.0)) * math.cos(math.radians(45.0)),
        )
    )
    probe = gm.Point(0.0, midpoint_latitude, space=space)
    probe_tokens = {cell.token for cell in gm.s2_cover(probe, level=10)}

    scalar = gm.s2_cover(source, level=10)
    assert probe_tokens <= {cell.token for cell in scalar}

    grouped = gm.s2_cover(gm.GeometryArray([source], space=space), level=10)
    assert probe_tokens <= {cell.token for cell in grouped[0]}


def test_s2_cover_collinear_midpoint_is_invariant() -> None:
    """Adding a collinear midpoint must not change the planar cover.

    The pre-fix proxy path treated the two-vertex and densified lines as
    different geometries (414 vs 1274 cells at L10) solely because the extra
    discrete vertex prevented a bad parent-face rejection.
    """
    sparse = gm.LineString([(-50.0, -40.0), (50.0, -40.0)], space=gm.Space(crs=4326))
    dense = gm.LineString(
        [(-50.0, -40.0), (0.0, -40.0), (50.0, -40.0)], space=gm.Space(crs=4326)
    )
    visible: dict[str, set[str]] = {}
    for rule in ('center', 'within', 'overlap', 'bbox'):
        sparse_cells = {
            cell.token for cell in gm.s2_cover(sparse, level=10, cell_rule=rule)
        }
        dense_cells = {
            cell.token for cell in gm.s2_cover(dense, level=10, cell_rule=rule)
        }
        assert sparse_cells == dense_cells, rule
        visible[rule] = sparse_cells
    assert len(visible['overlap']) == 1274


def test_s2_pole_touching_sources_keep_every_pole_owner() -> None:
    """Pole closure may not be undone by non-pole vertex longitude windows."""
    sources = [
        (
            gm.LineString([(-60.0, 80.0), (-60.0, 90.0)], space=gm.Space(crs=4326)),
            gm.Point(-60.0, 90.0, space=gm.Space(crs=4326)),
        ),
        (
            gm.Polygon(
                [(-60.0, 80.0), (0.0, 90.0), (60.0, 80.0), (-60.0, 80.0)],
                space=gm.Space(crs=4326),
            ),
            gm.Point(0.0, 90.0, space=gm.Space(crs=4326)),
        ),
    ]
    for source, pole in sources:
        assert gm.covers(source, pole)
        for level in (0, 4, 8):
            coverage = gm.s2_cover(source, level=level)
            owners = {cell.token for cell in gm.s2_cover(pole, level=level)}
            cells = {cell.token for cell in coverage}
            assert gm.covers(source, pole), f'{source.geometry_type} level={level}'
            assert owners <= cells, (
                f'{source.geometry_type} level={level}: {owners - cells}'
            )


def test_s2_dissolve_closes_over_a_pole_only_when_the_cell_reaches_it() -> None:
    """Pole closure follows the cell boundary rather than a proximity band.

    Cell classification admitted any boundary within 1e-6 degrees — 11 cm — of
    a pole and forced antimeridian closure over it. From level 27 the polar
    cell's own seam-crossing neighbours fall inside that band while stopping
    short of the pole, so their dissolved outline gained a 90-degree vertex the
    cell never reaches while the same cell's direct boundary did not. A cell
    reaches a pole exactly or not at all, so both directions are asserted here.
    """
    pole = gm.Point(0.0, 90.0, space=gm.Space(crs=4326, model='spherical'))
    reaching = gm.S2Cell('5aaaaaaaaab')
    short = gm.S2Cell('5aaaaaaaaaaaaa9')

    assert reaching.polygon.bounds[3] == 90.0
    assert short.polygon.bounds[3] < 90.0
    assert 90.0 - short.polygon.bounds[3] < 1.0e-6

    assert gm.covers(gm.CellArray([reaching]).to_polygon(), pole)
    assert not gm.covers(gm.CellArray([short]).to_polygon(), pole)
    assert not gm.covers(short.polygon, pole)


def _s2_pole_shape_family(latitude: float, longitude: float) -> dict[str, gm.Geometry]:
    """Every grid carrier of one physical pole, including one-member wrappers."""
    near = 80.0 if latitude > 0.0 else -80.0
    line = [(longitude - 10.0, latitude), (longitude + 10.0, latitude)]
    cap = [
        (longitude - 10.0, near),
        (longitude + 10.0, near),
        (longitude + 10.0, latitude),
        (longitude - 10.0, latitude),
    ]
    point = gm.Point(longitude, latitude, space=gm.Space(crs=4326))
    single_line = gm.LineString(line, space=gm.Space(crs=4326))
    polygon = gm.Polygon(cap, space=gm.Space(crs=4326))
    return {
        'point': point,
        'line': single_line,
        'multi_point': gm.MultiPoint([(longitude, latitude)], space=gm.Space(crs=4326)),
        'multi_line': gm.MultiLineString([line], space=gm.Space(crs=4326)),
        'polygon': polygon,
        'multi_polygon': gm.MultiPolygon([cap], space=gm.Space(crs=4326)),
        'collection': gm.GeometryCollection([polygon], space=gm.Space(crs=4326)),
    }


def test_s2_pole_normalization_and_one_member_decomposition_are_closed() -> None:
    """Every accepted pole spelling shares one canonical source everywhere.

    The outer-ULP carrier is the regression: before construction, certificates,
    and membership all used the same normalized source, S2 could emit no cells
    while the resulting empty coverage claimed to cover its input.  The matrix
    includes all source kinds, every visible rule, both hemispheres, both ULP
    neighbours, and a depth sweep; one-member aggregate rows must be identical
    to their atomic counterpart rather than merely approximately equivalent.
    """
    atomic = {
        'point': 'point',
        'line': 'line',
        'multi_point': 'point',
        'multi_line': 'line',
        'polygon': 'polygon',
        'multi_polygon': 'polygon',
        'collection': 'polygon',
    }
    for pole in (90.0, -90.0):
        for latitude in (
            math.nextafter(pole, 0.0),
            math.nextafter(pole, math.copysign(math.inf, pole)),
        ):
            actual = _s2_pole_shape_family(latitude, 0.0)
            for name, source in actual.items():
                # The inward neighbour is a distinct stored double; only the
                # representation must disappear.  Compare every container to
                # its atomic component at that *same* latitude rather than
                # accidentally testing a clamp to the exact pole.
                reference = actual[atomic[name]]
                for level in range(5):
                    for rule in ('overlap', 'bbox', 'center', 'within'):
                        coverage = gm.s2_cover(source, level=level, cell_rule=rule)
                        assert {cell.token for cell in coverage} == {
                            cell.token
                            for cell in gm.s2_cover(
                                reference, level=level, cell_rule=rule
                            )
                        }, (pole, latitude, name, level, rule)


def test_s2_bbox_uses_the_same_atomic_union_and_global_budget() -> None:
    """Separated aggregate carriers cannot manufacture their gap's bbox cells."""
    components = (
        gm.Point(-120.0, 20.0, space=gm.Space(crs=4326)),
        gm.Point(120.0, 20.0, space=gm.Space(crs=4326)),
    )
    aggregates = (
        gm.MultiPoint(components, space=gm.Space(crs=4326)),
        gm.MultiLineString(
            [[(-121.0, 20.0), (-120.0, 20.0)], [(120.0, 20.0), (121.0, 20.0)]],
            space=gm.Space(crs=4326),
        ),
        gm.GeometryCollection(components, space=gm.Space(crs=4326)),
    )
    for aggregate in aggregates:
        if isinstance(aggregate, gm.MultiLineString):
            atomic = tuple(
                gm.LineString(line, space=gm.Space(crs=4326))
                for line in [
                    [(-121.0, 20.0), (-120.0, 20.0)],
                    [(120.0, 20.0), (121.0, 20.0)],
                ]
            )
        else:
            atomic = components
        expected = {
            cell.token
            for component in atomic
            for cell in gm.s2_cover(component, level=4, cell_rule='bbox')
        }
        covered = gm.s2_cover(
            aggregate, level=4, cell_rule='bbox', max_cells=len(expected)
        )
        assert {cell.token for cell in covered} == expected
        with pytest.raises(gm.ResourceLimitError, match='max_cells'):
            gm.s2_cover(
                aggregate, level=4, cell_rule='bbox', max_cells=len(expected) - 1
            )


def test_s2_adaptive_bbox_budget_is_global_and_exact_duplicates_are_free() -> None:
    """Adaptive bbox windows share one finite deduplicated output budget."""
    separated = gm.MultiPoint([(0.0, 0.0), (120.0, 0.0)], space=gm.Space(crs=4326))
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        gm.s2_cover(
            separated,
            cell_rule='bbox',
            min_level=0,
            max_level=4,
            target_cells=64,
            max_cells=1,
        )

    covered = gm.s2_cover(
        separated,
        cell_rule='bbox',
        min_level=0,
        max_level=4,
        target_cells=64,
        max_cells=2,
    )
    assert len(covered) == 2
    assert [cell.id for cell in covered] == sorted({cell.id for cell in covered})

    same_cell = gm.MultiPoint(
        [(-75.0, 40.0), (-74.99, 40.01)], space=gm.Space(crs=4326)
    )
    deduplicated = gm.s2_cover(
        same_cell,
        cell_rule='bbox',
        min_level=0,
        max_level=4,
        target_cells=64,
        max_cells=1,
    )
    assert len(deduplicated) == 1


def test_s2_bbox_exact_duplicate_windows_are_idempotent() -> None:
    """Repeated bbox windows do not divide the returned-coverage target."""
    window = gm.LineString([(-10.0, 0.0), (10.0, 0.0)], space=gm.Space(crs=4326))
    repeated = gm.GeometryCollection([window] * 8, space=gm.Space(crs=4326))

    for cover, options in (
        (gm.s2_cover, {'level': 8, 'max_cells': None}),
        (
            gm.s2_cover,
            {
                'min_level': 0,
                'max_level': 30,
                'target_cells': 8,
                'max_cells': None,
            },
        ),
        (
            gm.s2_cover,
            {
                'min_level': 0,
                'max_level': 30,
                'target_cells': 8,
                'max_cells': 1,
            },
        ),
        (
            gm.s2_cover,
            {
                'min_level': 0,
                'max_level': 30,
                'target_cells': 8,
                'max_cells': 8,
            },
        ),
    ):
        single = cover(window, cell_rule='bbox', **options)
        duplicate = cover(repeated, cell_rule='bbox', **options)
        assert [cell.id for cell in duplicate] == [cell.id for cell in single]
        if options['max_cells'] is not None:
            assert len(duplicate) <= options['max_cells']


def test_s2_bbox_exact_window_dedup_preserves_nonidentical_unions() -> None:
    """Only identical query windows collapse; overlap and disjoint sets still union."""
    overlapping = (
        gm.LineString([(0.0, 0.0), (20.0, 0.0)], space=gm.Space(crs=4326)),
        gm.LineString([(10.0, 0.0), (30.0, 0.0)], space=gm.Space(crs=4326)),
    )
    disjoint = (
        gm.LineString([(-30.0, 15.0), (-20.0, 15.0)], space=gm.Space(crs=4326)),
        gm.LineString([(20.0, -15.0), (30.0, -15.0)], space=gm.Space(crs=4326)),
    )

    for name, components, should_overlap in (
        ('overlapping', overlapping, True),
        ('disjoint', disjoint, False),
    ):
        component_ids = [
            {
                cell.id
                for cell in gm.s2_cover(
                    component, level=8, cell_rule='bbox', max_cells=None
                )
            }
            for component in components
        ]
        if should_overlap:
            assert component_ids[0].intersection(component_ids[1]), name
        else:
            assert component_ids[0].isdisjoint(component_ids[1]), name

        aggregate = gm.GeometryCollection(components, space=gm.Space(crs=4326))
        actual = gm.s2_cover(aggregate, level=8, cell_rule='bbox', max_cells=None)
        assert [cell.id for cell in actual] == sorted(
            component_ids[0] | component_ids[1]
        )


def test_s2_cover_superset_invariant_over_handwritten_corpus() -> None:
    """Every source point must lie in some returned cell.

    The source predicate can hold even when a discrete cell set omits the
    containing cell; this test pins that defect class.
    """
    level = 8
    chart = gm.Space(crs=4326, model='chart')
    corpus: list[tuple[gm.Geometry, list[gm.Point]]] = [
        (
            gm.LineString([(10.0, 20.0), (12.0, 20.0)], space=gm.Space(crs=4326)),
            [
                gm.Point(10.0, 20.0, space=gm.Space(crs=4326)),
                gm.Point(11.0, 20.0, space=gm.Space(crs=4326)),
                gm.Point(12.0, 20.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.LineString([(-50.0, -40.0), (50.0, -40.0)], space=gm.Space(crs=4326)),
            [
                gm.Point(-50.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(-25.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(0.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(25.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(50.0, -40.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.LineString([(-30.0, -10.0), (40.0, 25.0)], space=gm.Space(crs=4326)),
            [
                gm.Point(-30.0, -10.0, space=gm.Space(crs=4326)),
                gm.Point(5.0, 7.5, space=gm.Space(crs=4326)),
                gm.Point(40.0, 25.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.LineString([(179.0, 0.0), (-179.0, 0.0)], space=chart),
            [
                gm.Point(179.0, 0.0, space=chart),
                gm.Point(180.0, 0.0, space=chart),
                gm.Point(-180.0, 0.0, space=chart),
                gm.Point(-179.0, 0.0, space=chart),
            ],
        ),
        (
            gm.LineString([(0.0, 80.0), (10.0, 85.0)], space=gm.Space(crs=4326)),
            [
                gm.Point(0.0, 80.0, space=gm.Space(crs=4326)),
                gm.Point(5.0, 82.5, space=gm.Space(crs=4326)),
                gm.Point(10.0, 85.0, space=gm.Space(crs=4326)),
            ],
        ),
        (
            gm.Polygon(
                [
                    (-10.0, -50.0),
                    (10.0, -50.0),
                    (10.0, -30.0),
                    (-10.0, -30.0),
                    (-10.0, -50.0),
                ],
                space=gm.Space(crs=4326),
            ),
            [
                gm.Point(0.0, -40.0, space=gm.Space(crs=4326)),
                gm.Point(-10.0, -50.0, space=gm.Space(crs=4326)),
                gm.Point(10.0, -30.0, space=gm.Space(crs=4326)),
            ],
        ),
    ]
    for source, probes in corpus:
        coverage = gm.s2_cover(source, level=level)
        for probe in probes:
            assert gm.covers(source, probe), f'{source!r} covers {probe!r}'
            # Construct the closed S2 owner independently
            # from the stored probe and demand an emitted ancestor; removing
            # that owner leaves the source predicate true but fails here.
            owner = gm.S2Cell(probe, level=level)
            assert any(cell.contains(owner) for cell in coverage), (
                f'{source!r} has no emitted level-{level} owner for {probe!r}'
            )


@pytest.mark.parametrize(
    ('longitude', 'latitude', 'expected_level_2'),
    [
        (0.0, 0.0, {'05', '0f', '11', '1b'}),
        (90.0, 0.0, {'25', '2f', '31', '3b'}),
        (-90.0, 0.0, {'85', '8f', '91', '9b'}),
        (180.0, 0.0, {'65', '6f', '71', '7b'}),
        (37.0, 90.0, {'45', '4f', '51', '5b'}),
        (-37.0, -90.0, {'a5', 'af', 'b1', 'bb'}),
    ],
)
def test_s2_closed_point_owners_are_independent_of_source_representation(
    longitude: float,
    latitude: float,
    expected_level_2: set[str],
) -> None:
    """Hard-coded cube-seam/pole owners; never ask the Point coverer for them.

    The literal L2 owner sets are the independent oracle; the same equality
    is checked at neighbouring levels and through every one-member public
    carrier.  Whether an implementation shares an internal point owner is
    deliberately irrelevant to this public oracle.
    """
    point = gm.Point(longitude, latitude, space=gm.Space(crs=4326))
    sources = [
        point,
        gm.MultiPoint([point], space=gm.Space(crs=4326)),
        gm.GeometryCollection([point], space=gm.Space(crs=4326)),
        gm.LineString(
            [(longitude, latitude), (longitude, latitude)], space=gm.Space(crs=4326)
        ),
    ]
    for level in (1, 2, 5):
        for rule in ('overlap', 'bbox'):
            token_sets = [
                {
                    cell.token
                    for cell in gm.s2_cover(source, level=level, cell_rule=rule)
                }
                for source in sources
            ]
            assert all(tokens == token_sets[0] for tokens in token_sets[1:])
            if level == 2:
                assert token_sets[0] == expected_level_2


@pytest.mark.parametrize(
    ('longitude', 'latitude', 'expected'),
    [
        (
            37.0,
            math.nextafter(90.0, 0.0),
            {1: {'44'}, 2: {'45'}, 5: {'4554'}},
        ),
        (
            37.0,
            math.nextafter(90.0, math.inf),
            {
                1: {'44', '4c', '54', '5c'},
                2: {'45', '4f', '51', '5b'},
                5: {'4554', '4ffc', '5004', '5aac'},
            },
        ),
        (
            -37.0,
            math.nextafter(-90.0, 0.0),
            {1: {'bc'}, 2: {'bb'}, 5: {'baac'}},
        ),
        (
            -37.0,
            math.nextafter(-90.0, -math.inf),
            {
                1: {'a4', 'ac', 'b4', 'bc'},
                2: {'a5', 'af', 'b1', 'bb'},
                5: {'a554', 'affc', 'b004', 'baac'},
            },
        ),
    ],
)
def test_s2_pole_ulp_point_owners_match_literal_closed_cell_oracles(
    longitude: float,
    latitude: float,
    expected: dict[int, set[str]],
) -> None:
    """ULP-neighbour ownership is literal, not another call into the coverer.

    Both signs of the inward and outward ULP are material: the stored double
    on one side is a single interior owner, while the other is normalized to
    the closed pole and owns four face cells.  `center` and `within` correctly
    remain empty for all point-like carriers; overlap/bbox must emit exactly
    the hard-coded S2 tokens at each level.
    """
    point = gm.Point(longitude, latitude, space=gm.Space(crs=4326))
    sources = (
        point,
        gm.MultiPoint([point], space=gm.Space(crs=4326)),
        gm.GeometryCollection([point], space=gm.Space(crs=4326)),
        gm.LineString(
            [(longitude, latitude), (longitude, latitude)], space=gm.Space(crs=4326)
        ),
    )
    for source in sources:
        for level, overlap_bbox in expected.items():
            for rule in ('overlap', 'bbox', 'center', 'within'):
                actual = {
                    cell.token
                    for cell in gm.s2_cover(source, level=level, cell_rule=rule)
                }
                assert actual == (
                    overlap_bbox if rule in {'overlap', 'bbox'} else set()
                )


def test_s2_coverage_matches_chart_semantics_at_the_seam() -> None:
    chart = gm.Space(crs=4326, model='chart')
    line = gm.LineString([(179.0, -1.0), (-179.0, 1.0)], space=chart)
    coverage = gm.s2_cover(line, level=6, max_cells=16)
    world = gm.box(-180, -10, 180, 10, space=chart)
    assert world.is_valid
    world_cells = gm.s2_cover(world, level=6)
    assert gm.S2Cell(0.0, 0.0, level=6) in world_cells
    assert gm.S2Cell(179.5, 0.0, level=6) in world_cells
    assert gm.S2Cell(-179.5, 0.0, level=6) in world_cells
    _ = gm.s2_cover(gm.box(-180, -10, 180, 10, space=chart), level=6)
    assert line.crosses_antimeridian
    assert gm.contains(line, gm.Point(0.0, 0.0056, space=chart)) == gm.intersects(
        line, gm.Point(0.0, 0.0056, space=chart)
    )
    lons = sorted(cell.center.x for cell in coverage)
    assert lons[0] < -170 and lons[-1] > 170
    seam = gm.box(179.5, -1.0, -179.5, 1.0, space=chart)
    seam_lons = [cell.center.x for cell in gm.s2_cover(seam, level=6)]
    assert any(lon > 170 for lon in seam_lons)
    assert any(lon < -170 for lon in seam_lons)
    assert all(abs(lon) > 170 for lon in seam_lons)
    np.testing.assert_array_equal(
        gm.covers(
            world,
            gm.points([0.0, 179.5, -179.5], [0.0, 0.0, 0.0], space=chart),
        ),
        [True, True, True],
    )
    np.testing.assert_array_equal(
        gm.contains(
            world,
            gm.points([0.0, 179.5, -179.5], [0.0, 0.0, 0.0], space=chart),
        ),
        [True, True, True],
    )
    np.testing.assert_array_equal(
        gm.covers(
            gm.box(-180, -10, 180, 10, space=chart),
            gm.points([0.0, 179.5, -179.5], [0.0, 0.0, 0.0], space=chart),
        ),
        [True, True, True],
    )


def test_s2_seam_box_covers_the_seam_not_the_world() -> None:
    chart = gm.Space(crs=4326, model='chart')
    narrow = gm.box(170, -10, -170, 10, space=chart)
    world = gm.box(-180, -10, 180, 10, space=chart)
    narrow_cells = gm.s2_cover(narrow, level=4)
    world_cells = gm.s2_cover(world, level=4)
    assert {c.id for c in narrow_cells} != {c.id for c in world_cells}
    assert all(abs(c.center.x) > 160 for c in narrow_cells)
    np.testing.assert_array_equal(
        gm.covers(
            narrow,
            gm.points([0.0, 179.5, -179.5], [0.0, 0.0, 0.0], space=chart),
        ),
        [False, True, True],
    )


def test_s2_cover_normalizes_raw_crossing_polygon_like_s2sphere() -> None:
    # Unsplit seam rectangle: chart cover is the 64-cell L8 seam set.
    chart = gm.Space(crs=4326, model='chart')
    seam = gm.Polygon(
        [(179.0, -1.0), (-179.0, -1.0), (-179.0, 1.0), (179.0, 1.0)],
        space=chart,
    )
    split = seam.to_space(gm.Space(crs=4326, model='planar'))
    coverage = gm.s2_cover(seam, level=8)
    assert len(coverage) == 64
    assert all(abs(cell.center.x) > 170 for cell in coverage)
    for point, expected in (
        (gm.Point(179.5, 0.0, space=chart), True),
        (gm.Point(-179.5, 0.0, space=chart), True),
        (gm.Point(0.0, 0.0, space=chart), False),
    ):
        assert gm.contains(seam, point) is expected
        planar_point = point.to_space(gm.Space(crs=4326, model='planar'))
        assert gm.contains(split, planar_point) is expected
        assert gm.intersects(seam, point) is expected
        assert gm.intersects(split, planar_point) is expected


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_s2_bounding_cell_uses_selected_interior(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    point = gm.Point(10, 10, space=space)
    full = gm.Polygon.full(space=space)
    clockwise = gm.Polygon([(10, 10), (10, 11), (11, 11), (11, 10)])
    complement = clockwise.with_space(space, interior='left')
    assert gm.covers(complement, gm.Point(-170, -10, space=space))
    for source in (
        full,
        gm.GeometryCollection([full, point]),
        gm.GeometryArray([full, None, point]),
        complement,
        gm.GeometryArray([None, complement]),
    ):
        with pytest.raises(gm.GeometryError, match='no single S2'):
            gm.s2_bounding_cell(source)

    small = clockwise.with_space(space, interior='smaller')
    assert gm.s2_bounding_cell(small).token == '11'
    assert gm.s2_bounding_cell(gm.GeometryArray([None, small])) == gm.s2_bounding_cell(
        small
    )


def test_s2_bounding_cell_keeps_the_literal_planar_span() -> None:
    planar = gm.Space(crs=4326, model='planar')
    turn = gm.LineString([(190, 10), (550, 10)], space=planar)
    long = gm.LineString([(-179, 10), (179, 10)], space=planar)
    for source in (turn, long, gm.GeometryArray([None, turn])):
        with pytest.raises(gm.GeometryError, match='no single S2'):
            gm.s2_bounding_cell(source)

    # A complete turn can fit a polar face. A pair of isolated aliases
    # occupies a single site, unlike the segment joining them.
    polar = gm.LineString([(190, 84), (550, 84)], space=planar)
    assert gm.s2_bounding_cell(polar).token == '5'
    aliases = gm.MultiPoint([(190, 10), (550, 10)], space=planar)
    assert gm.s2_bounding_cell(aliases) == gm.S2Cell(-170, 10, level=30)
    tight = gm.LineString([(190, 10), (191, 10)], space=planar)
    assert gm.s2_bounding_cell(tight) == gm.s2_bounding_cell((-170, 10, -169, 10))
    wrapped = gm.LineString([(179, 10), (181, 10)], space=planar)
    assert gm.s2_bounding_cell(wrapped).token == '7'


def test_s2_bounding_cell_keeps_tight_selected_regions() -> None:
    sphere = gm.Space(crs=4326, model='spherical')
    # Full longitude need not mean Full area. A seam crossing need not span
    # two faces, and a small shell near the cube corner need not fill a face.
    cap = gm.Polygon([(-135, 84), (-45, 84), (45, 84), (135, 84)], space=sphere)
    seam = gm.Polygon([(179, 10), (-179, 10), (-179, 11), (179, 11)], space=sphere)
    near = gm.Polygon(
        [(44.98, 35), (44.99, 35), (44.99, 35.01), (44.98, 35.01)], space=sphere
    )
    for source, token in ((cap, '5'), (seam, '7'), (near, '15555fc')):
        cell = gm.s2_bounding_cell(source)
        assert cell.token == token
        assert gm.covers(cell.polygon, source)


def test_s2_bounding_cell_point_aggregates_use_bbox_path() -> None:
    """Multi-point aggregates share the R18 bbox path (not leaf-LCA).

    Oracle repros: leaf-LCA was non-containing / over-rejecting; bbox path
    matches bounds/box and contains inset envelope probes.
    """
    # Repro 1: leaf-LCA 'a8eb4'/L7 missed the inset bbox point; bbox → L6.
    mp1 = gm.MultiPoint([(170.0, -60.0), (170.2, -59.8)], space=gm.Space(crs=4326))
    box1 = gm.box(170.0, -60.0, 170.2, -59.8, space=gm.Space(crs=4326))
    cell1 = gm.s2_bounding_cell(mp1)
    assert cell1 == gm.s2_bounding_cell(box1)
    assert cell1.token == 'a8eb'
    assert cell1.level == 6
    assert cell1 == gm.s2_bounding_cell(
        gm.GeometryCollection(
            [
                gm.Point(170.0, -60.0, space=gm.Space(crs=4326)),
                gm.Point(170.2, -59.8, space=gm.Space(crs=4326)),
            ],
            space=gm.Space(crs=4326),
        )
    )
    assert cell1 == gm.s2_bounding_cell(
        gm.GeometryArray([
            gm.Point(170.0, -60.0, space=gm.Space(crs=4326)),
            gm.Point(170.2, -59.8, space=gm.Space(crs=4326)),
        ])
    )
    inset = gm.Point(170.02, -59.82, space=gm.Space(crs=4326, model='spherical'))
    assert cell1.contains(gm.S2Cell(inset.x, inset.y, level=30)) or gm.covers(
        cell1.polygon, inset
    )

    # Repro 2: leaf-LCA multi-face raise; face root '3' closed-contains bbox.
    mp2 = gm.MultiPoint([(45.0, -20.0), (45.2, -19.8)], space=gm.Space(crs=4326))
    box2 = gm.box(45.0, -20.0, 45.2, -19.8, space=gm.Space(crs=4326))
    cell2 = gm.s2_bounding_cell(mp2)
    assert cell2 == gm.s2_bounding_cell(box2)
    assert cell2.token == '3'
    assert cell2.level == 0

    # Single point still exact L30 leaf.
    pt = gm.Point(13.4, 52.5, space=gm.Space(crs=4326))
    leaf = gm.s2_bounding_cell(pt)
    assert leaf.level == 30
    assert leaf == gm.S2Cell(13.4, 52.5, level=30)

    # Soundness matrix: multipoint ≡ box; inset center contained when same face.
    for minx, miny, size in (
        (0.0, 0.0, 0.2),
        (13.4, 52.5, 0.01),
        (170.0, -60.0, 0.2),
        (45.0, -20.0, 0.2),
        (-40.0, 10.0, 1.0),
    ):
        maxx, maxy = minx + size, miny + size
        mp = gm.MultiPoint([(minx, miny), (maxx, maxy)], space=gm.Space(crs=4326))
        bx = gm.box(minx, miny, maxx, maxy, space=gm.Space(crs=4326))
        got = gm.s2_bounding_cell(mp)
        assert got == gm.s2_bounding_cell(bx), (minx, miny, size, got.token)
        cx, cy = (minx + maxx) / 2.0, (miny + maxy) / 2.0
        probe = gm.S2Cell(cx, cy, level=30)
        if probe.token[0] == got.token[0] or got.level == 0:
            assert got.contains(probe) or gm.covers(
                got.polygon,
                gm.Point(cx, cy, space=gm.Space(crs=4326, model='spherical')),
            ), (got.token, cx, cy)


def test_s2_bounding_cell_single_point_uses_canonical_seam_owner() -> None:
    expected = '7000000000000001'
    cells = []
    for lon in (-180.0, 180.0):
        point = gm.Point(lon, 0.0, space=gm.Space(crs=4326))
        cells.extend([
            gm.s2_bounding_cell(point),
            gm.s2_bounding_cell(gm.GeometryCollection([point])),
            gm.s2_bounding_cell(gm.GeometryArray([None, point, None])),
        ])
    assert {cell.token for cell in cells} == {expected}
    assert {cell.level for cell in cells} == {30}

    # Nearby physical points remain distinct from the seam owner.
    west = gm.s2_bounding_cell(gm.Point(-179.9, 0.0, space=gm.Space(crs=4326)))
    east = gm.s2_bounding_cell(gm.Point(179.9, 0.0, space=gm.Space(crs=4326)))
    assert west != east
    assert west.level == east.level == 30

    ordinary = gm.s2_bounding_cell(gm.Point(13.4, 52.5, space=gm.Space(crs=4326)))
    assert ordinary.level == 30

    poles = [
        gm.s2_bounding_cell(gm.Point(lon, 90.0, space=gm.Space(crs=4326)))
        for lon in (-180.0, 0.0, 180.0)
    ]
    assert all(cell == poles[0] for cell in poles)


def test_s2_bounding_cell_keeps_one_vs_two_point_occurrence_paths() -> None:
    point = gm.Point(13.4, 52.5, space=gm.Space(crs=4326))
    one = gm.GeometryCollection([point])
    two = gm.GeometryCollection([one, one])

    single = gm.s2_bounding_cell(one)
    repeated = gm.s2_bounding_cell(two)

    assert single.level == 30
    assert repeated.level == 30
    assert repeated == single


def test_s2_bounding_cell_cube_vertex_microbox_never_non_containing() -> None:
    """Cube-vertex 1e-4° boxes: containing cell or multi-face raise (never non-contain).

    Oracle repro: absolute closed-halfspace EPS false-accepted face root ``7``
    for ``[-180,-45,-179.9999,-44.9999]`` while an interior probe mapped to
    another face. Relative halfspace slack rejects that face; multi-face raise
    is sound. Sweep the eight cube-edge midpoints at ±45° lat.
    """
    # Repro: multi-face raise (no single face closed-contains the envelope).
    with pytest.raises(gm.GeometryError, match='no single S2 cell'):
        gm.s2_bounding_cell([-180.0, -45.0, -179.9999, -44.9999])

    non_containing = 0
    raised = 0
    ok = 0
    for lon in (-180.0, -90.0, 0.0, 90.0):
        for lat in (-45.0, 45.0):
            minx, miny = lon, lat
            maxx, maxy = lon + 1e-4, lat + 1e-4
            if maxx > 180.0:
                minx, maxx = lon - 1e-4, lon
            if maxy > 90.0:
                miny, maxy = lat - 1e-4, lat
            try:
                cell = gm.s2_bounding_cell([minx, miny, maxx, maxy])
            except gm.GeometryError as exc:
                if 'no single S2 cell' not in str(exc):
                    raise
                raised += 1
                continue
            miss = 0
            for i in range(1, 10):
                for j in range(1, 10):
                    x = minx + (maxx - minx) * i / 10.0
                    y = miny + (maxy - miny) * j / 10.0
                    leaf = gm.S2Cell(x, y, level=30)
                    if not (
                        cell.contains(leaf)
                        or gm.covers(
                            cell.polygon,
                            gm.Point(x, y, space=gm.Space(crs=4326, model='spherical')),
                        )
                    ):
                        miss += 1
            if miss:
                non_containing += 1
            else:
                ok += 1
    assert non_containing == 0, (ok, raised, non_containing)
    assert ok + raised == 8
    # Point path stays exact L30.
    assert (
        gm.s2_bounding_cell(gm.Point(13.4, 52.5, space=gm.Space(crs=4326))).level == 30
    )


def test_s2_bounding_cell_signed_zero_bbox_is_level30_leaf() -> None:
    """Signed-zero point bbox uses plain ==, not to_bits (regression).

    ``to_bits`` treated ``-0.0`` ≠ ``+0.0``, so ``[-0.0,0,0,0]`` missed the
    point-degenerate path and returned a face root (level 0) while
    ``[0,0,0,0]`` correctly returned the level-30 leaf.
    """
    pos = gm.s2_bounding_cell([0.0, 0.0, 0.0, 0.0])
    neg = gm.s2_bounding_cell([-0.0, 0.0, 0.0, 0.0])
    assert pos == neg
    assert pos.level == 30
    assert neg.level == 30
    assert pos == gm.S2Cell(0.0, 0.0, level=30)

    # Point-degenerate with a -0.0 ordinate on one axis only.
    mixed = gm.s2_bounding_cell([-0.0, 1.0, 0.0, 1.0])
    plain = gm.s2_bounding_cell([0.0, 1.0, 0.0, 1.0])
    assert mixed == plain
    assert mixed.level == 30
    assert mixed == gm.S2Cell(0.0, 1.0, level=30)


def test_s2_cover_partial_polar_overlap_fails_open_without_vertex_negative() -> None:
    """Partial-lon polar bounds retain ambiguous closed polar wedges.

    A full-longitude ``rect_bound`` is a sound outer bound, while four non-pole
    vertices are not a negative certificate. The ambiguous level-4 wedges stay
    in the overlap cover rather than being silently pruned.

    Antimeridian-touching partial polar boxes must still cover cells that meet
    the shared ±180 meridian (east spelling ``box(170,80,180,85)`` includes L4
    parents of corners at lon=180: ``507``/``501``), matching the west spelling.
    """
    chart = gm.Space(crs=4326, model='chart')
    partial = gm.box(0.0, 80.0, 10.0, 85.0, space=chart)
    tokens = {c.token for c in gm.s2_cover(partial, level=4, cell_rule='overlap')}
    assert tokens == {'455', '457', '4f9', '4ff', '501', '5ab'}

    # East vs west antimeridian spellings: shared ±180 must keep seam cells.
    east = gm.box(170.0, 80.0, 180.0, 85.0, space=chart)
    west = gm.box(-180.0, 80.0, -170.0, 85.0, space=chart)
    east_tok = {c.token for c in gm.s2_cover(east, level=4, cell_rule='overlap')}
    west_tok = {c.token for c in gm.s2_cover(west, level=4, cell_rule='overlap')}
    # L4 parents of corners (180,80)/(180,85) == (-180,80)/(-180,85).
    for lon, lat in ((180.0, 80.0), (180.0, 85.0), (-180.0, 80.0), (-180.0, 85.0)):
        parent = gm.S2Cell(lon, lat, level=30).parent(4)
        assert parent.token in east_tok, (lon, lat, parent.token, east_tok)
        assert parent.token in west_tok, (lon, lat, parent.token, west_tok)
    assert {'501', '507'} <= east_tok
    assert {'501', '507'} <= west_tok

    cap = gm.box(-180.0, 80.0, 180.0, 90.0, space=chart)
    within_l4 = gm.s2_cover(cap, level=4, cell_rule='within')
    assert {c.token for c in within_l4} == {'455', '4ff', '501', '5ab'}
    assert len(gm.s2_cover(cap, level=4, cell_rule='overlap')) == 16
    assert len(gm.s2_cover(cap, level=8, cell_rule='within')) == 2848

    seam = gm.Polygon(
        [(179.0, -1.0), (-179.0, -1.0), (-179.0, 1.0), (179.0, 1.0)],
        space=chart,
    )
    assert len(gm.s2_cover(seam, level=8, cell_rule='overlap')) == 64
    _assert_seam_within_matches_linear_source(seam)

    # Non-polar within: interior ⊆ overlap (Berlin box has interior cells at L12).
    berlin = gm.box(13.3, 52.4, 13.5, 52.6, space=chart)
    b_within = {c.token for c in gm.s2_cover(berlin, level=12, cell_rule='within')}
    b_overlap = {c.token for c in gm.s2_cover(berlin, level=12, cell_rule='overlap')}
    assert b_within
    assert b_within <= b_overlap


def test_s2_cover_within_polar_and_antimeridian_honors_source_geometry() -> None:
    """Within preserves polar interiors and raw antimeridian source edges.

    Outer/overlap fixed-level covers stay at the prior oracles (polar L4 = 16,
    antimeridian L8 = 64).
    """
    chart = gm.Space(crs=4326, model='chart')
    cap = gm.box(-180.0, 80.0, 180.0, 90.0, space=chart)
    within_l4 = gm.s2_cover(cap, level=4, cell_rule='within')
    assert {c.token for c in within_l4} == {'455', '4ff', '501', '5ab'}
    assert len(gm.s2_cover(cap, level=4, cell_rule='overlap')) == 16
    assert len(gm.s2_cover(cap, level=8, cell_rule='within')) == 2848

    seam = gm.Polygon(
        [(179.0, -1.0), (-179.0, -1.0), (-179.0, 1.0), (179.0, 1.0)],
        space=chart,
    )
    assert len(gm.s2_cover(seam, level=8, cell_rule='overlap')) == 64
    _assert_seam_within_matches_linear_source(seam)

    # Non-polar within: interior ⊆ overlap (Berlin box has interior cells at L12).
    berlin = gm.box(13.3, 52.4, 13.5, 52.6, space=chart)
    b_within = {c.token for c in gm.s2_cover(berlin, level=12, cell_rule='within')}
    b_overlap = {c.token for c in gm.s2_cover(berlin, level=12, cell_rule='overlap')}
    assert b_within
    assert b_within <= b_overlap


def test_s2_within_certifies_against_the_complete_component_union() -> None:
    """Two touching components jointly, but not individually, contain a cell."""
    cell = gm.S2Cell(0.0, 0.0, level=6)
    split = cell.center.x
    left = gm.box(-10.0, -10.0, split, 10.0, space=gm.Space(crs=4326))
    right = gm.box(split, -10.0, 10.0, 10.0, space=gm.Space(crs=4326))
    source = gm.MultiPolygon([left, right], space=gm.Space(crs=4326))

    assert cell not in gm.s2_cover(left, level=6, cell_rule='within')
    assert cell not in gm.s2_cover(right, level=6, cell_rule='within')
    assert cell in gm.s2_cover(source, level=6, cell_rule='within')


def test_s2_within_collection_internal_edges_keep_nested_and_seam_cells() -> None:
    """Internal component boundaries do not exclude cells in the closed union."""
    chart = gm.Space(crs=4326, model='chart')
    adjacent = gm.GeometryCollection(
        [
            gm.box(-1.0, -1.0, 0.03, 1.0, space=chart),
            gm.box(0.03, -1.0, 1.0, 1.0, space=chart),
        ],
        space=chart,
    )
    seam_cell = gm.S2Cell(0.03, 0.0, level=12)
    assert seam_cell in gm.s2_cover(adjacent, level=12, cell_rule='within')

    nested = gm.GeometryCollection(
        [
            gm.box(2.0, 2.0, 3.0, 3.0, space=chart),
            gm.box(2.51, 2.45, 2.55, 2.56, space=chart),
        ],
        space=chart,
    )
    nested_cell = gm.S2Cell('1010011')
    assert nested_cell.level == 12
    assert nested_cell in gm.s2_cover(nested, level=12, cell_rule='within')


def test_s2_planar_within_composes_the_complete_component_union() -> None:
    space = gm.Space(crs=4326, model='planar')
    cell = gm.S2Cell(0.0, 0.0, level=6)
    split = cell.center.x
    left = gm.box(-10.0, -10.0, split, 10.0, space=space)
    right = gm.box(split, -10.0, 10.0, 10.0, space=space)
    source = gm.GeometryCollection([left, right], space=space)

    assert cell not in gm.s2_cover(left, level=6, cell_rule='within')
    assert cell not in gm.s2_cover(right, level=6, cell_rule='within')
    assert cell in gm.s2_cover(source, level=6, cell_rule='within')


def test_s2_chart_split_seam_line_retains_the_frozen_level_ten_owner() -> None:
    """A live Chart curve split at the seam still covers its known S2 owner."""
    chart = gm.Space(crs=4326, model='chart')
    line = gm.LineString(
        [(179.84375, 13.125), (-179.21875, 14.375)],
        space=chart,
    )

    cells = gm.s2_cover(line, level=10, cell_rule='overlap')
    owner = gm.S2Cell('7b32f3')
    assert owner.level == 10
    assert owner in cells


def test_s2_within_line_is_empty_at_every_level_mod_and_budget() -> None:
    line = gm.LineString([(-50.0, -40.0), (50.0, -40.0)], space=gm.Space(crs=4326))
    for level_mod in (1, 2, 3):
        for max_cells in (None, 1):
            assert not gm.s2_cover(
                line,
                cell_rule='within',
                min_level=0,
                max_level=9,
                level_mod=level_mod,
                max_cells=max_cells,
            )
    for max_cells in (None, 1):
        assert not gm.s2_cover(line, level=8, cell_rule='within', max_cells=max_cells)
    assert gm.s2_cover(line, level=8, cell_rule='overlap')


def test_s2_within_nonpolygon_still_validates_coordinates_and_level() -> None:
    invalid_latitude = gm.LineString(
        [(0.0, 95.0), (1.0, 96.0)], space=gm.Space(crs=4326)
    )
    with pytest.raises(
        gm.InvalidGeometryError, match=r'invalid longitude/latitude \(0, 95\)'
    ):
        gm.s2_cover(invalid_latitude, level=8, cell_rule='within')

    line = gm.LineString([(-1.0, 0.0), (1.0, 0.0)], space=gm.Space(crs=4326))
    with pytest.raises(
        gm.InvalidGeometryError, match=r'invalid longitude/latitude \(0, 95\)'
    ):
        gm.s2_cover(
            gm.GeometryArray([line, invalid_latitude], space=gm.Space(crs=4326)),
            level=8,
            cell_rule='within',
            max_cells=1,
        )
    with pytest.raises(gm.ResourceLimitError, match='max_cells'):
        gm.s2_cover(
            gm.GeometryArray(
                [
                    line,
                    gm.box(-10.0, -10.0, 10.0, 10.0, space=gm.Space(crs=4326)),
                    invalid_latitude,
                ],
                space=gm.Space(crs=4326),
            ),
            level=8,
            cell_rule='within',
            max_cells=1,
        )

    with pytest.raises(gm.GeometryError, match='S2 level'):
        gm.s2_cover(line, level=31, cell_rule='within')


def test_s2_within_keeps_scalar_empty_rejection_and_array_rows() -> None:
    empty = gm.from_wkt('POLYGON EMPTY', crs=4326)
    with pytest.raises(gm.InvalidGeometryError, match='non-empty geometry'):
        gm.s2_cover(empty, level=8, cell_rule='within')

    groups = gm.s2_cover(
        gm.GeometryArray([empty, None], space=gm.Space(crs=4326)),
        level=8,
        cell_rule='within',
    )
    assert isinstance(groups, gm.ListArray)
    assert len(groups) == 2
    assert len(groups[0]) == 0
    assert groups[1] is None


def test_s2_bowtie_cover_keeps_both_filled_lobes() -> None:
    bowtie = gm.Polygon(
        [(0.0, 0.0), (2.0, 2.0), (0.0, 2.0), (2.0, 0.0), (0.0, 0.0)],
        space=gm.Space(crs=4326),
    )
    covering = gm.s2_cover(bowtie, level=8)
    for longitude, latitude in ((0.5, 1.5), (1.5, 0.5)):
        owner = gm.S2Cell(longitude, latitude, level=8)
        assert any(cell.contains(owner) for cell in covering)
    # The L8 lower witness touches the source edge; L9 fits strictly in both lobes.
    within = gm.s2_cover(bowtie, level=9, cell_rule='within')
    for latitude in (0.25, 1.75):
        owner = gm.S2Cell(1.0, latitude, level=9)
        assert owner in within
        west, south, east, north = owner.polygon.bounds
        assert 0.0 < south < north < 2.0
        # The spherical cell's entire envelope fits strictly between the
        # diagonals of its Planar lobe, including curved edge extrema.
        inset = north if latitude < 1.0 else 2.0 - south
        assert inset < west < east < 2.0 - inset


def test_s2_set_utilities_mirror_h3() -> None:
    parent = gm.S2Cell(21.0, 52.0, level=8)
    child = parent.children(10)[0]
    children = gm.CellArray([parent], type=gm.S2Cell).uncompact(10)
    assert len(children) == 16
    assert all(c.level == 10 for c in children)
    assert len(gm.CellArray([parent, child], type=gm.S2Cell).uncompact(10)) == 16
    assert list(children.compact()) == [parent]
    floored = children.compact(9)
    assert len(floored) == 4
    assert all(c.level == 9 for c in floored)
    assert len(children[1:].compact()) > 1
    with pytest.raises(ValueError, match='level'):
        children.uncompact(8)


def test_s2_cell_set_algebra_is_hierarchy_aware() -> None:
    cell = gm.S2Cell(13.4, 52.5, level=10)
    children = cell.children()
    assert list(gm.CellArray([cell]).union(children[:2])) == [cell]
    assert list(children[:2].union(children[2:])) == [cell]
    assert [c.level for c in gm.CellArray([cell]).intersection(children[:2])] == [
        11,
        11,
    ]
    difference = gm.CellArray([cell]).difference(children[:1])
    assert sorted(int(c) for c in difference) == sorted(int(c) for c in children[1:])
    assert list(children[:1].difference(children[1:])) == [children[0]]


def test_s2_to_polygon_handles_the_antimeridian() -> None:
    coverage = gm.s2_cover(gm.Point(180, 0, space=gm.Space(crs=4326)), level=5)
    assert len(coverage) > 0
    outline = coverage.to_polygon()
    assert outline.space.model == 'spherical'
    assert outline.is_valid
    assert outline.geometry_type in ('Polygon', 'MultiPolygon')
    for longitude in (180.0, -180.0, 179.5, -179.5):
        assert gm.covers(outline, gm.Point(longitude, 0.0, space=outline.space))
    for longitude, latitude in ((0.0, 0.0), (170.0, 0.0), (180.0, 10.0)):
        assert not gm.covers(
            outline, gm.Point(longitude, latitude, space=outline.space)
        )


def test_s2_to_polygon_topology_dissolve_conserves_area() -> None:
    cases = [
        gm.s2_cover(
            gm.box(-122.55, 37.7, -122.35, 37.85, space=gm.Space(crs=4326)), level=14
        ),
        gm.s2_cover(gm.box(43, 33, 47, 37, space=gm.Space(crs=4326)), level=9),
        gm.s2_cover(
            gm.from_wkt(
                'POLYGON((-120 35,-110 35,-110 45,-120 45,-120 35),(-117 38,-113 38,-113 42,-117 42,-117 38))',
                crs=4326,
            ),
            level=8,
        ),
        gm.s2_cover(
            gm.from_wkt(
                'MULTIPOLYGON(((-120 35,-118 35,-118 37,-120 37,-120 35)),((-100 40,-98 40,-98 42,-100 42,-100 40)))',
                crs=4326,
            ),
            level=9,
        ),
    ]
    for coverage in cases:
        outline = coverage.to_polygon()
        assert outline.is_valid
        cell_area = sum(cell.area for cell in coverage)
        assert abs(outline.area - cell_area) / cell_area < 0.01


def test_dissolve_is_order_independent_for_all_live_grid_dissolvers() -> None:
    cases = [
        (
            gm.h3_cover(gm.box(0, 0, 2, 2, space=gm.Space(crs=4326)), resolution=4),
            gm.H3Cell,
        ),
        (gm.s2_cover(gm.box(0, 0, 2, 2, space=gm.Space(crs=4326)), level=8), gm.S2Cell),
        (
            gm.geohash_cover(gm.box(0, 0, 2, 2, space=gm.Space(crs=4326)), precision=4),
            gm.GeohashCell,
        ),
        (gm.tile_cover(gm.box(0, 0, 2, 2, space=gm.Space(crs=4326)), zoom=8), gm.Tile),
    ]
    for coverage, cell_type in cases:
        values = list(coverage)
        shuffled = list(reversed(values)) + values[:1]
        canonical = gm.CellArray(values, type=cell_type).to_polygon()
        rebuilt = gm.CellArray(shuffled, type=cell_type).to_polygon()
        assert gm.equals(rebuilt, canonical)

        removed_cell = values[0]
        reduced = gm.CellArray(values[1:], type=cell_type).to_polygon()
        assert gm.contains(canonical, removed_cell.center)
        assert not gm.contains(reduced, removed_cell.center)


def test_mixed_depth_s2_and_rect_outlines_keep_the_parent_cell() -> None:
    parents = [
        (gm.S2Cell(21.0, 52.0, level=5), gm.S2Cell),
        (gm.GeohashCell(21.0, 52.0, precision=3), gm.GeohashCell),
        (gm.Tile(21.0, 52.0, zoom=5), gm.Tile),
    ]
    for parent, cell_type in parents:
        child = parent.children()[0]
        mixed = gm.CellArray([parent, child], type=cell_type)
        assert gm.equals(mixed.to_polygon(), parent.polygon)


@pytest.mark.parametrize(
    ('cover', 'depth'),
    [
        pytest.param(gm.geohash_cover, {'precision': 3}, id='geohash'),
        pytest.param(gm.tile_cover, {'zoom': 3}, id='tile'),
    ],
)
def test_rectangular_to_polygon_keeps_both_sides_of_the_seam(cover, depth) -> None:
    source = gm.box(179.0, -2.0, -179.0, 2.0, space=gm.Space(crs=4326, model='chart'))
    cells = cover(source, max_cells=None, **depth)
    outline = cells.to_polygon()

    assert outline.is_valid
    assert gm.contains(
        outline, gm.Point(179.5, 0.0, space=gm.Space(crs=4326, model='chart'))
    )
    assert gm.contains(
        outline, gm.Point(-179.5, 0.0, space=gm.Space(crs=4326, model='chart'))
    )
    assert not gm.contains(
        outline, gm.Point(0.0, 0.0, space=gm.Space(crs=4326, model='chart'))
    )


def test_s2_to_polygon_pole_caps_preserve_the_selected_pole() -> None:
    for box, latitude in (
        (
            gm.box(-180, -90, 180, -85, space=gm.Space(crs=4326, model='chart')),
            -90.0,
        ),
        (
            gm.box(-180, 85, 180, 90, space=gm.Space(crs=4326, model='chart')),
            90.0,
        ),
        (
            gm.box(-180, 70, 180, 90, space=gm.Space(crs=4326, model='chart')),
            90.0,
        ),
    ):
        for level in (3, 5):
            coverage = gm.s2_cover(box, level=level)
            outline = coverage.to_polygon()
            assert outline.is_valid
            assert outline.space.model == 'spherical'
            assert gm.covers(outline, gm.Point(0.0, latitude, space=outline.space))


@pytest.mark.parametrize(
    ('cell_type', 'cells'),
    [
        pytest.param(
            gm.GeohashCell,
            [
                gm.GeohashCell(2.5, 0.5, precision=1),
                gm.GeohashCell(13.4, 52.5, precision=5),
                gm.GeohashCell(180.0, 0.0, precision=5),
                gm.GeohashCell(179.99999, 80.0, precision=5),
            ],
            id='geohash',
        ),
        pytest.param(
            gm.Tile,
            [
                gm.Tile(x=0, y=0, zoom=0),
                gm.Tile(13.4, 52.5, zoom=8),
                gm.Tile(180.0, 0.0, zoom=8),
                gm.Tile(179.99999, 80.0, zoom=8),
            ],
            id='tile',
        ),
        pytest.param(
            gm.S2Cell,
            [
                gm.S2Cell(13.4, 52.5, level=12),
                gm.S2Cell(180.0, 0.0, level=3),
                gm.S2Cell(0.0, 90.0, level=2),
                gm.S2Cell(0.0, 0.0, level=0),
            ],
            id='s2',
        ),
        pytest.param(
            gm.H3Cell,
            [
                gm.H3Cell(13.4, 52.5, resolution=9),
                gm.H3Cell(180.0, 0.0, resolution=3),
                gm.H3Cell(0.0, 90.0, resolution=2),
            ],
            id='h3',
        ),
    ],
)
def test_cell_areas_match_wgs84_polygon_areas(cell_type, cells) -> None:
    for cell in cells:
        assert cell.area > 0.0
        assert cell.area == pytest.approx(cell.polygon.area, rel=1e-12, abs=0.0)
        assert gm.contains(cell.polygon, cell.center)

    dense = gm.CellArray(cells, type=cell_type)
    np.testing.assert_array_equal(dense.area, [cell.area for cell in cells])

    nullable = gm.CellArray([cells[0], None, cells[-1]], type=cell_type)
    np.testing.assert_array_equal(
        nullable.area[[0, 2]], [cells[0].area, cells[-1].area]
    )
    assert np.isnan(nullable.area[1])

    gathered = nullable[[2, 0]]
    np.testing.assert_array_equal(gathered.area, [cells[-1].area, cells[0].area])


def test_max_resolution_polar_cell_areas_remain_positive() -> None:
    geohash = gm.GeohashCell(179.99999, 89.9999999, precision=12)
    tile = gm.Tile(179.99999, 85.0511287, zoom=29)

    for cell in (geohash, tile):
        assert math.isfinite(cell.area)
        assert cell.area > 0.0


def test_max_resolution_cell_polygons_match_original_endpoint_area_integrals() -> None:
    geohash = gm.GeohashCell(13.4, 52.5, precision=12).polygon
    tile = gm.Tile(179.99999, 85.0511287, zoom=29).polygon
    cases = [
        (
            geohash,
            (
                13.399999737739563,
                52.49999988824129,
                13.40000007301569,
                52.500000055879354,
            ),
            0.0004247322577754908254,
        ),
        (
            tile,
            (
                179.9999899417162,
                85.05112866411389,
                179.99999061226845,
                85.05112872196024,
            ),
            0.00004174148919257805111,
        ),
    ]

    for polygon, bounds, expected in cases:
        assert tuple(polygon.bounds) == bounds
        assert polygon.area == pytest.approx(expected, rel=1e-14, abs=0.0)

    space = geohash.space
    assert space.model == 'chart'
    assert tile.space == space
    expected = [case[2] for case in cases]
    values = gm.GeometryArray([geohash, tile], space=space)
    np.testing.assert_allclose(values.area, expected, rtol=1e-14, atol=0.0)

    nullable = gm.GeometryArray([geohash, None, tile], space=space)
    gathered = nullable[[2, 0]]
    np.testing.assert_allclose(gathered.area, expected[::-1], rtol=1e-14, atol=0.0)
    assert np.isnan(nullable.area[1])

    collection_area = gm.GeometryCollection([geohash, tile], space=space).area
    assert collection_area == pytest.approx(sum(expected), rel=1e-14, abs=0.0)


def test_rect_to_polygon_topology_dissolve_conserves_area() -> None:
    city = gm.box(13.35, 52.475, 13.45, 52.525, space=gm.Space(crs=4326))
    cases = [
        gm.geohash_cover(city, precision=5),
        gm.tile_cover(city, zoom=10),
        gm.geohash_cover(
            gm.from_wkt(
                'POLYGON((-1.5 -1.5,1.5 -1.5,1.5 1.5,-1.5 1.5,-1.5 -1.5),'
                '(-0.5 -0.5,0.5 -0.5,0.5 0.5,-0.5 0.5,-0.5 -0.5))',
                crs=4326,
            ),
            precision=4,
        ),
        gm.tile_cover(
            gm.from_wkt(
                'MULTIPOLYGON(((10 10,11 10,11 11,10 11,10 10)),((20 20,21 20,21 21,20 21,20 20)))',
                crs=4326,
            ),
            zoom=8,
        ),
        gm.geohash_cover(
            gm.box(-180, 86, 180, 90, space=gm.Space(crs=4326)), precision=2
        ),
        gm.geohash_cover(
            gm.box(-180, -90, 180, -86, space=gm.Space(crs=4326)), precision=2
        ),
    ]
    for coverage in cases:
        outline = coverage.to_polygon()
        assert outline.is_valid
        cell_area = sum(cell.area for cell in coverage)
        assert cell_area == pytest.approx(outline.area, rel=1e-12, abs=0.0)
        assert (coverage.compact().to_polygon() ^ outline).area <= 1e-06


def test_rect_cover_compact_uncompact() -> None:
    box = gm.box(13.3, 52.45, 13.5, 52.55, space=gm.Space(crs=4326))
    cases = [
        ('geohash', gm.geohash_cover(box, precision=6), 6),
        ('tiles', gm.tile_cover(box, zoom=12), 12),
    ]
    for _name, coverage, depth in cases:
        compacted = coverage.compact()
        assert len(compacted) <= len(coverage)
        assert (compacted.to_polygon() ^ coverage.to_polygon()).area <= 1e-09
        restored = compacted.uncompact(depth)
        assert set(restored) == set(coverage)
    coarse = gm.geohash_cover(box, precision=5)
    with pytest.raises(gm.GeometryError, match='must be >='):
        coarse.uncompact(4)


def test_s2_coverage_closed_cell_and_partition_properties() -> None:
    seam_point = gm.Point(180, 0, space=gm.Space(crs=4326))
    tokens = {cell.token for cell in gm.s2_cover(seam_point, level=5)}
    # A cube-seam/grid-vertex point has four closed S2 owners.  These are
    # literal independent identities, not derived through the Point coverer.
    assert tokens == {'6554', '6ffc', '7004', '7aac'}
    polygon = gm.Polygon(
        [(20.2, 51.2), (21.8, 51.4), (20.9, 52.8)], space=gm.Space(crs=4326)
    )
    coverage = gm.s2_cover(polygon, level=8)
    outer = {cell.token for cell in coverage}
    assert outer


def test_geohash_and_tile_coverage_classify_exactly() -> None:
    chart = gm.Space(crs=4326, model='chart')
    box = gm.box(13.2, 52.4, 13.6, 52.6, space=chart)
    for coverage, cover_fn, depth_attr in [
        (gm.geohash_cover(box, precision=5), gm.geohash_cover, 'precision'),
        (gm.tile_cover(box, zoom=10), gm.tile_cover, 'zoom'),
    ]:
        depth = {depth_attr: getattr(coverage[0], depth_attr)}
        inter = cover_fn(box, cell_rule='overlap', **depth)
        center = cover_fn(box, cell_rule='center', **depth)
        contain = cover_fn(box, cell_rule='within', **depth)
        assert len(inter) >= len(center) >= len(contain)
        assert all(gm.intersects(box, cell.polygon) for cell in inter)
        assert gm.contains(box, gm.Point(13.4, 52.5, space=chart))
        assert not gm.contains(box, gm.Point(0, 0, space=chart))
        assert gm.contains(box, x=13.4, y=52.5)
        np.testing.assert_array_equal(
            gm.contains(box, x=[13.4, 0.0], y=[52.5, 0.0]), [True, False]
        )
        assert gm.intersects(box, x=13.2, y=52.4)
        polys = coverage.polygon
        assert len(polys) == len(coverage)
        assert all(p.geometry_type == 'Polygon' for p in polys)
        assert coverage[0] in coverage
        assert next(iter(coverage)) == coverage[0]
        if len(coverage) >= 2:
            sliced = coverage[0:2]
            assert isinstance(sliced, gm.CellArray)
            assert len(sliced) == 2
    box4 = gm.box(13.2, 52.4, 13.6, 52.6, space=gm.Space(crs=4326))
    for coverage in (
        gm.h3_cover(box4, resolution=6),
        gm.s2_cover(box4, level=10),
        gm.geohash_cover(box4, precision=5),
        gm.tile_cover(box4, zoom=10),
    ):
        assert isinstance(coverage, gm.CellArray)
    coarse = gm.geohash_cover(box, precision=5, cell_rule='within')
    assert coarse
    assert all(gm.within(cell.polygon, box) for cell in coarse)
    with pytest.raises(gm.InvalidGeometryError, match='non-empty'):
        gm.h3_cover(gm.from_wkt('POLYGON EMPTY', crs=4326), resolution=5)
    with pytest.raises(gm.InvalidGeometryError, match='non-empty'):
        gm.s2_cover(gm.from_wkt('POLYGON EMPTY', crs=4326), level=10)
    with pytest.raises(gm.InvalidGeometryError, match='non-empty'):
        gm.geohash_cover(gm.from_wkt('POLYGON EMPTY'), precision=5)
    with pytest.raises(gm.InvalidGeometryError, match='non-empty'):
        gm.tile_cover(gm.from_wkt('POLYGON EMPTY', crs=4326), zoom=10)
    with pytest.raises(gm.GeometryError, match='precision'):
        gm.geohash_cover(box, precision=13)
    with pytest.raises(gm.GeometryError, match='zoom'):
        gm.tile_cover(box, zoom=30)

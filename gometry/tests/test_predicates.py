"""Topological predicates — planar measurements, DE-9IM, structural checks,
hole/concavity cases, and strict array broadcasting.
"""

import math
from collections.abc import Iterable
from fractions import Fraction
from typing import Literal, cast

import gometry as gm
import numpy as np
import pytest

from tests._support import ids, pair_rows


def test_scalar_spherical_predicates_follow_normal_arcs() -> None:
    spherical = gm.Space(crs=4326, model='spherical')
    chart = gm.Space(crs=4326, model='chart')
    arc = gm.LineString([(-45, 30), (45, 30)], space=gm.Space(crs=4326))
    meridian = gm.LineString([(0, 35), (0, 45)], space=gm.Space(crs=4326))

    # The normal arc rises through the meridian; the retained chart edge
    # remains at latitude 30 and does not intersect it.
    assert gm.intersects(arc.with_space(spherical), meridian.with_space(spherical))
    assert not gm.disjoint(arc.with_space(spherical), meridian.with_space(spherical))
    assert not gm.intersects(arc.with_space(chart), meridian.with_space(chart))


def test_original_spherical_shell_and_hole_meridian_locations() -> None:
    space = gm.Space(crs=4326, model='spherical')
    outer = [(-10, -10), (10, -10), (10, 10), (-10, 10)]
    inner = [(-4, -4), (4, -4), (4, 4), (-4, 4)]
    xs = [math.nextafter(4.0, 0), 4.0, 364.0, math.nextafter(4.0, 5)]
    probes = gm.points(xs, 0.0, space=space)
    for region, inside, covered in (
        (
            gm.Polygon(inner, space=space),
            [True, False, False, False],
            [True, True, True, False],
        ),
        (
            gm.Polygon(outer, holes=[inner[::-1]], space=space),
            [False, False, False, True],
            [False, True, True, True],
        ),
    ):
        np.testing.assert_array_equal(gm.contains(region, probes), inside)
        np.testing.assert_array_equal(gm.covers(region, probes), covered)
        for x, contains, covers in zip(xs, inside, covered, strict=True):
            point = gm.Point(x, 0, space=space)
            assert gm.contains(region, point) == contains
            assert gm.covers(region, point) == covers
            assert gm.intersection(region, point).is_empty != covers
            assert gm.relate(region, point) == (
                '0F2FF1FF2' if contains else 'FF20F1FF2' if covers else 'FF2FF10F2'
            )


def test_original_spherical_directions_compose_before_point_location() -> None:
    space = gm.Space(crs=4326, model='spherical')

    def square(lo: int, hi: int) -> list[tuple[int, int]]:
        return [(lo, lo), (hi, lo), (hi, hi), (lo, hi)]

    shell = square(-10, 10)
    hole = square(-4, 4)[::-1]
    small = square(-1, 1)
    holed = gm.Polygon(shell, holes=[hole], space=space)
    # The excluded sides of nested holes form a union, not alternating parity.
    nested = gm.Polygon(shell, holes=[hole, small[::-1]], space=space)
    island = gm.MultiPolygon([holed, gm.Polygon(small, space=space)])
    inverted = gm.Polygon(shell, holes=[hole[::-1]], space=space)
    cancelled = gm.Polygon(shell, holes=[shell[::-1]], space=space)
    large = gm.Polygon(
        shell[::-1], holes=[[(28, -2), (28, 2), (32, 2), (32, -2)]], space=space
    )
    for region, xs, expected in (
        (holed, [0, 7, 20], [False, True, False]),
        (nested, [0, 1, 2, 4, 7], [False, False, False, True, True]),
        (island, [0, 1, 2, 4, 7], [True, True, False, True, True]),
        (inverted, [0, 4, 7], [True, True, False]),
        (cancelled, [0, 4, 10, 20], [False, False, False, False]),
        (large, [0, 28, 30, 60], [False, True, False, True]),
    ):
        np.testing.assert_array_equal(
            gm.covers(region, gm.points(xs, 0.0, space=space)), expected
        )
    assert gm.contains(large, gm.Point(113, 90, space=space))
    assert not gm.covers(holed, gm.Point(-51, 90, space=space))


def test_original_spherical_overlay_preserves_contact_dimension() -> None:
    space = gm.Space(crs=4326, model='spherical')
    rim = [(-4, -4), (4, -4), (4, 4), (-4, 4)]
    shell = gm.Polygon(rim, space=space)
    holed = gm.Polygon(
        [(-10, -10), (10, -10), (10, 10), (-10, 10)], holes=[rim[::-1]], space=space
    )
    for region, other, expected in (
        (shell, [(4, 0), (6, -1), (6, 1)], gm.Point(4, 0, space=space)),
        (holed, [(4, 0), (2, 1), (2, -1)], gm.Point(4, 0, space=space)),
        (
            shell,
            [(4, -1), (6, -1), (6, 1), (4, 1)],
            gm.LineString([(4, -1), (4, 1)], space=space),
        ),
    ):
        clip = gm.Polygon(other, space=space)
        for a, b in ((region, clip), (clip, region)):
            result = gm.intersection(a, b)
            assert result.geometry_type == expected.geometry_type
            assert gm.equals(result, expected)


def test_spherical_convex_intersection_clips_planes_not_infinite_edges() -> None:
    space = gm.Space(crs=4326, model='spherical')
    left = gm.Polygon([(-4, -3), (2, -3), (2, 3), (-4, 3)], space=space)
    right = gm.Polygon([(-1, -2), (4, -2), (4, 2), (-1, 2)], space=space)
    # The first half-space clips a source edge west of its defining finite
    # arc. Only intersections surviving all four half-spaces may be published.
    # A third operand uses the independent general arrangement.
    expected = gm.intersection_all([left, right, right])
    for a, b in ((left, right), (right, left)):
        result = gm.intersection(a, b)
        assert gm.equals(result, expected)
        probes = gm.points([0, -3, 3], [0, 0, 0], space=space)
        np.testing.assert_array_equal(gm.contains(result, probes), [True, False, False])
    inner = gm.Polygon([(-1, -1), (1, -1), (0, 1)], space=space)
    # Successive cuts between adjacent clip planes recover the *authored*
    # corner, not a reconstruction from two rounded planes.
    assert gm.equals(gm.intersection(left, inner), inner)
    assert gm.equals(gm.intersection(inner, left), inner)


def test_spherical_touching_hole_and_binary_selections() -> None:
    space = gm.Space(crs=4326, model='spherical')
    outer = [(-10, -10), (10, -10), (10, 10), (-10, 10)]
    touching = gm.Polygon(outer, holes=[[(10, 10), (8, 4), (4, 8)]], space=space)
    assert gm.covers(touching, gm.Point(10, 10, space=space))
    assert not gm.covers(touching, gm.Point(7, 7, space=space))
    assert gm.contains(touching, gm.Point(0, 0, space=space))
    a = gm.Polygon(outer, holes=[[(-4, -4), (-4, 4), (4, 4), (4, -4)]], space=space)
    b = gm.Polygon([(-6, -6), (6, -6), (6, 6), (-6, 6)], space=space)
    probes = gm.points([0, 5, 8, 12], 0.0, space=space)
    for result, inside in (
        (gm.intersection(a, b), [False, True, False, False]),
        (gm.union(a, b), [True, True, True, False]),
        (gm.difference(a, b), [False, False, True, False]),
        (gm.symmetric_difference(a, b), [True, False, True, False]),
    ):
        np.testing.assert_array_equal(gm.contains(result, probes), inside)


def test_original_spherical_point_set_uses_angle_identity() -> None:
    space = gm.Space(crs=4326, model='spherical')
    positive = math.nextafter(0.0, 1.0)
    sites = gm.MultiPoint([(0, 0), (4, 10), (12, 90)], space=space)
    probes = gm.points([positive, 0, 364, -71], [0, 0, 10, 90], space=space)
    np.testing.assert_array_equal(gm.contains(sites, probes), [False, True, True, True])


def test_spherical_coordinate_batches_distinguish_line_interior_and_endpoint() -> None:
    space = gm.Space(crs=4326, model='spherical')
    line = gm.LineString([(-10, 0), (10, 0)], space=space)
    x = [0.0, 10.0, 20.0]
    np.testing.assert_array_equal(gm.contains(line, x=x, y=0.0), [True, False, False])
    np.testing.assert_array_equal(gm.intersects(line, x=x, y=0.0), [True, True, False])


@pytest.mark.parametrize('crs', [None, 4326], ids=['cartesian', 'geographic'])
@pytest.mark.parametrize('reverse', [False, True], ids=['forward', 'reverse'])
@pytest.mark.parametrize(
    ('source', 'probe', 'expected'),
    [
        pytest.param(
            'POLYGON ((0 0,4 0,4 4,2 4,2 7,2 4,0 4,0 0))',
            'LINESTRING (1 6,3 6)',
            False,
            id='cancelled-spur-crossing',
        ),
        pytest.param(
            'POLYGON ((0 0,4 0,4 4,2 4,2 7,2 4,0 4,0 0))',
            'POLYGON ((1 5,3 5,3 6,1 6,1 5))',
            False,
            id='cancelled-spur-rectangle',
        ),
        pytest.param(
            'POLYGON ((0 0,4 0,4 4,0 4,0 0),(8 8,9 8,9 9,8 9,8 8))',
            'POLYGON ((7 7,10 7,10 10,7 10,7 7))',
            False,
            id='external-hole',
        ),
        pytest.param(
            'POLYGON ((0 0,4 0,4 4,0 4,0 0),(0 0,4 0,4 4,0 4,0 0))',
            'POLYGON ((-1 -1,5 -1,5 5,-1 5,-1 -1))',
            False,
            id='erased-shell',
        ),
        pytest.param(
            'POLYGON ((0 0,4 4,0 4,4 0,0 0))',
            'POLYGON ((1 1,3 1,3 3,1 3,1 1))',
            True,
            id='bow-tie',
        ),
        pytest.param(
            'POLYGON ((0 0,4 0,4 4,0 4,0 0,4 0,4 4,0 4,0 0))',
            'POLYGON ((1 1,2 1,2 2,1 2,1 1))',
            True,
            id='twice-wound',
        ),
        pytest.param(
            'MULTIPOLYGON (EMPTY,((0 0,2 2,4 4,0 0)))',
            'LINESTRING (0 2,2 0)',
            True,
            id='collapsed-multipart',
        ),
        pytest.param(
            'POLYGON ((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))',
            'POLYGON ((4 4,6 4,6 6,4 6,4 4))',
            False,
            id='inside-hole',
        ),
        pytest.param(
            'POLYGON ((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))',
            'POLYGON ((3 4,6 4,6 6,3 6,3 4))',
            True,
            id='hole-boundary',
        ),
        pytest.param(
            'POLYGON ((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))',
            'MULTIPOINT ((5 5),(1 1))',
            True,
            id='some-points-intersect',
        ),
        pytest.param(
            'POLYGON EMPTY',
            'LINESTRING (0 0,1 1)',
            False,
            id='empty',
        ),
    ],
)
def test_intersection_queries_use_occupied_support_across_surfaces(
    crs, reverse, source, probe, expected
):
    left, right = (gm.from_wkt(wkt, crs=crs) for wkt in (source, probe))
    if reverse:
        left, right = right, left
    assert gm.intersects(left, right) is expected
    assert gm.disjoint(left, right) is not expected
    matrix = gm.relate(left, right)
    assert any(matrix[cell] != 'F' for cell in (0, 1, 3, 4)) is expected

    rows = gm.GeometryArray([right, None, right])[[2, 1, 0]]
    np.testing.assert_array_equal(
        gm.intersects(left, rows), [expected, False, expected]
    )
    np.testing.assert_array_equal(
        gm.disjoint(left, rows), [not expected, False, not expected]
    )
    np.testing.assert_array_equal(
        gm.intersects(gm.GeometryArray([left, left, left]), rows),
        [expected, False, expected],
    )
    index = gm.SpatialIndex(rows)
    assert ids(index.query(left, predicate='intersects')) == (
        [0, 2] if expected else []
    )
    assert pair_rows(index.join([left], predicate='intersects')) == (
        [(0, 0), (0, 2)] if expected else []
    )


def test_outlying_hole_boundary_is_not_polygon_support() -> None:
    polygon = gm.from_wkt('POLYGON ((0 0,2 0,2 2,0 2,0 0),(5 5,6 5,6 6,5 6,5 5))')
    point = gm.Point(5, 5)
    assert not polygon.is_valid
    assert polygon.bounds == (0, 0, 6, 6)
    assert not gm.intersects(polygon, point)
    assert not gm.intersects(point, polygon)
    polygons = gm.GeometryArray([polygon, polygon])
    np.testing.assert_array_equal(polygons.bounds, [[0, 0, 6, 6], [0, 0, 6, 6]])
    np.testing.assert_array_equal(gm.intersects(polygons, point), [False, False])
    np.testing.assert_array_equal(
        gm.SpatialIndex([polygon]).query(point, predicate='intersects'), []
    )


@pytest.mark.parametrize('reverse', [False, True], ids=['line-first', 'polygon-first'])
@pytest.mark.parametrize('array', [False, True], ids=['scalar', 'nullable-array'])
@pytest.mark.parametrize('ordinates', [False, True], ids=['XY', 'XYZM'])
@pytest.mark.parametrize('connected', [False, True], ids=['multipart', 'single-chain'])
def test_line_polygon_intersection_preserves_disjoint_components_after_rounding(
    reverse: bool, array: bool, ordinates: bool, connected: bool
) -> None:
    tip_y = 0.16666666666666666
    # Keep a resolvable gap from the other carrier. The previous tip was
    # only 1/18 ULP below it and both could share a working-precision node.
    for _ in range(8):
        tip_y = math.nextafter(tip_y, 0.0)
    lines = [
        [(0, 0), (1.1999999999999993, 0.39999999999999974)],
        [(0.5, -1), (0.5, tip_y)],
    ]
    shell = [(-1, -2), (1, -2), (1, 2), (-2, 3), (-1, -2)]
    if ordinates:
        lines = [[(x, y, x, y) for x, y in line] for line in lines]
        polygon = gm.Polygon([(x, y, x, y) for x, y in shell])
    else:
        polygon = gm.Polygon(shell)
    source = (
        gm.LineString([*lines[0], lines[1][-1]])
        if connected
        else gm.MultiLineString(lines)
    )
    tip = Fraction(tip_y)
    source_x, source_y = map(Fraction, lines[0][-1][:2])
    source_slope = source_y / source_x
    assert tip < source_slope / 2
    if array:
        rows = gm.GeometryArray([None, source])
        results = (
            gm.intersection(polygon, rows)
            if reverse
            else gm.intersection(rows, polygon)
        )
        assert results[0] is None
        result = results[1]
    else:
        result = (
            gm.intersection(polygon, source)
            if reverse
            else gm.intersection(source, polygon)
        )
    assert result is not None
    sloping, other = [list(part.coords) for part in result.parts]
    np.testing.assert_array_equal(sloping[0][:2], [0, 0])
    if connected:
        # Solve x=1 along the return segment from the written turn to the tip.
        fraction = (1 - Fraction(1, 2)) / (source_x - Fraction(1, 2))
        other_cut_y = float(tip + fraction * (source_y - tip))
        np.testing.assert_array_equal(
            [point[:2] for point in other], [[0.5, tip_y], [1, other_cut_y]]
        )
    else:
        np.testing.assert_array_equal(
            [point[:2] for point in other], [[0.5, -1], [0.5, float(tip)]]
        )
    cut_x, cut_y, *payload = sloping[-1]
    assert cut_x == 1
    # At x=0.5 the published chord must remain above the other line's endpoint.
    assert Fraction(cut_y) / 2 > tip
    if ordinates:
        assert result.coordinate_axes == 'XYZM'
        np.testing.assert_array_equal(payload, [1, float(source_slope)])


@pytest.mark.parametrize(
    ('points', 'inside'),
    [
        ([(0.5, 3), (1, 4), (2, 3)], True),
        ([(5, 5), (6, 7), (7, 5)], False),
        ([(1.25, 1.25), (1.5, 1.75), (1.75, 1.5)], False),
        ([(3, 2), (4, 1.5), (3, 1)], True),
    ],
    ids=['interior-bend', 'exterior-within-bounds', 'within-hole', 'descending-y'],
)
def test_contact_free_line_polygon_overlay_preserves_source_support(
    points: list[tuple[float, float]], inside: bool
) -> None:
    line = gm.LineString(points)
    polygon = gm.Polygon(
        [(0, 0), (8, 0), (0, 8)],
        holes=[[(1, 1), (2, 1), (2, 2), (1, 2)]],
    )
    intersection = gm.intersection(line, polygon)
    difference = gm.difference(line, polygon)
    retained, empty = (
        (intersection, difference) if inside else (difference, intersection)
    )
    np.testing.assert_array_equal(list(retained.coords), list(line.normalize().coords))
    assert empty.is_empty


def test_polygon_planar_measurements_and_predicates() -> None:
    polygon = gm.box(-1, -1, 1, 1)
    point = gm.Point(0, 0)
    boundary = gm.Point(1, 0)
    outside = gm.Point(2, 0)
    assert polygon.area == 4
    assert polygon.length == 8
    assert gm.contains(polygon, point)
    assert not gm.contains(polygon, boundary)
    assert gm.covers(polygon, boundary)
    assert not gm.within(boundary, polygon)
    assert gm.covered_by(boundary, polygon)
    assert not gm.disjoint(polygon, boundary)
    assert gm.disjoint(polygon, outside)
    assert gm.equals(polygon, gm.box(-1, -1, 1, 1))
    assert gm.within(point, polygon)
    assert gm.covers(polygon, boundary)
    assert gm.covered_by(boundary, polygon)
    assert gm.disjoint(polygon, outside)
    assert gm.equals(polygon, gm.box(-1, -1, 1, 1))
    assert gm.touches(polygon, boundary)
    assert gm.touches(polygon, boundary)
    assert not gm.contains(polygon, x=1, y=0)
    assert gm.intersects(polygon, x=1, y=0)
    assert gm.contains(polygon, x=0, y=0)
    np.testing.assert_array_equal(
        gm.contains(polygon, x=[0, 1, 2], y=[0, 0, 0]), [True, False, False]
    )
    np.testing.assert_array_equal(gm.contains(polygon, x=0, y=[0, 2]), [True, False])
    np.testing.assert_array_equal(gm.contains(polygon, x=[0, 2], y=0), [True, False])
    np.testing.assert_array_equal(
        gm.intersects(polygon, x=[0, 1, 2], y=[0, 0, 0]), [True, True, False]
    )
    np.testing.assert_array_equal(gm.intersects(polygon, x=0, y=[0, 2]), [True, False])
    with pytest.raises(ValueError, match='x and y must have the same length'):
        gm.contains(polygon, x=[0, 1], y=[0])
    with pytest.raises(
        TypeError, match='geometry and coordinate inputs cannot be mixed'
    ):
        gm.contains(polygon, point, x=0, y=0)
    with pytest.raises(TypeError, match='provide either right or both x and y'):
        gm.intersects(polygon, x=0)

    boxes = gm.GeometryArray([gm.box(0, 0, 2, 2), None, gm.box(10, 10, 12, 12)])
    np.testing.assert_array_equal(
        gm.contains(boxes, x=[1.0, 1.0, 11.0], y=[1.0, 1.0, 11.0]),
        [True, False, True],
    )
    np.testing.assert_array_equal(
        gm.intersects(boxes, x=0.0, y=[1.0, 1.0, 11.0]),
        [True, False, False],
    )
    with pytest.raises(gm.InvalidGeometryError, match='GeometryArray and x'):
        gm.contains(boxes, x=[1.0, 2.0], y=1.0)

    ring = [(170, -10), (-170, -10), (-170, 10), (170, 10), (170, -10)]
    crossing = gm.Polygon(ring, space=gm.Space(crs=4326, model='chart'))
    np.testing.assert_array_equal(
        gm.contains(gm.GeometryArray([crossing, crossing]), x=[178.0, 0.0], y=0.0),
        [True, False],
    )
    literal = gm.Polygon(ring, space=gm.Space(crs=4326, model='planar'))
    np.testing.assert_array_equal(
        gm.contains(gm.GeometryArray([literal, literal]), x=[178.0, 0.0], y=0.0),
        [False, True],
    )
    multipolygon = gm.MultiPolygon([
        [
            [(0, 0), (3, 0), (3, 3), (0, 3), (0, 0)],
            [(1, 1), (2, 1), (2, 2), (1, 2), (1, 1)],
        ]
    ])
    collection = gm.GeometryCollection([gm.Point(5, 5), polygon])
    np.testing.assert_array_equal(
        gm.contains(multipolygon, x=[0.5, 1.5, 3.0], y=[0.5, 1.5, 1.0]),
        [True, False, False],
    )
    np.testing.assert_array_equal(
        gm.intersects(multipolygon, x=[0.5, 1.5, 3.0], y=[0.5, 1.5, 1.0]),
        [True, False, True],
    )
    np.testing.assert_array_equal(
        gm.contains(collection, x=[0, 5, 2], y=[0, 5, 2]), [True, True, False]
    )
    native_rows = iter([polygon, None, polygon])
    point_rows = np.array(
        [gm.Point(0, 0), gm.Point(0, 0), gm.Point(2, 0)], dtype=object
    )
    np.testing.assert_array_equal(
        gm.contains(native_rows, point_rows), [True, False, False]
    )
    np.testing.assert_array_equal(
        gm.intersects([polygon, None, polygon], point_rows), [True, False, False]
    )
    np.testing.assert_array_equal(
        gm.intersects(polygon, [gm.Point(0, 0), None, gm.Point(2, 0)]),
        [True, False, False],
    )
    square = gm.Polygon([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)])
    assert gm.contains(square, x=2.0, y=2.0)
    assert not gm.contains(square, x=2.0, y=0.0)
    assert gm.contains(square, x=2.0, y=1e-12)
    assert not gm.contains(square, x=2.0, y=-1e-12)
    holed = gm.Polygon(
        [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)],
        [[(3, 3), (7, 3), (7, 7), (3, 7), (3, 3)]],
    )
    assert gm.contains(holed, x=1.0, y=1.0)
    assert not gm.contains(holed, x=5.0, y=5.0)
    assert not gm.contains(holed, x=3.0, y=5.0)
    assert not gm.contains(gm.LineString([(0, 0), (1, 0)]), x=0, y=0)
    assert gm.intersects(gm.LineString([(0, 0), (1, 0)]), x=0, y=0)
    assert gm.contains(gm.LineString([(0, 0), (1, 0)]), x=0.5, y=0)
    multiline = gm.MultiLineString([[(0, 0), (1, 0)], [(1, 0), (2, 0)]])
    assert not gm.contains(multiline, x=0, y=0)
    assert gm.contains(multiline, x=1, y=0)
    assert gm.contains(multiline, x=0.5, y=0)
    assert gm.intersects(multiline, x=2, y=0)
    assert not gm.contains(polygon, outside)
    with pytest.raises(
        gm.CRSMismatchError, match='contains requires matching CRS metadata'
    ):
        gm.contains(
            gm.box(-1, -1, 1, 1, space=gm.Space(crs=4326)),
            gm.Point(0, 0, space=gm.Space(crs=3857)),
        )
    with pytest.raises(
        gm.CRSMismatchError, match='intersects requires matching CRS metadata'
    ):
        gm.intersects(
            gm.box(-1, -1, 1, 1, space=gm.Space(crs=4326)),
            gm.Point(0, 0, space=gm.Space(crs=3857)),
        )
    with pytest.raises(
        gm.CRSMismatchError, match='relate requires matching CRS metadata'
    ):
        gm.relate(
            gm.GeometryArray([gm.box(-1, -1, 1, 1, space=gm.Space(crs=4326))]),
            gm.Point(0, 0, space=gm.Space(crs=3857)),
        )


def test_relate_array_value_dispatch_preserves_operand_order_and_missing_masks() -> (
    None
):
    polygon = gm.box(0, 0, 2, 2)
    values = gm.GeometryArray([gm.Point(1, 1), None, gm.Point(3, 3)])

    scalar_left = gm.relate(polygon, values)
    scalar_right = gm.relate(values, polygon)
    assert scalar_left == [
        gm.relate(polygon, values[0]),
        None,
        gm.relate(polygon, values[2]),
    ]
    assert scalar_right == [
        gm.relate(values[0], polygon),
        None,
        gm.relate(values[2], polygon),
    ]
    assert scalar_left[0] != scalar_right[0]

    left = gm.GeometryArray([polygon, None, gm.Point(3, 3)])
    right = gm.GeometryArray([gm.Point(1, 1), gm.Point(0, 0), None])
    left_right = gm.relate(left, right)
    right_left = gm.relate(right, left)
    assert left_right == [gm.relate(left[0], right[0]), None, None]
    assert right_left == [gm.relate(right[0], left[0]), None, None]
    assert left_right[0] != right_left[0]


def test_cartesian_scalar_predicate_and_xy_batches_do_not_retain_frame_sidecars() -> (
    None
):
    polygon = gm.box(0, 0, 2, 2)
    values = gm.GeometryArray([gm.Point(1, 1), gm.Point(3, 3)])
    assert gm.intersects(polygon, gm.Point(1, 1))
    before = polygon.__sizeof__()

    np.testing.assert_array_equal(gm.intersects(polygon, values), [True, False])
    assert polygon.__sizeof__() == before

    np.testing.assert_array_equal(
        gm.intersects(polygon, x=[1.0, 3.0], y=[1.0, 3.0]), [True, False]
    )
    assert polygon.__sizeof__() == before


def test_planar_similarity_metrics_are_rust_backed() -> None:
    left = gm.LineString([(0, 0), (1, 1), (2, 1)])
    right = gm.LineString([(0, 1), (1, 2), (2, 2)])
    point = gm.Point(0, 0)
    values = gm.GeometryArray([right, gm.LineString([(0, 0), (2, 0)])])
    lonlat = gm.LineString([(0, 0), (1, 1)], space=gm.Space(crs=4326))
    peak_line = gm.LineString([(0, 0), (10, 0)])
    far_peak = gm.LineString([(0, 1), (5, 8), (10, 1)])
    assert gm.hausdorff_distance(peak_line, far_peak, max_error=1e-12) == pytest.approx(
        8, rel=0.0, abs=1e-12
    )
    assert gm.hausdorff_distance(left, right, max_error=1e-12) == pytest.approx(
        1, rel=0.0, abs=1e-12
    )
    assert gm.hausdorff_distance(
        point, gm.MultiPoint([(0, 0), (1, 2)]), max_error=1e-12
    ) == pytest.approx(5**0.5, rel=0.0, abs=1e-12)
    assert gm.hausdorff_distance(left, values, max_error=1e-12) == pytest.approx(
        [1, 1], rel=0.0, abs=1e-12
    )
    assert gm.hausdorff_distance(values, left, max_error=1e-12) == pytest.approx(
        [1, 1], rel=0.0, abs=1e-12
    )
    assert gm.hausdorff_distance(values, values, max_error=1e-12).tolist() == [
        0.0,
        0.0,
    ]
    assert gm.frechet_distance(left, right) == pytest.approx(1)
    assert gm.frechet_distance(left, values) == pytest.approx([1, 2**0.5])
    assert gm.frechet_distance(values, left) == pytest.approx([1, 2**0.5])
    assert gm.frechet_distance(values, values) == pytest.approx([0, 0])
    geo_line = gm.LineString([(0, 1), (1, 2)], space=gm.Space(crs=4326))
    assert gm.hausdorff_distance(lonlat, geo_line) == pytest.approx(
        110575.06, rel=0.0001
    )
    assert gm.hausdorff_distance(
        lonlat,
        geo_line,
        max_error=1e-12,
        metric='cartesian',
    ) == pytest.approx(1, rel=0.0, abs=1e-12)
    assert (
        abs(gm.hausdorff_distance(lonlat, geo_line, metric='cartesian') - 1.0) <= 1e-9
    )
    assert gm.frechet_distance(lonlat, geo_line, metric='cartesian') == pytest.approx(1)
    assert gm.frechet_distance(lonlat, geo_line) == pytest.approx(110575.06, rel=0.0001)
    with pytest.raises(ValueError, match='same length'):
        gm.hausdorff_distance(
            values,
            gm.GeometryArray([right]),
            max_error=1e-12,
        )
    with pytest.raises(TypeError, match='Frechet distance requires'):
        gm.frechet_distance(left, gm.box(0, 0, 1, 1))


def test_hausdorff_metric_selection_preserves_nullable_pair_alignment() -> None:
    space = gm.Space(crs=4326)
    left = gm.Point(0, 0, space=space)
    right = gm.Point(90, 0, space=space)
    sphere = gm.Sphere(2_000_000.0)
    expected = math.pi * 1_000_000.0
    assert gm.hausdorff_distance(left, right, metric=sphere) == pytest.approx(expected)
    assert gm.hausdorff_distance(left, right, metric='cartesian') == 90.0
    rows = gm.GeometryArray([left, None, right], space=space)[[2, 1, 0, 2]]
    np.testing.assert_allclose(
        gm.hausdorff_distance(rows, left, metric=sphere),
        [expected, np.nan, 0.0, expected],
    )
    np.testing.assert_allclose(
        gm.hausdorff_distance(left, rows, metric='cartesian'), [90.0, np.nan, 0.0, 90.0]
    )


def test_array_detached_map_and_metric_lanes_match_scalar_results() -> None:
    polygon = gm.Polygon([(0, 0), (4, 0), (4, 2), (2, 2), (2, 4), (0, 4), (0, 0)])
    shifted = gm.Polygon([(1, 0), (5, 0), (5, 2), (3, 2), (3, 4), (1, 4), (1, 0)])
    polygons = [polygon, shifted]
    polygon_array = gm.GeometryArray(polygons)

    def wkts(values: Iterable[gm.Geometry]) -> list[str]:
        return [geom.to_wkt() for geom in values]

    assert polygon_array.simplify(0.25).to_wkt() == [
        geom.simplify(0.25).to_wkt() for geom in polygons
    ]
    assert polygon_array.simplify(0.25, method='vw').to_wkt() == [
        geom.simplify(0.25, method='vw').to_wkt() for geom in polygons
    ]
    assert polygon_array.normalize().to_wkt() == [
        geom.normalize().to_wkt() for geom in polygons
    ]
    assert polygon_array.quantize(1).to_wkt() == [
        geom.quantize(1).to_wkt() for geom in polygons
    ]
    assert polygon_array.snap_to_grid(0.5).to_wkt() == [
        geom.snap_to_grid(0.5).to_wkt() for geom in polygons
    ]
    assert polygon_array.convex_hull().to_wkt() == [
        geom.convex_hull().to_wkt() for geom in polygons
    ]
    assert polygon_array.minimum_bounding_circle().to_geometry().to_wkt() == [
        geom.minimum_bounding_circle().to_geometry().to_wkt() for geom in polygons
    ]
    assert polygon_array.minimum_rotated_rectangle().to_wkt() == [
        geom.minimum_rotated_rectangle().to_wkt() for geom in polygons
    ]
    assert polygon_array.polylabel(tolerance=0.1).to_wkt() == [
        geom.polylabel(tolerance=0.1).to_wkt() for geom in polygons
    ]
    repeated = gm.LineString([(0, 0), (1, 0), (1, 0), (2, 0)])
    bent = gm.LineString([(0, 0), (0.5, 0.25), (1, 0)])
    lines = [repeated, bent]
    line_array = gm.GeometryArray(lines)
    assert line_array.remove_repeated_points().to_wkt() == [
        geom.remove_repeated_points().to_wkt() for geom in lines
    ]
    assert line_array.segmentize(0.5).to_wkt() == [
        geom.segmentize(0.5).to_wkt() for geom in lines
    ]
    assert line_array.with_coordinates(z=7, m=3).to_wkt() == [
        geom.with_coordinates(z=7, m=3).to_wkt() for geom in lines
    ]
    merged = gm.MultiLineString([[(0, 0), (1, 0)], [(1, 0), (2, 0)]])
    merge_array = gm.GeometryArray([merged, merged])
    assert merge_array.line_merge().to_wkt() == [merged.line_merge().to_wkt()] * 2
    assert wkts(polygon_array.subdivide(max_vertices=8).values) == [
        part.to_wkt() for geom in polygons for part in geom.subdivide(max_vertices=8)
    ]
    assert wkts(polygon_array.triangulate(method='earcut').values) == [
        part.to_wkt() for geom in polygons for part in geom.triangulate(method='earcut')
    ]
    right = gm.LineString([(0, 1), (1, 1), (2, 1)])
    assert list(
        gm.hausdorff_distance(line_array, right, max_error=1e-12)
    ) == pytest.approx([
        gm.hausdorff_distance(geom, right, max_error=1e-12) for geom in lines
    ])
    assert list(gm.frechet_distance(line_array, right)) == pytest.approx([
        gm.frechet_distance(geom, right) for geom in lines
    ])


def test_structural_predicates_and_minimum_clearance_are_rust_backed() -> None:
    open_line = gm.LineString([(0, 0), (1, 0)])
    ring = gm.LineString([(0, 0), (1, 0), (1, 1), (0, 0)])
    duplicate_line = gm.LineString([(0, 0), (1, 0), (0, 0)])
    crossing_line = gm.LineString([(0, 0), (1, 1), (1, 0), (0, 1)])
    polygon = gm.Polygon([(0, 0), (1, 0), (1, 1), (0, 0)])
    empty = gm.GeometryCollection([])
    array = gm.GeometryArray([open_line, ring, crossing_line, empty])
    assert not open_line.is_empty
    assert empty.is_empty
    assert not open_line.is_closed
    assert ring.is_closed
    assert ring.is_ring
    assert not duplicate_line.is_ring
    assert open_line.is_simple
    assert not crossing_line.is_simple
    assert not gm.MultiPoint([(0, 0), (0, 0)]).is_simple
    assert polygon.is_simple
    assert open_line.minimum_clearance() == pytest.approx(1.0)
    assert polygon.minimum_clearance() == pytest.approx(2 ** (-0.5))
    assert gm.Point(0, 0).minimum_clearance() == math.inf
    np.testing.assert_array_equal(array.is_closed, [False, True, False, False])
    np.testing.assert_array_equal(array.is_ring, [False, True, False, False])
    np.testing.assert_array_equal(array.is_simple, [True, True, False, False])
    clearance = cast('list[float]', array.minimum_clearance())
    assert clearance[:3] == pytest.approx([1.0, 2 ** (-0.5), 2 ** (-0.5)])


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_geographic_closed_and_ring_use_quotient_endpoint_identity(
    model: Literal['chart', 'spherical'],
) -> None:
    space = gm.Space(crs=4326, model=model)
    ring = gm.LineString([(180, 10), (170, 20), (175, 30), (-180, 10)], space=space)
    open_line = gm.LineString([(180, 10), (170, 20), (-180, 11)], space=space)

    assert ring.is_closed
    assert ring.is_ring
    assert not open_line.is_closed

    array = gm.GeometryArray([ring, open_line, None], space=space)
    np.testing.assert_array_equal(array.is_closed, [True, False, False])
    np.testing.assert_array_equal(array.is_ring, [True, False, False])

    planar = gm.LineString(ring.coords.to_nested(), space=gm.Space(crs=4326))
    assert not planar.is_closed
    assert not planar.is_ring


def test_de9im_predicates_are_exposed_for_scalar_array_index_and_join() -> None:
    horizontal = gm.LineString([(-1, 0), (1, 0)])
    vertical = gm.LineString([(0, -1), (0, 1)])
    left = gm.box(0, 0, 2, 2)
    right = gm.box(1, 1, 3, 3)
    separate = gm.box(5, 5, 6, 6)
    assert gm.crosses(horizontal, vertical)
    np.testing.assert_array_equal(
        gm.crosses(horizontal, gm.GeometryArray([vertical, separate])), [True, False]
    )
    assert gm.relate(horizontal, vertical) == '0F1FF0102'
    assert gm.relate(horizontal, gm.GeometryArray([vertical, separate])) == [
        '0F1FF0102',
        'FF1FF0212',
    ]
    assert gm.relate_pattern(horizontal, vertical, '0********')
    np.testing.assert_array_equal(
        gm.relate_pattern(
            horizontal, gm.GeometryArray([vertical, separate]), '0********'
        ),
        [True, False],
    )
    assert gm.overlaps(left, right)
    np.testing.assert_array_equal(
        gm.overlaps(left, gm.GeometryArray([right, separate])), [True, False]
    )
    assert gm.relate(left, right) == '212101212'
    assert gm.relate_pattern(left, right, 'T*T***T**')
    with pytest.raises(gm.GeometryError, match='invalid DE-9IM pattern'):
        gm.relate_pattern(left, right, 'bad')
    disjoint_a = gm.box(0, 0, 1, 1)
    disjoint_b = gm.box(3, 3, 4, 4)
    for literal, expected in (
        ('F', True),
        ('T', False),
        ('*', True),
        ('0', False),
        ('1', False),
        ('2', False),
    ):
        assert (
            gm.relate_pattern(disjoint_a, disjoint_b, f'{literal}********') is expected
        )
    assert gm.relate_pattern(disjoint_a, disjoint_b, 'FF2FF1212')
    with pytest.raises(gm.GeometryError, match='invalid DE-9IM pattern'):
        gm.relate_pattern(disjoint_a, disjoint_b, 'T*******')
    with pytest.raises(gm.GeometryError, match='invalid DE-9IM pattern'):
        gm.relate_pattern(disjoint_a, disjoint_b, 'T*******X')
    with pytest.raises(gm.GeometryError, match='invalid DE-9IM pattern'):
        gm.relate_pattern(disjoint_a, disjoint_b, 'T******ä')
    with pytest.raises(gm.GeometryError, match='invalid DE-9IM pattern'):
        gm.relate_pattern(
            gm.box(0, 0, 1, 1, space=gm.Space(crs=4326)),
            gm.box(3, 3, 4, 4, space=gm.Space(crs=3857)),
            'bad',
        )
    missing = gm.GeometryArray([gm.box(0, 0, 1, 1), None])
    with pytest.raises(gm.GeometryError, match='invalid DE-9IM pattern'):
        gm.relate_pattern(gm.box(0, 0, 1, 1), missing, 'bad')
    assert ids(
        gm.SpatialIndex([vertical, right, separate]).query(
            horizontal, predicate='crosses'
        )
    ) == [0]
    assert ids(
        gm.SpatialIndex([vertical, right, separate]).query(left, predicate='overlaps')
    ) == [1]
    assert pair_rows(
        gm.join([horizontal, left], [vertical, right, separate], predicate='crosses')
    ) == [(0, 0)]
    assert pair_rows(
        gm.join([horizontal, left], [vertical, right, separate], predicate='overlaps')
    ) == [(1, 1)]


def test_ogc_mod2_multiline_point_relations_have_known_answers() -> None:
    lines = gm.from_wkt('MULTILINESTRING ((0 0, 4 0), (4 0, 4 4))')
    cases = [
        (
            'odd-incidence boundary',
            gm.Point(0, 0),
            'F0FFFF102',
            'FF10F0FF2',
            False,
            False,
            True,
            False,
            True,
            True,
            True,
            False,
        ),
        (
            'even-incidence shared node',
            gm.Point(4, 0),
            '0FFFFF102',
            '0F1FF0FF2',
            True,
            True,
            True,
            True,
            True,
            False,
            True,
            False,
        ),
        (
            'off-line point',
            gm.Point(7, 9),
            'FF0FFF102',
            'FF1FF00F2',
            False,
            False,
            False,
            False,
            False,
            False,
            False,
            True,
        ),
    ]

    for (
        name,
        point,
        point_first,
        lines_first,
        contains,
        contains_properly,
        covers,
        within,
        covered_by,
        touches,
        intersects,
        disjoint,
    ) in cases:
        assert gm.relate(point, lines) == point_first, name
        assert gm.relate(lines, point) == lines_first, name
        assert gm.contains(lines, point) is contains, name
        assert gm.contains_properly(lines, point) is contains_properly, name
        assert gm.covers(lines, point) is covers, name
        assert gm.within(point, lines) is within, name
        assert gm.covered_by(point, lines) is covered_by, name
        assert gm.touches(lines, point) is touches, name
        assert gm.intersects(lines, point) is intersects, name
        assert gm.disjoint(lines, point) is disjoint, name


def test_shared_line_collection_relation_preserves_boundary_multiplicity() -> None:
    shared_line = gm.GeometryCollection([gm.LineString([(0, 0), (4, 0)])])
    repeated = gm.GeometryCollection([shared_line, shared_line])
    endpoint = gm.Point(0, 0)

    assert gm.relate(shared_line, endpoint) == 'FF10F0FF2'
    assert gm.relate(repeated, endpoint) == '0F1FFFFF2'


def test_de9im_broadcasts_match_scalar_calls() -> None:
    left = gm.box(0, 0, 2, 2)
    right = gm.box(1, 1, 3, 3)
    others = gm.GeometryArray([right, gm.box(5, 5, 6, 6)])
    assert gm.relate(left, others) == [gm.relate(left, value) for value in others]
    assert gm.relate(others, left) == [gm.relate(value, left) for value in others]
    np.testing.assert_array_equal(
        gm.relate_pattern(left, others, 'T*T***T**'),
        [gm.relate_pattern(left, value, 'T*T***T**') for value in others],
    )
    np.testing.assert_array_equal(
        gm.relate_pattern(others, left, 'T*T***T**'),
        [gm.relate_pattern(value, left, 'T*T***T**') for value in others],
    )


def test_de9im_reviewer_correctness_cases_match_shapely() -> None:
    shapely = pytest.importorskip('shapely')
    cases = [
        (
            'GEOMETRYCOLLECTION (POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0)), POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0)))',
            'POINT (1 0.5)',
            '0F2FF1FF2',
        ),
        (
            'GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)), POINT (1 0))',
            'POINT (1 0)',
            'FF20F1FF2',
        ),
        (
            'GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)), LINESTRING (0 0, 2 0))',
            'LINESTRING (0.5 0, 1.5 0)',
            'FF2101FF2',
        ),
        (
            'GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)))',
            'LINESTRING (-1 1, 3 1)',
            '1F20F1102',
        ),
        (
            'GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)))',
            'LINESTRING (1 1, 3 1)',
            '1020F1102',
        ),
        (
            'GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)))',
            'POLYGON ((1 1, 3 1, 3 3, 1 3, 1 1))',
            '212101212',
        ),
        (
            'GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)), LINESTRING (0 0, 2 0))',
            'LINESTRING (0 0, 2 0)',
            'FF2101FF2',
        ),
        ('LINESTRING (0 0, 0 0)', 'POINT (1 0)', 'FF0FFF0F2'),
    ]
    # A polygon that encloses nothing IS its linework, and gometry relates it
    # that way: the ring below has collapsed to a single point, so it answers
    # exactly as POINT (0 0) does. A zero-area set cannot have a
    # two-dimensional interior, so this pair is deliberately kept outside the
    # ordinary differential cases.
    degenerate = ('POLYGON ((0 0, 0 0, 0 0, 0 0))', 'LINESTRING (0 0, 1 0)')
    assert (
        gm.relate(gm.from_wkt(degenerate[0]), gm.from_wkt(degenerate[1])) == 'F0FFFF102'
    )
    assert (
        gm.relate(gm.from_wkt('POINT (0 0)'), gm.from_wkt(degenerate[1])) == 'F0FFFF102'
    )
    assert (
        shapely.relate(shapely.from_wkt(degenerate[0]), shapely.from_wkt(degenerate[1]))
        == 'FF2F0F102'
    )
    for left_wkt, right_wkt, matrix in cases:
        left = gm.from_wkt(left_wkt)
        right = gm.from_wkt(right_wkt)
        oracle_left = shapely.from_wkt(left_wkt)
        oracle_right = shapely.from_wkt(right_wkt)
        assert shapely.relate(oracle_left, oracle_right) == matrix
        assert gm.relate(left, right) == matrix
        assert gm.relate(left, right) == matrix
        assert gm.relate_pattern(left, right, matrix)
        assert gm.relate_pattern(left, right, matrix)
    assert gm.contains(gm.from_wkt(cases[0][0]), gm.from_wkt(cases[0][1]))
    assert not gm.touches(gm.from_wkt(cases[0][0]), gm.from_wkt(cases[0][1]))
    assert not gm.contains(gm.from_wkt(cases[1][0]), gm.from_wkt(cases[1][1]))
    assert gm.touches(gm.from_wkt(cases[1][0]), gm.from_wkt(cases[1][1]))
    assert (
        gm.relate(gm.from_wkt('LINESTRING (0 0, 2 0)'), gm.Point(1, 0)) == '0F1FF0FF2'
    )
    assert (
        gm.relate(gm.Point(1, 0), gm.from_wkt('LINESTRING (0 0, 2 0)')) == '0FFFFF102'
    )


def test_zero_length_line_relates_as_its_point_support() -> None:
    shapely = pytest.importorskip('shapely')
    line = gm.from_wkt('LINESTRING (2 2, 2 2)')
    point = gm.Point(2, 2)
    expected = '0FFFFFFF2'
    oracle_line = shapely.from_wkt(line.to_wkt())
    oracle_point = shapely.from_wkt(point.to_wkt())

    assert shapely.relate(oracle_line, oracle_point) == expected
    assert gm.relate(line, point) == expected
    assert gm.relate(point, line) == expected


def test_collapsed_shell_coowned_curve_keeps_point_interior() -> None:
    mixed = gm.from_wkt(
        'GEOMETRYCOLLECTION(POLYGON((0 0,2 0,4 0,0 0)),LINESTRING(0 0,1 0))'
    )
    point = gm.Point(1, 0)

    assert gm.contains(mixed, point)
    assert gm.relate(mixed, point) == '0F1FF0FF2'


def test_oblique_polygon_line_contacts_match_shapely() -> None:
    shapely = pytest.importorskip('shapely')
    points = []
    for index in range(97):
        angle = 2.0 * math.pi * index / 97
        scale = 1.0 + 0.3 * math.sin(3.0 * angle) + 0.08 * math.cos(7.0 * angle)
        points.append((10.0 * scale * math.cos(angle), 10.0 * scale * math.sin(angle)))
    polygon = gm.Polygon(points)
    shapely_polygon = shapely.from_wkt(polygon.to_wkt())

    for case in (22, 29):
        phase = 0.31 * case
        line = gm.LineString([
            (-20.0, -12.0 + 24.0 * math.sin(phase)),
            (20.0, 12.0 * math.cos(phase)),
            (-18.0, 10.0 * math.sin(phase + 0.7)),
            (18.0, -10.0 * math.cos(phase + 0.4)),
        ])
        shapely_line = shapely.from_wkt(line.to_wkt())
        assert shapely.relate(shapely_polygon, shapely_line) == '1F20F1102'
        assert shapely.relate(shapely_line, shapely_polygon) == '101FF0212'
        assert gm.relate(polygon, line) == '1F20F1102'
        assert gm.relate(line, polygon) == '101FF0212'


def test_intersects_detects_line_polygon_and_line_line_crossings() -> None:
    polygon = gm.box(-1, -1, 1, 1)
    crossing_line = gm.LineString([(-2, 0), (2, 0)])
    outside_line = gm.LineString([(-2, 2), (2, 2)])
    diagonal = gm.LineString([(-1, -1), (1, 1)])
    other_diagonal = gm.LineString([(-1, 1), (1, -1)])
    assert gm.intersects(polygon, crossing_line)
    assert gm.intersects(crossing_line, polygon)
    assert not gm.intersects(polygon, outside_line)
    assert gm.intersects(diagonal, other_diagonal)


def test_topology_does_not_treat_near_collinear_points_as_collinear() -> None:
    offset = math.ulp(1.0) / 4
    base = gm.LineString([(0, 0), (1, 0)])
    near = gm.LineString([(0.5, offset), (0.5, 1)])
    assert not gm.contains(base, x=0.5, y=offset)
    assert not gm.intersects(base, near)


def test_polygon_hole_excludes_points() -> None:
    polygon = gm.Polygon(
        [(0, 0), (4, 0), (4, 4), (0, 4)], holes=[[(1, 1), (3, 1), (3, 3), (1, 3)]]
    )
    assert gm.contains(polygon, x=0.5, y=0.5)
    assert not gm.contains(polygon, x=2, y=2)


def test_128_ray_multipolygon_fan_needs_every_sector_to_contain_its_center() -> None:
    ray_count = 128
    vertices = [
        (
            math.cos(2.0 * math.pi * index / ray_count),
            math.sin(2.0 * math.pi * index / ray_count),
        )
        for index in range(ray_count)
    ]
    center = (0.0, 0.0)
    wedges = [
        gm.Polygon([center, vertices[index], vertices[(index + 1) % ray_count], center])
        for index in range(ray_count)
    ]
    fan = gm.MultiPolygon(wedges)
    fan_with_one_sector_missing = gm.MultiPolygon(wedges[:-1])
    probe = gm.Point(0.0, 0.0)

    assert gm.contains(fan, probe)
    assert gm.intersects(fan, probe)
    assert not gm.contains(fan_with_one_sector_missing, probe)
    assert gm.intersects(fan_with_one_sector_missing, probe)


def test_long_noncontact_line_does_not_contain_or_intersect_its_nearby_point() -> None:
    line = gm.LineString([(float(index), float(index % 2)) for index in range(4097)])
    query = gm.Point(2048.25, 0.4)

    assert not gm.contains(line, query)
    assert not gm.intersects(line, query)


def test_collapsed_polygon_shell_contains_line_interior_but_not_its_endpoint() -> None:
    collapsed = gm.from_wkt('POLYGON ((0 0,2 0,1 0,0 0))')
    interior = gm.Point(1.0, 0.0)
    endpoint = gm.Point(0.0, 0.0)

    assert gm.contains(collapsed, interior)
    assert gm.intersects(collapsed, interior)
    assert not gm.contains(collapsed, endpoint)
    assert gm.intersects(collapsed, endpoint)


def test_intersects_detects_polygon_hole_boundaries() -> None:
    polygon = gm.Polygon(
        [(0, 0), (4, 0), (4, 4), (0, 4)], holes=[[(1, 1), (3, 1), (3, 3), (1, 3)]]
    )
    assert gm.intersects(polygon, gm.LineString([(0.5, 2), (3.5, 2)]))
    assert not gm.contains(polygon, gm.LineString([(1.5, 2), (2.5, 2)]))


def test_polygon_contains_rejects_lines_that_leave_concave_area() -> None:
    polygon = gm.Polygon([(0, 0), (2, 0), (2, 2), (1, 1), (0, 2)])
    crossing_notch = gm.LineString([(0.5, 1.5), (1.5, 1.5)])
    inside = gm.LineString([(0.5, 0.5), (1.5, 0.5)])
    assert gm.intersects(polygon, crossing_notch)
    assert not gm.contains(polygon, crossing_notch)
    assert gm.contains(polygon, inside)


def test_polygon_contains_rejects_polygons_inside_holes() -> None:
    polygon = gm.Polygon(
        [(0, 0), (5, 0), (5, 5), (0, 5)], holes=[[(1, 1), (4, 1), (4, 4), (1, 4)]]
    )
    assert not gm.contains(polygon, gm.box(2, 2, 3, 3))
    assert gm.contains(polygon, gm.box(0.1, 0.1, 0.9, 0.9))


def test_scalar_array_predicates_keep_asymmetric_operand_order() -> None:
    polygons = gm.GeometryArray([gm.box(0, 0, 2, 2), gm.box(10, 10, 12, 12)])
    point = gm.Point(1, 1)

    np.testing.assert_array_equal(gm.contains(polygons, point), [True, False])
    np.testing.assert_array_equal(gm.contains(point, polygons), [False, False])
    np.testing.assert_array_equal(gm.within(point, polygons), [True, False])
    np.testing.assert_array_equal(gm.within(polygons, point), [False, False])

    points = gm.GeometryArray([point, None])
    np.testing.assert_array_equal(gm.contains(polygons, points), [True, False])
    np.testing.assert_array_equal(gm.within(points, polygons), [True, False])


def test_binary_predicates_support_strict_array_broadcasting() -> None:
    polygons = gm.GeometryArray([gm.box(-1, -1, 1, 1), gm.box(10, 10, 11, 11)])
    points = gm.points([0, 20], [0, 20])
    crossing = gm.GeometryArray([
        gm.LineString([(-2, 0), (2, 0)]),
        gm.LineString([(10, 10), (11, 11)]),
    ])
    np.testing.assert_array_equal(gm.contains(polygons, points), [True, False])
    np.testing.assert_array_equal(gm.contains(polygons, points), [True, False])
    np.testing.assert_array_equal(gm.contains(polygons, gm.Point(0, 0)), [True, False])
    np.testing.assert_array_equal(gm.contains(polygons, gm.Point(0, 0)), [True, False])
    np.testing.assert_array_equal(gm.within(points, polygons), [True, False])
    np.testing.assert_array_equal(gm.within(points, polygons), [True, False])
    np.testing.assert_array_equal(gm.covers(polygons, points), [True, False])
    np.testing.assert_array_equal(gm.covers(polygons, points), [True, False])
    np.testing.assert_array_equal(gm.covered_by(points, polygons), [True, False])
    np.testing.assert_array_equal(gm.covered_by(points, polygons), [True, False])
    np.testing.assert_array_equal(gm.intersects(polygons, crossing), [True, True])
    np.testing.assert_array_equal(gm.intersects(polygons, crossing), [True, True])
    np.testing.assert_array_equal(gm.disjoint(polygons, points), [False, True])
    np.testing.assert_array_equal(gm.disjoint(polygons, points), [False, True])
    np.testing.assert_array_equal(
        gm.touches(polygons, gm.GeometryArray([gm.Point(1, 0), gm.Point(10, 10)])),
        [True, True],
    )
    np.testing.assert_array_equal(
        gm.touches(polygons, gm.GeometryArray([gm.Point(1, 0), gm.Point(10, 10)])),
        [True, True],
    )
    np.testing.assert_array_equal(gm.crosses(polygons, crossing), [True, False])
    np.testing.assert_array_equal(gm.crosses(polygons, crossing), [True, False])
    np.testing.assert_array_equal(
        gm.overlaps(
            polygons, gm.GeometryArray([gm.box(0, 0, 2, 2), gm.box(20, 20, 21, 21)])
        ),
        [True, False],
    )
    np.testing.assert_array_equal(
        gm.overlaps(
            polygons, gm.GeometryArray([gm.box(0, 0, 2, 2), gm.box(20, 20, 21, 21)])
        ),
        [True, False],
    )
    np.testing.assert_array_equal(
        gm.equals(
            gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)]),
            gm.points([0, 2], [0, 2]),
        ),
        [True, False],
    )
    np.testing.assert_array_equal(
        gm.equals_exact(
            gm.GeometryArray([gm.box(0, 0, 1, 1), gm.box(0, 0, 1, 1)]).normalize(),
            gm.GeometryArray([
                gm.Polygon([(1, 1), (0, 1), (0, 0), (1, 0), (1, 1)]),
                gm.box(0, 0, 2, 2),
            ]).normalize(),
        ),
        [True, False],
    )
    assert gm.relate(polygons, points) == ['0F2FF1FF2', 'FF2FF10F2']
    np.testing.assert_array_equal(
        gm.relate_pattern(polygons, points, 'T********'), [True, False]
    )
    with pytest.raises(ValueError, match='same length'):
        gm.contains(polygons, gm.points([0], [0]))
    np.testing.assert_array_equal(
        gm.equals(
            gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)]),
            gm.points([0, 2], [0, 2]),
        ),
        [True, False],
    )


def test_contains_properly_excludes_boundary_contact() -> None:
    square = gm.box(0, 0, 10, 10)
    inner = gm.box(2, 2, 8, 8)
    touching = gm.box(0, 0, 5, 5)
    point_in = gm.Point(5, 5)
    point_on = gm.Point(0, 5)
    assert gm.contains(square, inner) and gm.contains_properly(square, inner)
    assert gm.contains(square, touching) and (
        not gm.contains_properly(square, touching)
    )
    assert gm.contains_properly(square, point_in)
    assert not gm.contains_properly(square, point_on)
    for other in (inner, touching, point_in, point_on):
        assert gm.contains_properly(square, other) == gm.relate_pattern(
            square, other, 'T**FF*FF*'
        )
    assert not gm.contains_properly(square, gm.from_wkt('POINT EMPTY'))
    assert not gm.contains_properly(gm.from_wkt('POLYGON EMPTY'), square)
    arr = gm.GeometryArray([inner, touching])
    np.testing.assert_array_equal(gm.contains_properly(square, arr), [True, False])
    np.testing.assert_array_equal(gm.contains_properly(arr, square), [False, False])
    np.testing.assert_array_equal(gm.contains_properly(square, arr), [True, False])
    idx = gm.SpatialIndex(arr)
    assert ids(idx.query(square, predicate='contains_properly')) == [0]
    assert pair_rows(gm.join([square], arr, predicate='contains_properly')) == [(0, 0)]


def test_xy_predicates_are_vectorized_on_every_surface() -> None:
    square = gm.box(0, 0, 10, 10)
    xs, ys = ([5.0, 0.0, 20.0], [5.0, 5.0, 20.0])
    assert gm.contains(square, x=5, y=5) is True
    np.testing.assert_array_equal(gm.contains(square, x=xs, y=ys), [True, False, False])
    np.testing.assert_array_equal(
        gm.intersects(square, x=xs, y=ys), [True, True, False]
    )
    assert gm.intersects(square, x=0, y=5) is True
    np.testing.assert_array_equal(gm.contains(square, x=xs, y=ys), [True, False, False])
    np.testing.assert_array_equal(
        gm.intersects(square, x=xs, y=ys), [True, True, False]
    )


def test_dispatch_strategy_seams_cannot_change_results() -> None:
    """Results are identical at every batch-strategy boundary.

    15/16/17 elements straddle the per-pair -> prepared threshold; the
    255/256/257-coordinate scalars straddle the cached-geo -> prepared
    escalation for ``intersects``. A divergence between strategies fails here.
    """
    import math

    probe = gm.Polygon([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)])
    cases = [gm.box(2, 2, 4, 4), gm.box(0, 0, 5, 5), gm.box(20, 20, 30, 30)]
    for n in (15, 16, 17):
        batch = (cases * 6)[:n]
        arr = gm.GeometryArray(batch)
        expected = [gm.contains(probe, b) for b in batch]
        np.testing.assert_array_equal(gm.contains(probe, arr), expected, err_msg=str(n))
        np.testing.assert_array_equal(gm.contains(probe, arr), expected, err_msg=str(n))
    cells = gm.GeometryArray([
        gm.box(i, j, i + 0.9, j + 0.9) for i in range(6) for j in range(6)
    ])
    for vertices in (254, 255, 256):
        ring = [
            (
                3 + 4 * math.cos(2 * math.pi * k / vertices),
                3 + 4 * math.sin(2 * math.pi * k / vertices),
            )
            for k in range(vertices)
        ]
        scalar = gm.Polygon(ring)
        expected = [gm.intersects(scalar, cell) for cell in list(cells)]
        np.testing.assert_array_equal(
            gm.intersects(scalar, cells), expected, err_msg=str(vertices)
        )


def test_named_predicates_project_literal_matrices_on_every_surface() -> None:
    cases = [
        (
            gm.box(0, 0, 10, 10),
            gm.Point(5, 5),
            '0F2FF1FF2',
            {
                'intersects': True,
                'disjoint': False,
                'contains': True,
                'contains_properly': True,
                'within': False,
                'covers': True,
                'covered_by': False,
                'touches': False,
                'crosses': False,
                'overlaps': False,
                'equals': False,
            },
        ),
        (
            gm.box(0, 0, 10, 10),
            gm.Point(0, 5),
            'FF20F1FF2',
            {
                'intersects': True,
                'disjoint': False,
                'contains': False,
                'contains_properly': False,
                'within': False,
                'covers': True,
                'covered_by': False,
                'touches': True,
                'crosses': False,
                'overlaps': False,
                'equals': False,
            },
        ),
        (
            gm.box(0, 0, 2, 2),
            gm.box(1, 1, 3, 3),
            '212101212',
            {
                'intersects': True,
                'disjoint': False,
                'contains': False,
                'contains_properly': False,
                'within': False,
                'covers': False,
                'covered_by': False,
                'touches': False,
                'crosses': False,
                'overlaps': True,
                'equals': False,
            },
        ),
        (
            gm.box(0, 0, 2, 2),
            gm.box(2, 0, 4, 2),
            'FF2F11212',
            {
                'intersects': True,
                'disjoint': False,
                'contains': False,
                'contains_properly': False,
                'within': False,
                'covers': False,
                'covered_by': False,
                'touches': True,
                'crosses': False,
                'overlaps': False,
                'equals': False,
            },
        ),
        (
            gm.LineString([(-1, 0), (1, 0)]),
            gm.LineString([(0, -1), (0, 1)]),
            '0F1FF0102',
            {
                'intersects': True,
                'disjoint': False,
                'contains': False,
                'contains_properly': False,
                'within': False,
                'covers': False,
                'covered_by': False,
                'touches': False,
                'crosses': True,
                'overlaps': False,
                'equals': False,
            },
        ),
        (
            gm.box(0, 0, 2, 2),
            gm.box(0, 0, 2, 2),
            '2FFF1FFF2',
            {
                'intersects': True,
                'disjoint': False,
                'contains': True,
                'contains_properly': False,
                'within': True,
                'covers': True,
                'covered_by': True,
                'touches': False,
                'crosses': False,
                'overlaps': False,
                'equals': True,
            },
        ),
        (
            gm.box(0, 0, 1, 1),
            gm.box(3, 3, 4, 4),
            'FF2FF1212',
            {
                'intersects': False,
                'disjoint': True,
                'contains': False,
                'contains_properly': False,
                'within': False,
                'covers': False,
                'covered_by': False,
                'touches': False,
                'crosses': False,
                'overlaps': False,
                'equals': False,
            },
        ),
    ]
    names = (
        'intersects',
        'disjoint',
        'contains',
        'contains_properly',
        'within',
        'covers',
        'covered_by',
        'touches',
        'crosses',
        'overlaps',
        'equals',
    )
    for left, right, matrix, expected in cases:
        assert gm.relate(left, right) == matrix
        assert gm.relate_pattern(left, right, matrix)
        changed = matrix[:4] + ('0' if matrix[4] == 'F' else 'F') + matrix[5:]
        assert not gm.relate_pattern(left, right, changed)
        for name in names:
            predicate = getattr(gm, name)
            value = expected[name]
            assert predicate(left, right) is value, name
            assert predicate(left, right) is value, name
            np.testing.assert_array_equal(
                predicate(gm.GeometryArray([left]), gm.GeometryArray([right])),
                [value],
                err_msg=name,
            )
            if name != 'disjoint':
                assert ids(gm.SpatialIndex([right]).query(left, predicate=name)) == (
                    [0] if value else []
                )
                assert pair_rows(gm.join([left], [right], predicate=name)) == (
                    [(0, 0)] if value else []
                )


def test_geometry_collections_flow_through_every_strategy() -> None:
    gc = gm.from_wkt('GEOMETRYCOLLECTION (POINT (5 5), LINESTRING (0 0, 1 1))')
    square = gm.box(0, 0, 10, 10)
    assert gm.contains(square, gc)
    np.testing.assert_array_equal(
        gm.contains(square, gm.GeometryArray([gc] * 3)), [True] * 3
    )
    np.testing.assert_array_equal(
        gm.contains(square, gm.GeometryArray([gc] * 20)), [True] * 20
    )
    np.testing.assert_array_equal(
        gm.contains(square, gm.GeometryArray([gc] * 20)), [True] * 20
    )


def test_empty_polygon_answers_through_kernels() -> None:
    empty = gm.from_wkt('POLYGON EMPTY')
    assert not empty
    assert gm.contains(empty, gm.Point(0, 0)) is False
    np.testing.assert_array_equal(
        gm.contains(empty, gm.GeometryArray([gm.Point(0, 0)] * 20)), [False] * 20
    )
    assert gm.equals(empty, gm.from_wkt('POINT EMPTY')) is True
    assert gm.contains(gm.box(0, 0, 1, 1), gm.Point(0.5, 0.5)) is True


def test_multiline_mod2_junction_rule_holds_on_every_spelling() -> None:
    """An odd-degree junction vertex is boundary; an even-degree one is interior."""
    junction = gm.Point(1, 1)
    degree3 = gm.from_wkt('MULTILINESTRING ((0 0, 1 1), (2 0, 1 1), (1 2, 1 1))')
    degree2 = gm.from_wkt('MULTILINESTRING ((0 0, 1 1), (2 2, 1 1))')
    for lines, contained in ((degree3, False), (degree2, True)):
        assert gm.contains(lines, junction) is contained
        np.testing.assert_array_equal(
            gm.contains(lines, gm.GeometryArray([junction] * 20)), [contained] * 20
        )
        assert gm.contains(lines, junction) is contained
        assert ids(gm.SpatialIndex([junction]).query(lines, predicate='contains')) == (
            [0] if contained else []
        )


def test_equals_bounds_gate_never_false_rejects() -> None:
    square = gm.box(0, 0, 10, 10)
    diagonal = gm.LineString([(0, 0), (10, 10)])
    assert not gm.equals(square, diagonal)
    np.testing.assert_array_equal(
        gm.equals(square, gm.GeometryArray([diagonal] * 20)), [False] * 20
    )
    rotations = gm.GeometryArray(
        [
            gm.box(0, 0, 10, 10, ccw=False),
            gm.Polygon([(10, 0), (10, 10), (0, 10), (0, 0), (10, 0)]),
        ]
        * 10
    )
    np.testing.assert_array_equal(gm.equals(square, rotations), [True] * 20)
    np.testing.assert_array_equal(
        gm.equals(gm.Point(-0.0, 0.0), gm.GeometryArray([gm.Point(0.0, 0.0)] * 20)),
        [True] * 20,
    )


def test_contains_properly_on_one_dimensional_containers() -> None:
    line = gm.LineString([(0, 0), (10, 0)])
    cases = [
        (gm.Point(5, 0), True),
        (gm.Point(0, 0), False),
        (gm.LineString([(2, 0), (8, 0)]), True),
        (gm.LineString([(0, 0), (5, 0)]), False),
    ]
    for other, expected in cases:
        assert gm.contains_properly(line, other) is expected
        assert gm.relate_pattern(line, other, 'T**FF*FF*') is expected


def test_closed_lines_have_no_boundary() -> None:
    ring = gm.LineString([(0, 0), (1, 0), (1, 1), (0, 0)])
    assert gm.contains(ring, gm.Point(0, 0))
    assert gm.contains(ring, x=0, y=0) is True
    assert gm.relate(ring, gm.Point(0, 0)) == '0F1FFFFF2'
    rays = gm.from_wkt(
        'MULTILINESTRING ((0 0, 1 0), (0 0, -1 0), (0 0, 0 1), (0 0, 0 -1))'
    )
    assert gm.contains(rays, gm.Point(0, 0))


def test_hole_boundary_point_relations_across_spellings() -> None:
    donut = gm.Polygon(
        [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)],
        holes=[[(3, 3), (7, 3), (7, 7), (3, 7), (3, 3)]],
    )
    on_hole_edge = gm.Point(3, 5)
    expectations = {
        'contains': False,
        'contains_properly': False,
        'covers': True,
        'intersects': True,
        'touches': True,
        'disjoint': False,
    }
    batch = gm.GeometryArray([on_hole_edge] * 20)
    for name, expected in expectations.items():
        assert getattr(gm, name)(donut, on_hole_edge) is expected, name
        assert (
            getattr(gm, name)(donut, on_hole_edge) == getattr(gm, name)(donut, batch)[0]
        ), name
    assert gm.within(on_hole_edge, donut) is False
    assert gm.covered_by(on_hole_edge, donut) is True
    in_hole = gm.Point(5, 5)
    assert not gm.covers(donut, in_hole) and gm.disjoint(donut, in_hole)


def test_shared_edge_multipolygon_is_invalid_but_strategies_agree() -> None:
    mp = gm.from_wkt(
        'MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)), ((1 0, 2 0, 2 1, 1 1, 1 0)))'
    )
    assert not mp.is_valid
    edge_point = gm.Point(1, 0.5)
    scalar = gm.contains(mp, edge_point)
    np.testing.assert_array_equal(
        gm.contains(mp, gm.GeometryArray([edge_point] * 20)), [scalar] * 20
    )
    assert gm.contains(mp, edge_point) is scalar


def test_equals_exact_tolerance_boundary_includes_z_and_m() -> None:
    a = gm.from_wkt('POINT ZM (0 0 0 0)')
    b = gm.from_wkt('POINT ZM (1e-12 -1e-12 1e-12 -1e-12)')
    assert gm.equals_exact(a, b, 1e-12)
    assert not gm.equals_exact(a, b, 5e-13)
    assert not gm.equals_exact(a, b, 0.0)
    c = gm.from_wkt('POINT ZM (0 0 5 5)')
    assert gm.equals_exact(a, c, 0.0, include_z=False, include_m=False)


def test_equals_exact_line_chunk_tail_and_active_ordinates() -> None:
    xy = [(float(index), 0.0) for index in range(9)]
    z = [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0, 18.0]
    m = [20.0, 21.0, 22.0, 23.0, 24.0, 25.0, 26.0, 27.0, 28.0]
    left = gm.LineString(xy, z=z, m=m)
    xy_at_tolerance = [*xy[:-1], (9.0, 0.0)]
    right_xy = gm.LineString(xy_at_tolerance, z=z, m=m)
    below_tolerance = math.nextafter(1.0, 0.0)

    assert gm.equals_exact(left, right_xy, 1.0, include_z=True, include_m=True)
    assert not gm.equals_exact(
        left, right_xy, below_tolerance, include_z=True, include_m=True
    )

    z_at_tolerance = [*z[:-1], 19.0]
    right_z = gm.LineString(xy, z=z_at_tolerance, m=m)
    assert gm.equals_exact(left, right_z, 1.0, include_z=True, include_m=False)
    assert not gm.equals_exact(
        left, right_z, below_tolerance, include_z=True, include_m=False
    )
    assert gm.equals_exact(left, right_z, 0.0, include_z=False, include_m=False)

    m_at_tolerance = [*m[:-1], 29.0]
    right_m = gm.LineString(xy, z=z, m=m_at_tolerance)
    assert gm.equals_exact(left, right_m, 1.0, include_z=False, include_m=True)
    assert not gm.equals_exact(
        left, right_m, below_tolerance, include_z=False, include_m=True
    )
    assert gm.equals_exact(left, right_m, 0.0, include_z=False, include_m=False)

    left_rows = gm.GeometryArray([left])
    right_rows = gm.GeometryArray([right_xy])
    np.testing.assert_array_equal(
        gm.equals_exact(left_rows, right_rows, 1.0, include_z=True, include_m=True),
        [True],
    )
    np.testing.assert_array_equal(
        gm.equals_exact(
            left_rows, right_rows, below_tolerance, include_z=True, include_m=True
        ),
        [False],
    )


def test_xy_predicates_accept_empty_iterables() -> None:
    poly = gm.box(0, 0, 1, 1)
    np.testing.assert_array_equal(gm.contains(poly, x=[], y=[]), [])
    np.testing.assert_array_equal(gm.intersects(poly, x=[], y=[]), [])
    with pytest.raises(ValueError, match='same length'):
        gm.contains(poly, x=0.0, y=[])


def test_relate_class_predicates_project_the_relation_matrix() -> None:
    square = gm.box(0, 0, 4, 4)
    assert gm.overlaps(square, gm.box(2, 2, 6, 6))
    assert not gm.touches(square, gm.box(2, 2, 6, 6))
    assert not gm.overlaps(square, gm.box(1, 1, 2, 2))
    assert not gm.touches(square, gm.box(1, 1, 2, 2))
    parts = gm.MultiPolygon([
        [[(1, 1), (2, 1), (2, 2), (1, 2), (1, 1)]],
        [[(9, 9), (10, 9), (10, 10), (9, 10), (9, 9)]],
    ])
    assert gm.overlaps(square, parts) and gm.overlaps(parts, square)
    assert not gm.touches(square, parts)
    kiss = gm.GeometryCollection([gm.box(9, 0, 10, 1), gm.Point(0, 2)])
    assert gm.touches(square, kiss) and gm.touches(kiss, square)
    inside = gm.GeometryCollection([gm.box(9, 0, 10, 1), gm.Point(2, 2)])
    assert not gm.touches(square, inside) and (not gm.touches(inside, square))
    assert gm.crosses(gm.LineString([(-1, 1), (5, 1)]), square)
    assert gm.crosses(square, gm.LineString([(-1, 1), (5, 1)]))
    assert not gm.crosses(gm.LineString([(1, 1), (2, 2)]), square)
    assert not gm.crosses(gm.LineString([(3.5, 5), (5, 3.5)]), square)


def test_graph_relate_grades_every_tangential_contact() -> None:
    a = gm.box(0, 0, 2, 2)
    assert gm.relate(a, gm.box(2, 0, 4, 2)) == 'FF2F11212'
    assert gm.relate(a, gm.box(2, 2, 4, 4)) == 'FF2F01212'
    assert gm.relate(a, gm.box(1, 1, 3, 3)) == '212101212'
    assert gm.relate(a, gm.box(0, 0, 2, 2)) == '2FFF1FFF2'
    assert gm.relate(a, gm.box(0.5, 0.5, 1.5, 1.5)) == '212FF1FF2'
    assert gm.relate(a, gm.box(0, 0, 1, 1)) == '212F11FF2'
    lateral = gm.Polygon([(0, 0), (2, 0), (2, 1), (3, 1), (3, 3), (0, 3)])
    assert gm.relate(a, lateral) == '2FF11F212'
    ring = gm.Polygon(
        [(0, 0), (10, 0), (10, 10), (0, 10)], holes=[[(3, 3), (7, 3), (7, 7), (3, 7)]]
    )
    assert gm.relate(ring, gm.box(3, 3, 5, 5)) == 'FF2F11212'
    assert gm.touches(a, gm.box(2, 0, 4, 2)) and (
        not gm.overlaps(a, gm.box(2, 0, 4, 2))
    )
    assert gm.covers(a, gm.box(0, 0, 1, 1)) and (
        not gm.contains_properly(a, gm.box(0, 0, 1, 1))
    )
    assert gm.relate_pattern(a, lateral, 'T*F**F***')


def test_graph_relate_grades_every_contact_class() -> None:
    line = gm.LineString
    assert gm.relate(line([(0, 0), (1, 0)]), line([(1, 0), (2, 1)])) == 'FF1F00102'
    assert gm.relate(line([(0, 0), (2, 2)]), line([(0, 2), (2, 0)])) == '0F1FF0102'
    assert gm.relate(line([(0, 0), (2, 0)]), line([(1, 0), (3, 0)])) == '1010F0102'
    assert gm.relate(line([(0, 0), (2, 0)]), line([(1, 0), (1, 1)])) == 'F01FF0102'
    tangent = line([(0, 1), (1, 0), (2, 1)])
    assert gm.relate(line([(0, 0), (2, 0)]), tangent) == '0F1FF0102'
    assert gm.relate(line([(0, 0), (3, 0)]), line([(1, 0), (2, 0)])) == '101FF0FF2'
    assert gm.relate(line([(0, 0), (1, 0)]), line([(0, 0), (1, 0)])) == '1FFF0FFF2'
    chain = gm.MultiLineString([[(0, 0), (1, 0)], [(1, 0), (2, 0)]])
    assert gm.relate(chain, line([(1, 0), (1, 1)])) == 'F01FF0102'
    ring = line([(0, 0), (1, 0), (1, 1), (0, 1), (0, 0)])
    assert gm.relate(ring, line([(1, 0), (2, 0)])) == 'F01FFF102'
    assert gm.touches(line([(0, 0), (1, 0)]), line([(1, 0), (2, 1)]))
    assert not gm.touches(line([(0, 0), (2, 0)]), tangent)
    assert gm.overlaps(line([(0, 0), (2, 0)]), line([(1, 0), (3, 0)]))
    assert not gm.crosses(line([(0, 0), (2, 0)]), line([(1, 0), (3, 0)]))


def test_graph_relate_grades_every_line_area_contact_class() -> None:
    square = gm.box(0, 0, 4, 4)
    line = gm.LineString
    cases = [
        (line([(0, 2), (4, 2)]), '1F2F01FF2', '1FFF0F212'),
        (line([(1, 0), (3, 0)]), 'FF2101FF2', 'F1FF0F212'),
        (line([(4, 4), (6, 6)]), 'FF2F01102', 'FF1F00212'),
        (line([(1, 1), (2, 2)]), '102FF1FF2', '1FF0FF212'),
        (line([(-1, 1), (5, 1)]), '1F20F1102', '101FF0212'),
        (line([(2, 2), (6, 2)]), '1020F1102', '1010F0212'),
        (line([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)]), 'FF21FFFF2', 'F1FFFF2F2'),
        (line([(1, 0), (3, 0), (3, -2)]), 'FF2101102', 'F11F00212'),
    ]
    for probe, area_first, line_first in cases:
        assert gm.relate(square, probe) == area_first
        assert gm.relate(probe, square) == line_first
    assert gm.touches(square, line([(4, 4), (6, 6)]))
    assert not gm.touches(square, line([(0, 2), (4, 2)]))
    assert gm.crosses(square, line([(-1, 1), (5, 1)]))
    assert not gm.crosses(square, line([(1, 0), (3, 0)]))
    assert gm.touches(square, gm.Point(4, 4)) and (
        not gm.touches(square, gm.Point(2, 2))
    )


def test_convex_container_halfplane_lane_is_exact() -> None:
    hexagon = gm.Polygon([(2, 0), (4, 1), (4, 3), (2, 4), (0, 3), (0, 1)])
    assert gm.contains(hexagon, gm.box(1, 1, 3, 3))
    assert gm.covers(hexagon, gm.box(1, 1, 3, 3))
    assert not gm.contains(hexagon, gm.box(3, 3, 5, 5))
    assert not gm.covers(hexagon, gm.box(3, 3, 5, 5))
    edge_line = gm.LineString([(0, 1), (0, 3)])
    assert gm.covers(hexagon, edge_line)
    assert not gm.contains(hexagon, edge_line)
    chord = gm.LineString([(0, 2), (4, 2)])
    assert gm.contains(hexagon, chord) and gm.covers(hexagon, chord)
    assert gm.covers(hexagon, gm.Point(2, 0)) and (
        not gm.contains(hexagon, gm.Point(2, 0))
    )
    inscribed = gm.Polygon([(2, 0), (4, 1), (4, 3), (2, 4), (0, 3), (0, 1)])
    assert gm.covers(hexagon, inscribed) and gm.contains(hexagon, inscribed)
    star = gm.Polygon([(0, 0), (4, 0), (2, 1), (4, 4), (0, 4), (2, 1.5)])
    assert not gm.contains(star, gm.box(2.5, 1.0, 3.0, 1.4))


def test_equals_identical_is_the_vectorized_value_identity() -> None:
    """`equals_identical` == the scalar `==`: frame-aware (False, never an
    error), bit-exact ordinates (-0.0 != 0.0), vertex order significant.
    """
    p = gm.Point(1, 2)
    assert gm.equals_identical(p, gm.Point(1, 2)) is True
    assert gm.equals_identical(p, p) is True
    # frame is part of the value: differing CRS/epoch is inequality, not an error
    assert gm.equals_identical(p, gm.Point(1, 2, space=gm.Space(crs=4326))) is False
    tagged = gm.Point(1, 2, space=gm.Space(crs=4326))
    assert (
        gm.equals_identical(
            tagged, tagged.with_space(tagged.space.__replace__(epoch=2020.0))
        )
        is False
    )
    # bit-pattern semantics match scalar ==
    assert gm.equals_identical(gm.Point(-0.0, 0), gm.Point(0.0, 0)) is False
    assert (gm.Point(-0.0, 0) == gm.Point(0.0, 0)) is False
    # vertex order is significant (identity, not topology)
    fwd = gm.LineString([(0, 0), (1, 1)])
    rev = gm.LineString([(1, 1), (0, 0)])
    assert gm.equals_identical(fwd, rev) is False
    assert gm.equals(fwd, rev) is True


def test_equals_identical_array_lanes() -> None:
    arr = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])
    tagged = gm.GeometryArray(
        [
            gm.Point(0, 0, space=gm.Space(crs=4326)),
            gm.Point(1, 1, space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )
    assert gm.equals_identical(arr, arr).tolist() == [True, True]
    assert gm.equals_identical(arr, tagged).tolist() == [False, False]
    assert gm.equals_identical(arr, gm.Point(0, 0)).tolist() == [True, False]
    assert gm.equals_identical(gm.Point(0, 0), arr).tolist() == [True, False]
    # operand-shape rules still hold on the unequal-frame path
    short = gm.GeometryArray(
        [gm.Point(0, 0, space=gm.Space(crs=4326))], space=gm.Space(crs=4326)
    )
    with pytest.raises(gm.GeometryError, match='same length'):
        gm.equals_identical(arr, short)


def test_equals_exact_array_lane_validates_frame_and_length() -> None:
    """Regression: the packed fast path used to skip both preconditions —
    cross-CRS arrays compared as equal and mismatched lengths returned
    garbage-shaped results.
    """
    left = gm.GeometryArray(
        [
            gm.Point(0, 0, space=gm.Space(crs=4326)),
            gm.Point(1, 1, space=gm.Space(crs=4326)),
        ],
        space=gm.Space(crs=4326),
    )
    right = gm.GeometryArray(
        [
            gm.Point(0, 0, space=gm.Space(crs=3857)),
            gm.Point(1, 1, space=gm.Space(crs=3857)),
        ],
        space=gm.Space(crs=3857),
    )
    with pytest.raises(gm.CRSMismatchError):
        gm.equals_exact(left, right)
    with pytest.raises(gm.GeometryError, match='same length'):
        gm.equals_exact(
            left,
            gm.GeometryArray(
                [gm.Point(0, 0, space=gm.Space(crs=4326))], space=gm.Space(crs=4326)
            ),
        )


def test_point_in_polygon_is_exact_at_extreme_finite_coordinates():
    """The ray-crossing overflow class: opposite-sign huge coordinates used to
    overflow the materialized intersection X to infinity, flipping ``contains``
    by edge direction (True at 1e308, False at 1e307 for the same exterior
    probe). The sign-form decision must classify scale- and
    direction-independently.
    """
    for scale in (1e307, 1e308):
        s = scale / 1e308
        shell = [(-1e308 * s, -1.0), (1e308 * s, 1.0), (1e308 * s, -1.0)]
        for ring in (shell, list(reversed(shell))):
            triangle = gm.Polygon(ring)
            # Above the long diagonal (its y at x=0 is ~0): exterior.
            assert not gm.contains(triangle, gm.Point(0.0, 0.5)), (scale, ring)
            assert not gm.intersects(triangle, gm.Point(0.0, 0.5)), (scale, ring)
            # Below the diagonal, above the bottom edge: interior.
            assert gm.contains(triangle, gm.Point(5e307 * s, 0.0)), (scale, ring)
            # Raw coordinate keywords use the same point-predicate kernel.
            assert not gm.contains(triangle, x=0.0, y=0.5)
            assert gm.contains(triangle, x=5e307 * s, y=0.0)


def test_is_simple_dense_and_nullable_agree():
    simple = gm.LineString([(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)])
    complex_ = gm.LineString([(0.0, 0.0), (1.0, 0.0), (0.5, 0.0), (1.5, 0.0)])
    dense = gm.GeometryArray([simple, complex_] * 50)
    d = dense.is_simple
    assert bool(d[0]) is True
    assert bool(d[1]) is False
    # Nullable: missing rows → False sentinel; present rows match dense pattern
    mixed = [None if i % 3 == 0 else ([simple, complex_][i % 2]) for i in range(100)]
    nullable = gm.GeometryArray(mixed)
    n = nullable.is_simple
    for i, row in enumerate(mixed):
        if row is None:
            assert bool(n[i]) is False
        else:
            assert bool(n[i]) is bool(d[i % 2])

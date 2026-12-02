"""Construction and part views for SQL/MM values, including present empties."""

import struct

import gometry as gm
import pytest

SPACE = gm.Space(crs=3857, model='planar')


def test_curve_polygon_empty_shell_and_holes() -> None:
    empty = gm.from_wkt('CURVEPOLYGON ZM EMPTY').with_space(SPACE)
    assert isinstance(empty, gm.CurvePolygon)
    shell = empty.exterior
    assert isinstance(shell, gm.LineString)
    assert shell.coordinate_axes == 'XYZM'
    assert shell.space == SPACE
    assert gm.CurvePolygon(shell, iter(empty.interiors)) == empty
    assert gm.CurvePolygon([], space=SPACE) == gm.CurvePolygon(space=SPACE)
    assert gm.CurvePolygon(holes=iter(()), space=SPACE) == gm.CurvePolygon(space=SPACE)

    hole = [(0, 0), (1, 0), (1, 1)]
    with pytest.raises(gm.InvalidGeometryError, match='cannot have holes'):
        gm.CurvePolygon(holes=iter([hole]))
    with pytest.raises(gm.InvalidGeometryError, match='cannot have holes'):
        gm.CurvePolygon([], holes=[hole])
    with pytest.raises(TypeError, match='holes must be an iterable'):
        gm.CurvePolygon(holes=3)


def test_arc_uses_its_own_point_count_and_preserves_measures() -> None:
    with pytest.raises(gm.InvalidGeometryError, match=r'CircularString.*got 1'):
        gm.CircularString([(0, 0)])
    arc = gm.CircularString(x=[0, 1, 2], y=[0, 1, 0], m=[5, 6, 7], space=SPACE)
    line = gm.LineString(x=[2, 0], y=[0, 0], m=[7, 5], space=SPACE)
    road = gm.CompoundCurve(iter([arc, line]))
    assert road.curves == [arc, line]
    assert road.coordinate_axes == 'XYM'
    assert road.space == SPACE
    parcel = gm.CurvePolygon(road)
    assert parcel.exterior == road
    assert parcel.interiors == []
    assert parcel.coordinate_axes == 'XYM'
    assert parcel.space == SPACE
    with pytest.raises(gm.InvalidGeometryError, match='share its coordinate axes'):
        gm.CompoundCurve([arc, [(2, 0, 7), (0, 0, 5)]])


@pytest.mark.parametrize(
    ('keyword', 'is_single'),
    [
        ('POINT', True),
        ('MULTIPOINT', False),
        ('CIRCULARSTRING', True),
        ('COMPOUNDCURVE', True),
        ('CURVEPOLYGON', True),
        ('MULTICURVE', False),
        ('MULTISURFACE', False),
        ('POLYHEDRALSURFACE', False),
        ('TIN', False),
        ('TRIANGLE', True),
    ],
)
def test_typed_empty_parts_match_single_and_multipart_neighbors(
    keyword: str, is_single: bool
) -> None:
    value = gm.from_wkt(f'{keyword} ZM EMPTY').with_space(SPACE)
    expected = [value] if is_single else []
    assert value.is_empty
    assert value.num_geometries == len(expected)
    assert list(value.parts) == expected
    assert list(reversed(value.parts)) == expected
    assert all(type(part) is type(value) for part in value.parts)
    assert all(
        part.space == SPACE and part.coordinate_axes == 'XYZM' for part in value.parts
    )


def test_gathered_mixed_parts_distinguish_missing_and_both_empty_kinds() -> None:
    empty_arc = gm.CircularString(x=[], y=[], m=[], space=SPACE)
    empty_tin = gm.TIN(space=SPACE)
    arc = gm.CircularString([(0, 0), (1, 1), (2, 0)], space=SPACE)
    line = gm.LineString([(3, 0), (4, 0)], space=SPACE)
    road = gm.MultiCurve([line, arc])
    assert list(road) == [line, arc]
    assert road[-1] == arc
    assert road[::-1] == [arc, line]
    assert isinstance(road.parts[1], gm.CircularString)

    point = gm.Point(8, 8, space=SPACE)
    array = gm.GeometryArray([road, empty_arc, None, empty_tin, point])[
        [3, 0, 2, 1, 4, 0]
    ]
    assert list(array) == [empty_tin, road, None, empty_arc, point, road]
    assert array.num_geometries.tolist() == [0, 2, 0, 1, 1, 2]
    assert array.is_missing.tolist() == [False, False, True, False, False, False]
    groups = array.parts
    assert [None if group is None else list(group) for group in groups] == [
        [],
        [line, arc],
        None,
        [empty_arc],
        [point],
        [line, arc],
    ]


@pytest.mark.parametrize(
    'text',
    [
        'COMPOUNDCURVE M (CIRCULARSTRING M EMPTY)',
        'MULTICURVE M (EMPTY, CIRCULARSTRING M EMPTY)',
        'MULTISURFACE Z (EMPTY, CURVEPOLYGON Z EMPTY)',
        'POLYHEDRALSURFACE Z (EMPTY)',
        'TIN Z (EMPTY)',
    ],
)
def test_all_empty_components_remain_stored(text: str) -> None:
    value = gm.from_wkt(text)
    wkb = value.to_wkb()
    count = value.num_geometries
    assert count > 0
    assert value.is_empty
    assert gm.GeometryArray([None, value]).is_empty.tolist() == [False, True]
    assert gm.GeometryCollection([value]).is_empty
    assert gm.from_wkb(wkb).to_wkb() == wkb
    assert gm.from_wkt(value.to_wkt()).to_wkb() == wkb
    drawing = value.linearize()
    assert drawing.is_empty
    assert drawing.coordinate_axes == value.coordinate_axes
    assert drawing.num_geometries == count


@pytest.mark.parametrize(
    ('text', 'part_class', 'axes'),
    [
        ('MULTICURVE (EMPTY, EMPTY, (0 0 1, 1 1 2))', gm.LineString, 'XYZ'),
        (
            'MULTISURFACE (EMPTY, CURVEPOLYGON M (CIRCULARSTRING M (0 0 1, 1 0 2, 0 0 3)))',
            gm.Polygon,
            'XYM',
        ),
        ('TIN (EMPTY, ((0 0 1, 0 1 2, 1 0 3, 0 0 1)))', gm.Triangle, 'XYZ'),
    ],
)
def test_wkt_leading_bare_empty_inherits_inferred_member_axes(
    text: str, part_class: type[gm.Geometry], axes: str
) -> None:
    value = gm.from_wkt(text)
    assert not value.is_empty
    assert value.coordinate_axes == axes
    first = value.parts[0]
    assert type(first) is part_class
    assert first.is_empty
    assert first.coordinate_axes == axes
    assert value.parts[-1].coordinate_axes == axes
    assert gm.from_wkt(value.to_wkt()) == value
    assert gm.from_wkb(value.to_wkb()) == value


def test_wkb_open_triangle_uses_shared_polygon_ring_admission() -> None:
    ring = struct.pack('<I6d', 3, 0, 0, 0, 1, 1, 0)
    wkb = struct.pack('<BII', 1, 17, 1) + ring
    expected = gm.from_wkt('TRIANGLE ((0 0, 0 1, 1 0))')
    assert isinstance(expected, gm.Triangle)
    assert gm.from_wkb(wkb) == expected
    assert expected.exterior.to_wkt() == 'LINESTRING (0 0, 0 1, 1 0, 0 0)'
    open_z = struct.pack('<BIII12d', 1, 1017, 1, 4, 0, 0, 1, 0, 1, 2, 1, 0, 3, 0, 0, 4)
    with pytest.raises(gm.ParseError):
        gm.from_wkb(open_z)


def test_native_coordinate_views_preserve_measures_not_space() -> None:
    arc = gm.from_wkt('CIRCULARSTRING M (0 0 5, 1 1 6, 2 0 7)').with_space(SPACE)
    coords = arc.coords
    assert coords.coordinate_axes == 'XYM'
    assert gm.CircularString(coords, space=SPACE) == arc
    assert gm.CircularString(coords).crs is None
    assert gm.LineString(coords).to_wkt() == 'LINESTRING M (0 0 5, 1 1 6, 2 0 7)'
    assert gm.LineString(list(coords)).coordinate_axes == 'XYZ'
    assert gm.MultiPoint(coords).coordinate_axes == 'XYM'
    assert gm.MultiLineString([coords])[0].coordinate_axes == 'XYM'
    assert gm.line_strings([coords])[0].coordinate_axes == 'XYM'
    points = gm.points(coords, z=9)
    assert points[1] == gm.Point(1, 1, z=9, m=6)


def test_selected_and_empty_native_coordinate_views() -> None:
    triangle = gm.from_wkt('TRIANGLE ZM ((0 0 4 5, 1 0 4 6, 0 1 4 7, 0 0 4 5))')
    selected = triangle.coords.select('XYM')
    assert gm.Triangle(selected).coordinate_axes == 'XYM'
    assert gm.polygons([selected])[0] == gm.Polygon(selected)
    assert gm.polygons([[selected]])[0] == gm.Polygon(selected)
    empty = gm.from_wkt('CIRCULARSTRING M EMPTY')
    assert gm.CircularString(empty.coords) == empty
    assert gm.LineString(empty.coords).coordinate_axes == 'XYM'
    with pytest.raises(gm.InvalidGeometryError, match='missing an ordinate'):
        gm.LineString(gm.LineString([(0, 0), (1, 1)]).coords.select('XYM'))


def test_native_coordinate_views_follow_gathered_row_order() -> None:
    first = gm.Point(0, 0, m=5, space=SPACE)
    second = gm.Point(1, 1, m=6, space=SPACE)
    coords = gm.GeometryArray([first, None, second])[[2, 1, 0, 2]].coords
    line = gm.LineString(coords)
    assert line.to_wkt() == 'LINESTRING M (1 1 6, 0 0 5, 1 1 6)'
    assert line.crs is None
    assert gm.LineString(coords.select('XY'), m=[7, 8, 9]).to_wkt() == (
        'LINESTRING M (1 1 7, 0 0 8, 1 1 9)'
    )

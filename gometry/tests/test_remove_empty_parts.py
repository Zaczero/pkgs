"""Explicit removal of empty members without changing retained geometry."""

from __future__ import annotations

import gometry as gm
import pytest


@pytest.mark.parametrize(
    ('source_wkt', 'expected_wkt'),
    [
        (
            'MULTIPOINT ZM (EMPTY,(1 2 3 4),EMPTY,(5 6 7 8))',
            'MULTIPOINT ZM ((1 2 3 4),(5 6 7 8))',
        ),
        (
            'MULTILINESTRING (EMPTY,(0 0,1 1),EMPTY,(2 2,3 3))',
            'MULTILINESTRING ((0 0,1 1),(2 2,3 3))',
        ),
        (
            'MULTIPOLYGON (EMPTY,((0 0,1 0,0 1,0 0)),EMPTY,((2 2,3 2,2 3,2 2)))',
            'MULTIPOLYGON (((0 0,1 0,0 1,0 0)),((2 2,3 2,2 3,2 2)))',
        ),
        ('MULTIPOINT ZM (EMPTY, EMPTY)', 'MULTIPOINT ZM EMPTY'),
        ('MULTILINESTRING M (EMPTY, EMPTY)', 'MULTILINESTRING M EMPTY'),
        ('MULTIPOLYGON Z (EMPTY, EMPTY)', 'MULTIPOLYGON Z EMPTY'),
        (
            'GEOMETRYCOLLECTION Z (MULTIPOINT (EMPTY), GEOMETRYCOLLECTION (POINT EMPTY))',
            'GEOMETRYCOLLECTION Z EMPTY',
        ),
        (
            'GEOMETRYCOLLECTION (POINT Z EMPTY, GEOMETRYCOLLECTION (MULTIPOINT (EMPTY, (1 2)), '
            'MULTIPOLYGON (EMPTY)), LINESTRING (0 0, 1 1))',
            'GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (MULTIPOINT ((1 2))), LINESTRING (0 0, 1 1))',
        ),
    ],
)
def test_prunes_members_in_order_and_keeps_container_types(
    source_wkt: str, expected_wkt: str
) -> None:
    source = gm.from_wkt(source_wkt)
    expected = gm.from_wkt(expected_wkt)
    original = source.to_wkb()
    result = source.remove_empty_parts()
    assert type(result) is type(source)
    assert result.to_wkt() == expected.to_wkt()
    assert result.coordinate_axes == expected.coordinate_axes
    assert result.remove_empty_parts().to_wkb() == result.to_wkb()
    assert source.to_wkb() == original


def test_tiny_polygon_survives_until_explicit_vertex_tolerance_collapses_it() -> None:
    # A thin, valid triangle with two distinct vertices about 1e-14 apart.
    source = gm.from_wkt(
        'MULTIPOLYGON (((20 20,20.00000000000001 20,20 21,20 20)),((0 0,1 0,0 1,0 0)))'
    )
    assert source.is_valid
    assert source.remove_empty_parts().to_wkb() == source.to_wkb()
    assert len(source.__geo_interface__['coordinates']) == 2

    collapsed = source.remove_repeated_points(tolerance=1e-10)
    assert len(collapsed.parts) == 2
    assert collapsed.parts[0].is_empty
    with pytest.raises(gm.InvalidGeometryError):
        _ = collapsed.__geo_interface__

    result = collapsed.remove_empty_parts()
    assert isinstance(result, gm.MultiPolygon)
    assert len(result.parts) == 1
    assert result.parts[0].to_wkb() == source.parts[1].to_wkb()
    assert len(result.__geo_interface__['coordinates']) == 1
    assert len(collapsed.parts) == 2


def test_mixed_array_preserves_missing_and_typed_empty_rows() -> None:
    array = gm.from_wkt(
        [
            'MULTIPOLYGON (EMPTY, ((0 0,1 0,0 1,0 0)))',
            None,
            'MULTIPOLYGON EMPTY',
            'GEOMETRYCOLLECTION (POINT Z EMPTY, POINT (0 1))',
        ],
        crs=4326,
        epoch=2020.0,
    )[[3, 1, 2, 0, 3]]
    result = array.remove_empty_parts()
    assert result.space == array.space
    assert result.to_wkt() == [
        'GEOMETRYCOLLECTION (POINT (0 1))',
        None,
        'MULTIPOLYGON EMPTY',
        'MULTIPOLYGON (((0 0, 1 0, 0 1, 0 0)))',
        'GEOMETRYCOLLECTION (POINT (0 1))',
    ]


def test_packed_array_keeps_selected_rows_and_coordinates() -> None:
    array = gm.points([0, 1, 2], [9, 8, 7], z=[3, 4, 5])[[2, 0, 2]]
    result = array.remove_empty_parts()
    assert result.to_wkb() == array.to_wkb()


def test_keeps_retained_full_and_selected_polygon() -> None:
    space = gm.Space(crs=4326, epoch=2020.0, model='spherical')
    full = gm.Polygon.full(space=space)
    selected = gm.from_wkt(
        'POLYGON ((0 0,0 1,1 0,0 0))', space=space, convention='left'
    )
    empty = gm.from_wkt('POLYGON EMPTY', space=space)
    source = gm.GeometryCollection([full, empty, selected])
    result = source.remove_empty_parts()
    assert result.space == space
    assert len(result.parts) == 2
    assert result.parts[0] == full
    assert not result.parts[0].is_empty
    assert result.parts[1] == selected
    assert gm.covers(result.parts[1], gm.Point(90, 0, space=space))


def test_extended_members_are_not_rewritten() -> None:
    collection = gm.from_wkt('GEOMETRYCOLLECTION (CIRCULARSTRING EMPTY, POINT (0 0))')
    assert (
        collection.remove_empty_parts().to_wkt() == 'GEOMETRYCOLLECTION (POINT (0 0))'
    )
    arc = gm.from_wkt('CIRCULARSTRING (0 0, 1 1, 2 0)')
    with pytest.raises(gm.GeometryTypeError, match='remove_empty_parts'):
        gm.GeometryCollection([arc]).remove_empty_parts()

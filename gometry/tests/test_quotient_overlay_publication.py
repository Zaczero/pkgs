"""Original Chart selection survives scalar and gathered publication."""

import math

import gometry as gm
import pytest


@pytest.mark.parametrize(
    'source_first', [False, True], ids=['clip-first', 'source-first']
)
def test_thin_chart_face_and_true_contact_survive_publication(
    source_first: bool,
) -> None:
    space = gm.Space(crs=4326, model='chart')
    x = 170.0
    east = math.nextafter(x, math.inf)
    wedge = gm.Polygon([(x, 0), (east, 3), (east, 4), (x, 0)], space=space)
    clip = gm.Polygon([(169, 0), (-170, 0), (-170, 1), (169, 1), (169, 0)], space=space)
    tangent = gm.Polygon(
        [(169, -1), (-170, -1), (-170, 0), (169, 0), (169, -1)], space=space
    )
    assert gm.relate(wedge, clip)[0] == '2'
    face = gm.intersection(*((wedge, clip) if source_first else (clip, wedge)))
    point = gm.intersection(*((wedge, tangent) if source_first else (tangent, wedge)))
    assert isinstance(face, gm.Polygon) and face.is_valid and not face.is_empty
    assert isinstance(point, gm.Point) and point.x == x and point.y == 0.0

    source = gm.GeometryArray([wedge, None, wedge], space=space)[[2, 1, 0, 2]]
    clips = gm.GeometryArray([tangent, clip, clip], space=space)[[1, 2, 0, 1]]
    batch = gm.intersection(*((source, clips) if source_first else (clips, source)))
    assert batch.is_missing.tolist() == [False, True, False, False]
    assert batch.space == space
    assert batch[0].to_wkb() == batch[3].to_wkb() == face.to_wkb()
    assert batch[2].to_wkb() == point.to_wkb()


def test_chart_polygon_fields_follow_occupied_components() -> None:
    space = gm.Space(crs=4326, model='chart')
    outer = gm.from_wkt(
        'POLYGON Z ((170 -10 7, -170 -10 7, -170 10 7, 170 10 7, 170 -10 7))',
        space=space,
    )
    inner = gm.from_wkt('POLYGON ((175 -2, 178 -2, 178 2, 175 2, 175 -2))', space=space)
    xy = gm.from_wkt(
        'POLYGON ((170 -10, -180 -10, -180 0, 170 0, 170 -10))', space=space
    )
    xyz = gm.from_wkt(
        'POLYGON Z ((-180 0 9, -170 0 9, -170 10 9, -180 10 9, -180 0 9))',
        space=space,
    )
    assert gm.relate(xy, xyz)[4] == '0'
    for left, right in ((outer, inner), (inner, outer)):
        clipped = gm.intersection(left, right)
        assert gm.equals(clipped, inner) and not clipped.has_z
        gathered = gm.GeometryArray([left, None, left], space=space)[[2, 1, 0]]
        rows = gm.intersection(gathered, right)
        assert rows.is_missing.tolist() == [False, True, False]
        assert rows[0].to_wkb() == rows[2].to_wkb() == clipped.to_wkb()

    for left, right in ((xy, xyz), (xyz, xy)):
        result = gm.union(left, right)
        assert isinstance(result, gm.GeometryCollection)
        assert sorted(part.has_z for part in result.parts) == [False, True]
        original_parts = {part.has_z: part for part in result.parts}
        assert gm.equals(original_parts[False], xy)
        assert gm.equals(original_parts[True], xyz)
        gathered = gm.GeometryArray([left, None, left], space=space)[[2, 1, 0]]
        rows = gm.union(gathered, right)
        assert rows.is_missing.tolist() == [False, True, False]
        assert rows[0].to_wkb() == rows[2].to_wkb() == result.to_wkb()

"""A change of angular convention preserves the physical seam and occupied side."""

import gometry as gm

from tests._support import EAST_DEGREE_SOUTH_LATITUDE_CRS, WEST_RADIAN_SOUTH_GRAD_CRS


def test_axis_reflection_keeps_one_short_arc_across_both_seam_banks() -> None:
    source = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='spherical')
    target = gm.Space(crs='OGC:CRS84', model='spherical')
    line = gm.LineString([(179, -10), (-179, -10)], space=source)
    expected = gm.LineString([(179, 10), (-179, 10)], space=target)
    assert gm.equals(line.to_space(target), expected)
    assert gm.equals(expected.to_space(source), line)
    assert set(gm.geohash_cover(line, 1, cell_rule='bbox').token) == {'8', 'x'}
    assert set(gm.geohash_cover(line, 1).token) == {'8', 'x'}
    assert set(gm.tile_cover(line, 1).token) == {'0', '1'}


def test_west_radians_and_south_grads_cross_their_own_cut() -> None:
    source = gm.Space(crs=WEST_RADIAN_SOUTH_GRAD_CRS, model='spherical')
    line = gm.LineString([(-3.13, -10), (3.13, -10)], space=source)
    assert set(gm.geohash_cover(line, 1).token) == {'8', 'x'}


def test_axis_reflection_preserves_the_occupied_side_of_a_seam_ring() -> None:
    source = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='spherical')
    target = gm.Space(crs='OGC:CRS84', model='spherical')
    region = gm.Polygon(
        [(179, -10), (-179, -10), (-179, -12), (179, -12)], space=source
    )
    image = region.to_space(target)
    assert gm.covers(image, gm.Point(180, 11, space=target))
    assert not gm.covers(image, gm.Point(0, 11, space=target))
    assert set(gm.geohash_cover(region, 1).token) == {'8', 'x'}


def test_south_positive_cap_keeps_physical_north() -> None:
    source = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='spherical')
    target = gm.Space(crs='OGC:CRS84', model='spherical')
    cap = gm.from_wkt(
        'POLYGON ((-135 -81,-45 -81,45 -81,135 -81,-135 -81))',
        space=source,
        convention='smaller',
    )
    image = cap.to_space(target)
    assert gm.covers(image, gm.Point(0, 90, space=target))
    assert not gm.covers(image, gm.Point(0, -90, space=target))


def test_directed_seam_exclusion_keeps_both_poles() -> None:
    source = gm.Space(crs='OGC:CRS84', model='spherical')
    target = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='spherical')
    region = gm.from_wkt(
        'POLYGON ((170 10,170 20,-170 20,-170 10,170 10))',
        space=source,
        convention='left',
    )
    image = region.to_space(target)
    assert gm.covers(image, gm.Point(0, 90, space=target))
    assert gm.covers(image, gm.Point(0, -90, space=target))
    assert gm.covers(image, gm.Point(0, -15, space=target))
    assert not gm.covers(image, gm.Point(179, -15, space=target))


def test_both_poles_on_the_boundary_of_a_lune() -> None:
    source = gm.Space(crs='OGC:CRS84', model='spherical')
    target = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='spherical')
    region = gm.from_wkt(
        'POLYGON ((170 90,170 0,170 -90,-170 0,170 90))',
        space=source,
        convention='smaller',
    )
    image = region.to_space(target)
    assert gm.covers(image, gm.Point(180, 0, space=target))
    assert not gm.covers(image, gm.Point(0, 0, space=target))


def test_exact_axis_change_does_not_publish_internal_cube_crossings() -> None:
    source = gm.Space(crs='OGC:CRS84', model='spherical')
    target = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='spherical')
    # All six axial directions lie on this ring. The final oblique edge
    # crosses a cube wall; inserting a rounded contact there changes the arc.
    region = gm.from_wkt(
        'POLYGON ((0 90,0 0,90 0,0 -90,180 0,-90 0,-80 20,-40 30,0 90))',
        space=source,
        convention='left',
    )
    image = region.to_space(target)
    assert gm.equals(image, region.to_space_vertices(target))
    assert gm.covers(image, gm.Point(45, -45, space=target))
    assert not gm.covers(image, gm.Point(45, 45, space=target))


def test_common_prime_meridian_cancels_under_a_latitude_axis_change() -> None:
    south = EAST_DEGREE_SOUTH_LATITUDE_CRS.replace('"Greenwich",0,', '"Local",2,')
    source = gm.Space(crs=south.replace('south', 'north'), model='spherical')
    target = gm.Space(crs=south, model='spherical')
    region = gm.from_wkt(
        'POLYGON ((40 10,40 20,50 20,50 10,40 10))', space=source, convention='left'
    )
    image = region.to_space(target)
    assert gm.equals(image, region.to_space_vertices(target))
    assert not gm.covers(image, gm.Point(45, -15, space=target))


def test_directed_seam_exclusion_on_chart_keeps_both_poles() -> None:
    source = gm.Space(crs='OGC:CRS84', model='spherical')
    target = gm.Space(crs=EAST_DEGREE_SOUTH_LATITUDE_CRS, model='chart')
    region = gm.from_wkt(
        'POLYGON ((170 10,170 20,-170 20,-170 10,170 10))',
        space=source,
        convention='left',
    )
    image = region.to_space(target, tolerance=10000)
    assert gm.covers(image, gm.Point(0, 90, space=target))
    assert gm.covers(image, gm.Point(0, -90, space=target))
    assert not gm.covers(image, gm.Point(179, -15, space=target))

"""Planar drawings of selected spherical regions, including both chart banks."""

from __future__ import annotations

import math

import gometry as gm
import pytest

_SPHERE = gm.Space(crs=4326, model='spherical')
_PLANE = gm.Space(crs=4326)
_RADIANS = (
    'GEOGCS["WGS 84 rad",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0],UNIT["radian",1],'
    'AXIS["Longitude",EAST],AXIS["Latitude",NORTH]]'
)


def test_crossing_hole_and_curved_edges_on_both_banks() -> None:
    source = gm.from_wkt(
        'POLYGON ((170 10,-170 10,-170 20,170 20,170 10),'
        '(175 13,175 17,-175 17,-175 13,175 13))',
        space=_SPHERE,
    )
    drawing = source.to_space(_PLANE, tolerance=1000)
    assert drawing.is_valid
    assert drawing.geometry_type == 'MultiPolygon'
    assert not gm.covers(drawing, gm.Point(0, 15, space=_PLANE))
    for side in (-1, 1):
        # The short great-circle arcs bow north of both endpoint latitudes.
        assert gm.covers(drawing, gm.Point(side * 180, 20.15, space=_PLANE))
        assert not gm.covers(drawing, gm.Point(side * 180, 10.05, space=_PLANE))
        assert not gm.covers(drawing, gm.Point(side * 179, 15, space=_PLANE))
        assert gm.covers(drawing, gm.Point(side * 173, 15, space=_PLANE))


@pytest.mark.parametrize('pole', [-90, 90])
def test_cap_closes_only_over_selected_pole(pole: int) -> None:
    cap = gm.from_wkt(
        f'POLYGON ((-135 {pole * 0.9},-45 {pole * 0.9},45 {pole * 0.9},'
        f'135 {pole * 0.9},-135 {pole * 0.9}))',
        space=_SPHERE,
        convention='smaller',
    )
    drawing = cap.to_space(_PLANE, tolerance=10000)
    assert drawing.is_valid
    for lon in (-180, 0, 180):
        assert gm.covers(drawing, gm.Point(lon, pole, space=_PLANE))
        assert not gm.covers(drawing, gm.Point(lon, -pole, space=_PLANE))
    with pytest.raises(gm.TransformError):
        cap.to_space(gm.Space(crs=3857))


def test_directed_exclusion_retains_both_poles_in_array() -> None:
    source = gm.from_wkt(
        'POLYGON ((170 10,170 20,-170 20,-170 10,170 10))',
        space=_SPHERE,
        convention='left',
    )
    rows = gm.GeometryArray([None, source]).to_space(_PLANE, tolerance=10000)
    assert rows[0] is None
    drawing = rows[1]
    assert drawing is not None and drawing.is_valid
    for pole in (-90, 90):
        assert gm.covers(drawing, gm.Point(0, pole, space=_PLANE))
    assert gm.covers(drawing, gm.Point(0, 15, space=_PLANE))
    assert not gm.covers(drawing, gm.Point(179, 15, space=_PLANE))


def test_boundary_free_full_draws_the_whole_world() -> None:
    world = gm.Polygon.full(space=_SPHERE).to_space(_PLANE)
    assert world.is_valid
    assert gm.equals(world, gm.box(-180, -90, 180, 90, space=_PLANE))


def test_seam_edge_uses_only_the_occupied_side() -> None:
    region = gm.Polygon([(180, 10), (-170, 10), (-170, 20), (180, 20)], space=_SPHERE)
    drawing = region.to_space(gm.Space(crs='OGC:CRS84'), tolerance=10000)
    assert drawing.is_valid
    assert gm.covers(drawing, gm.Point(-180, 15, space=drawing.space))
    assert not gm.covers(drawing, gm.Point(180, 15, space=drawing.space))


@pytest.mark.parametrize(
    ('west', 'east', 'pole'), [(-60, 60, 90), (0, 90, 90), (-60, 30, -90)]
)
def test_pole_vertex_closes_between_incident_meridians(
    west: int, east: int, pole: int
) -> None:
    latitude = 80 if pole > 0 else -80
    source = gm.from_wkt(
        f'POLYGON (({west} {latitude},{east} {latitude},150 {pole},{west} {latitude}))',
        space=_SPHERE,
        convention='smaller',
    )
    drawing = source.to_space(_PLANE, tolerance=10000)
    assert drawing.is_valid
    assert drawing.geometry_type == 'Polygon'
    for lon in (west, (west + east) / 2, east):
        assert gm.covers(drawing, gm.Point(lon, pole, space=_PLANE))
    assert not gm.covers(drawing, gm.Point(150, pole, space=_PLANE))


def test_native_grad_cut_and_disjoint_component() -> None:
    source = gm.from_wkt(
        'MULTIPOLYGON (((190 10,-190 10,-190 20,190 20,190 10)),'
        '((5 5,10 5,10 10,5 10,5 5)))',
        space=gm.Space(crs=4807, model='spherical'),
    )
    plane = gm.Space(crs=4807)
    drawing = source.to_space(plane, tolerance=10000)
    assert drawing.is_valid
    for lon in (-200, 200):
        assert gm.covers(drawing, gm.Point(lon, 15, space=plane))
    assert gm.covers(drawing, gm.Point(7, 7, space=plane))
    assert not gm.covers(drawing, gm.Point(180, 15, space=plane))


def test_radian_chart_cut_has_two_banks_at_one_great_circle_crossing() -> None:
    plane = gm.Space(crs=_RADIANS)
    x, low, high = 0.96 * math.pi, 0.1 * math.pi, 0.2 * math.pi
    source = gm.Polygon(
        [(x, low), (-x, low), (-x, high), (x, high)],
        space=gm.Space(crs=_RADIANS, model='spherical'),
    )
    drawing = source.to_space(plane, tolerance=10000)
    assert drawing.is_valid
    assert drawing.geometry_type == 'MultiPolygon'
    # Symmetric endpoints on a parallel meet the seam at the arc's apex.
    apex = math.atan(math.tan(low) / math.cos(math.pi - x))
    for bank in (-math.pi, math.pi):
        assert gm.covers(drawing, gm.Point(bank, apex + 1e-8, space=plane))
        assert not gm.covers(drawing, gm.Point(bank, apex - 1e-8, space=plane))


@pytest.mark.parametrize('side', [-1, 1])
def test_literal_radian_meridian_keeps_its_own_bank(side: int) -> None:
    # Binary64 pi is just inside the physical cut. It must not be identified
    # with a generated wall, or with the stored point at the opposite sign.
    plane = gm.Space(crs=_RADIANS)
    west, east = sorted((side * math.pi, side * 3.0))
    source = gm.Polygon(
        [(west, 0.1), (east, 0.1), (east, 0.3), (west, 0.3)],
        space=gm.Space(crs=_RADIANS, model='spherical'),
    )
    drawing = source.to_space(plane, tolerance=10000)
    assert drawing.is_valid
    assert drawing.geometry_type == 'Polygon'
    assert gm.covers(drawing, gm.Point(side * math.pi, 0.2, space=plane))
    assert not gm.covers(drawing, gm.Point(-side * math.pi, 0.2, space=plane))

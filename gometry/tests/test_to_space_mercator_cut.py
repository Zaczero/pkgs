"""Forward Mercator cuts are relative to the selected operation, not Greenwich."""

import math
from typing import Literal

import gometry as gm
import pytest

PACIFIC = '+proj=merc +lon_0=180 +datum=WGS84 +units=m +type=crs'
OFFSET = '+proj=merc +lon_0=30 +x_0=500000 +datum=WGS84 +units=m +type=crs'
HALF = 6378137 * math.pi
DEGREE = HALF / 180


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_pacific_mercator_preserves_incident_banks_and_fields(
    model: Literal['chart', 'spherical'],
) -> None:
    source = gm.Space(crs=4326, model=model)
    target = gm.Space(crs=PACIFIC)
    crossing = gm.LineString([(-1, 0, 3, 10), (1, 0, 5, 20)], space=source)
    result = crossing.to_space(target)
    assert isinstance(result, gm.MultiLineString)
    east, west = result.parts
    assert tuple(east.coords[0]) == pytest.approx((HALF - DEGREE, 0, 3, 10))
    assert tuple(east.coords[-1]) == pytest.approx((HALF, 0, 4, 15))
    assert tuple(west.coords[0]) == pytest.approx((-HALF, 0, 4, 15))
    assert tuple(west.coords[-1]) == pytest.approx((-HALF + DEGREE, 0, 5, 20))
    raw = crossing.to_space(target, force_over=True)
    assert isinstance(raw, gm.LineString)
    assert raw.bounds == pytest.approx((-HALF - DEGREE, 0, -HALF + DEGREE, 0))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_pacific_mercator_center_is_continuous(
    model: Literal['chart', 'spherical'],
) -> None:
    source = gm.Space(crs=4326, model=model)
    line = gm.LineString([(179, 0), (-179, 0)], space=source)
    result = line.to_space(gm.Space(crs=PACIFIC))
    assert isinstance(result, gm.LineString)
    assert result.bounds == pytest.approx((-DEGREE, 0, DEGREE, 0))
    adjacent = gm.LineString([(-2, 0), (-1, 0)], space=source)
    target = gm.Space(crs=PACIFIC)
    projected = adjacent.to_space(target)
    vertices = adjacent.to_space_vertices(target)
    assert isinstance(projected, gm.LineString)
    assert projected.coords[0] == vertices.coords[0]
    assert projected.coords[-1] == vertices.coords[-1]
    assert gm.equals(projected, vertices)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_mercator_offset_bank_and_false_easting(
    model: Literal['chart', 'spherical'],
) -> None:
    source = gm.Space(crs=4326, model=model)
    line = gm.LineString([(-150, 0), (-151, 0)], space=source)
    target = gm.Space(crs=gm.CRS(OFFSET).to_wkt())
    result = line.to_space(target)
    assert result.bounds == pytest.approx((500000 + HALF - DEGREE, 0, 500000 + HALF, 0))
    assert line.to_space(target, force_over=True).bounds == pytest.approx((
        500000 - HALF - DEGREE,
        0,
        500000 - HALF,
        0,
    ))
    pdc = gm.LineString([(-30, 0), (-31, 0)], space=source)
    assert pdc.to_space(gm.Space(crs=3832)).bounds == pytest.approx((
        HALF - DEGREE,
        0,
        HALF,
        0,
    ))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_mercator_keeps_the_original_cut_fraction(
    model: Literal['chart', 'spherical'],
) -> None:
    # Translating either longitude by 180 first rounds it onto the cut.
    source = gm.Space(crs=4326, model=model)
    line = gm.LineString([(-1e-15, -1, 0, 0), (1e-15, 1, 20, 100)], space=source)
    projected = line.to_space(gm.Space(crs=PACIFIC), tolerance=100)
    assert isinstance(projected, gm.MultiLineString)
    east, west = projected.parts
    assert east.coords[-1] == pytest.approx((HALF, 0, 10, 50), abs=1e-7)
    assert west.coords[0] == pytest.approx((-HALF, 0, 10, 50), abs=1e-7)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_mercator_sews_the_native_seam_only(
    model: Literal['chart', 'spherical'],
) -> None:
    source = gm.Space(crs=4326, model=model)
    line = gm.LineString([(-1, 0), (1, 0), (179, 0), (-179, 0)], space=source)
    result = line.to_space(gm.Space(crs=PACIFIC), tolerance=100)
    assert isinstance(result, gm.MultiLineString)
    short, long = result.parts
    assert short.bounds == pytest.approx((HALF - DEGREE, 0, HALF, 0))
    assert long.bounds == pytest.approx((-HALF, 0, DEGREE, 0))


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_mercator_contact_retains_explicit_point_and_incident_line(
    model: Literal['chart', 'spherical'],
) -> None:
    source = gm.Space(crs=4326, model=model)
    target = gm.Space(crs=PACIFIC)
    point = gm.Point(360, 0, z=2, m=3, space=source)
    isolated = gm.Point(-360, 1, z=9, m=10, space=source)
    line = gm.LineString([(0, 0, 5, 6), (-1, 0, 7, 8)], space=source)
    mixed = gm.GeometryCollection([point, isolated, line])
    site, other, edge = mixed.to_space(target).parts
    assert site == point.to_space(target)
    assert other == isolated.to_space(target)
    assert gm.equals(edge, line.to_space(target))
    assert site.x == pytest.approx(-HALF)
    assert edge.coords[0] == pytest.approx((HALF, 0, 5, 6))


WGS84_SOUTH_WEST_GRADS = (
    'GEOGCRS["WGS 84 south-west grads",'
    'DATUM["World Geodetic System 1984",'
    'ELLIPSOID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
    'CS[ellipsoidal,2],'
    'AXIS["Longitude",west,ORDER[1]],'
    'AXIS["Latitude",south,ORDER[2]],'
    'ANGLEUNIT["grad",0.015707963267948967]]'
)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_mercator_west_positive_grad_banks(
    model: Literal['chart', 'spherical'],
) -> None:
    source = gm.Space(crs=WGS84_SOUTH_WEST_GRADS, model=model)
    target = gm.Space(crs=PACIFIC)
    line = gm.LineString([(1, 0), (-1, 0)], space=source)
    result = line.to_space(target)
    assert isinstance(result, gm.MultiLineString)
    east, west = result.parts
    assert east.bounds == pytest.approx((HALF - 0.9 * DEGREE, 0, HALF, 0))
    assert west.bounds == pytest.approx((-HALF, 0, -HALF + 0.9 * DEGREE, 0))

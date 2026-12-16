"""The spherical cut is an exact half turn, not the nearest native float."""

from math import nextafter, pi

import gometry as gm
import pytest

WGS84_RADIANS = (
    'GEOGCRS["WGS 84 radians",DATUM["World Geodetic System 1984",'
    'ELLIPSOID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
    'CS[ellipsoidal,2],AXIS["Longitude",east,ORDER[1]],'
    'AXIS["Latitude",north,ORDER[2]],ANGLEUNIT["radian",1]]'
)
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
WGS84_SOUTH_WEST_RADIANS = (
    'GEOGCRS["WGS 84 west radians",DATUM["World Geodetic System 1984",'
    'ELLIPSOID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],'
    'CS[ellipsoidal,2],AXIS["Longitude",west,ORDER[1]],'
    'AXIS["Latitude",south,ORDER[2]],ANGLEUNIT["radian",1]]'
)


@pytest.mark.parametrize(
    ('crs', 'start', 'end'),
    [(WGS84_RADIANS, pi, -3.12), (WGS84_SOUTH_WEST_RADIANS, -pi, 3.12)],
)
def test_radian_endpoint_is_strictly_inside_its_bank(
    crs: str, start: float, end: float
) -> None:
    source = gm.Space(crs=crs, model='spherical')
    line = gm.LineString([(start, 0, 3, 7), (end, 0, 9, 13)], space=source)
    image = line.to_space(gm.Space(crs=crs))
    assert isinstance(image, gm.MultiLineString)
    first, last = image.parts
    assert first.coords[0] == (nextafter(start, 0), 0, 3, 7)
    cut = first.coords[-1]
    assert cut[0] == start
    assert last.coords[0] == (-start, *cut[1:])
    assert last.coords[-1] == (end, 0, 9, 13)
    # The field station is measured from the authored ray, not the
    # inward-rounded coordinate or an assumed incidence at the endpoint.
    assert 3 < cut[2] < 3.0000000000001
    assert 7 < cut[3] < 7.0000000000001


def test_radian_field_station_uses_the_authored_turn() -> None:
    source = gm.Space(crs=WGS84_RADIANS, model='spherical')
    line = gm.LineString([(3 * pi, 0, 0, 0), (-3.12, 0, 1, 1)], space=source)
    image = line.to_space(gm.Space(crs=WGS84_RADIANS))
    assert isinstance(image, gm.MultiLineString)
    first, last = image.parts
    assert first.coords[0] == (nextafter(pi, 0), 0, 0, 0)
    cut = first.coords[-1]
    assert cut[0] == pi
    assert last.coords[0] == (-pi, *cut[1:])
    # 3 * binary64 pi falls about 3.67e-16 radians short of the cut
    # on a 0.02159-radian arc. Subtracting a floating turn first would
    # instead give the field station of binary64 pi, about 5.7e-15.
    assert 1.6e-14 < cut[2] < 1.8e-14
    assert cut[3] == cut[2]


@pytest.mark.parametrize(
    ('crs', 'start', 'end'), [(4326, 180, -179), (WGS84_SOUTH_WEST_GRADS, 200, -199)]
)
def test_exact_half_turn_has_only_the_incident_bank(
    crs: str | int, start: float, end: float
) -> None:
    source = gm.Space(crs=crs, model='spherical')
    line = gm.LineString([(start, 0, 3, 7), (end, 0, 9, 13)], space=source)
    image = line.to_space(gm.Space(crs=crs))
    assert isinstance(image, gm.LineString)
    assert image.coords[0] == (-start, 0, 3, 7)
    assert image.coords[-1] == (end, 0, 9, 13)


def test_radian_endpoint_on_same_bank_projects_without_split() -> None:
    source = gm.Space(crs=WGS84_RADIANS, model='spherical')
    line = gm.LineString([(-pi, 0), (-3.12, 0)], space=source)
    image = line.to_space(gm.Space(crs=3857))
    assert isinstance(image, gm.LineString)
    assert image.coords[0][0] == pytest.approx(-pi * 6378137, rel=1e-15)
    assert image.coords[-1][0] == pytest.approx(-3.12 * 6378137, rel=1e-15)

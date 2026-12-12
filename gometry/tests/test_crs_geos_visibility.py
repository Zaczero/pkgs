"""Geostationary projection sees only the cap facing the satellite."""

import math

import gometry as gm
import pytest

_SPHERE = '+proj=geos +a=6378169 +b=6378169 +h=35785832 +lon_0=0 +units=m +type=crs'


def test_geos_antipode_is_not_the_image_center() -> None:
    assert gm.crs_transform(4326, _SPHERE, 0, 0) == (0, 0)
    with pytest.raises(gm.TransformError, match='outside of projection domain'):
        gm.crs_transform(4326, _SPHERE, 180, 0)
    with pytest.raises(gm.TransformError, match='outside of projection domain'):
        gm.crs_transform(4326, _SPHERE, [0, 180], [0, 0])


@pytest.mark.parametrize('sweep', ['x', 'y'])
def test_geos_limb_and_wrapped_longitude(sweep: str) -> None:
    # With h = R the tangent point is 60 degrees from the subsatellite
    # point. The corresponding scan angle at the satellite is 30 degrees.
    target = (
        f'+proj=geos +R=6378169 +h=6378169 +lon_0=170 +sweep={sweep} +units=m +type=crs'
    )
    extent = 6378169 * math.pi / 6
    assert gm.crs_transform(4326, target, 170, 60) == pytest.approx(
        (0, extent), abs=1e-8
    )
    assert gm.crs_transform(4326, target, -130.000001, 0) == pytest.approx(
        (extent, 0), abs=1e-8
    )
    with pytest.raises(gm.TransformError, match='outside of projection domain'):
        gm.crs_transform(4326, target, -129.999999, 0)
    # Neither offset exceeds 60 degrees alone, but together they hide the point.
    with pytest.raises(gm.TransformError, match='outside of projection domain'):
        gm.crs_transform(4326, target, -140, 50)

    x, y = gm.crs_transform(4326, target, 190, 30)
    assert gm.crs_transform(target, 4326, x, y) == pytest.approx((-170, 30), abs=1e-10)


@pytest.mark.parametrize('sweep', ['x', 'y'])
@pytest.mark.parametrize(
    'polar_radius', [6378169.0, 6356583.8], ids=['sphere', 'ellipsoid']
)
def test_geos_inverse_scan_limits(sweep: str, polar_radius: float) -> None:
    a, h = 6378169, 35785832
    source = (
        f'+proj=geos +a={a} +b={polar_radius} +h={h} +sweep={sweep} +units=m +type=crs'
    )
    # For a tangent ray on a principal axis, tan(scan angle) is
    # equal to the respective radius divided by sqrt((a + h)^2 - a^2).
    distance = math.sqrt(h * (2 * a + h))
    east = h * math.atan(a / distance)
    north = h * math.atan(polar_radius / distance)
    for x, y in ((east - 0.01, 0), (0, north - 0.01)):
        lon, lat = gm.crs_transform(source, 4326, x, y)
        assert gm.crs_transform(4326, source, lon, lat) == pytest.approx(
            (x, y), abs=1e-6
        )
    # Past the limb the ray misses Earth. At a half-turn tan aliases a
    # backwards ray to the image center unless checked before inversion.
    for x, y in (
        (east + 0.01, 0),
        (0, north + 0.01),
        (math.pi * h, 0),
        (0, -math.pi * h),
    ):
        with pytest.raises(gm.TransformError, match='outside of projection domain'):
            gm.crs_transform(source, 4326, x, y)

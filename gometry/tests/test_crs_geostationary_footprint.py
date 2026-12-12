"""A projected grid mask describes only the source satellite's Earth disc."""

import math

import gometry as gm
import numpy as np
import pytest


def test_footprint_uses_independent_axes_and_preserves_order() -> None:
    satellite = gm.CRS('+proj=geos +ellps=WGS84 +h=35785831 +sweep=x')
    x = np.array([-6e6, -4e6, 0, 4e6, 6e6], dtype='>f8')[::-1]
    y = np.array([4e6, 0], dtype=np.float32)
    expected = [
        [False, False, True, False, False],
        [False, True, True, True, False],
    ]
    mask = satellite.geostationary_footprint(x, y)
    assert mask.dtype == np.bool_ and mask.flags.writeable
    assert mask.tolist() == expected
    mask[:] = False
    assert satellite.geostationary_footprint(x, y).tolist() == expected
    # Disconnected intervals on an unordered axis must not be joined.
    assert satellite.geostationary_footprint([0, 6e6, 4e6], [0]).tolist() == [
        [True, False, True]
    ]
    assert satellite.geostationary_footprint([], y).shape == (2, 0)
    assert satellite.geostationary_footprint(x, []).shape == (0, 5)


def test_footprint_uses_cf_linear_offsets_and_spherical_scan_limits() -> None:
    satellite = gm.CRS({
        'grid_mapping_name': 'geostationary',
        'earth_radius': 6371000,
        'perspective_point_height': 35785831,
        'longitude_of_projection_origin': 9.5,
        'sweep_angle_axis': 'y',
        'false_easting': 1_000_000,
        'false_northing': -2_000_000,
        'units': 'ft',
    })
    # The limb is about 17.8 million international feet from the false origin.
    mask = satellite.geostationary_footprint(
        [1e6, 18e6, 19e6, 1e6 + math.pi * 35785831 / 0.3048],
        [-2e6, 15e6, 16e6],
    )
    assert mask.tolist() == [
        [True, True, False, False],
        [True, False, False, False],
        [False, False, False, False],
    ]


@pytest.mark.parametrize(
    ('sweep', 'near', 'middle'),
    [
        ('x', [3879591.0165633024, 3879591.016563303], True),
        ('y', [3879443.943163061, 3879443.943163062], False),
    ],
)
def test_footprint_agrees_with_inverse_at_limb(
    sweep: str, near: list[float], middle: bool
) -> None:
    satellite = gm.CRS(f'+proj=geos +a=6378169 +b=6356583.8 +h=35785831 +sweep={sweep}')
    y = 3800000.0
    # One point separates the two sweeps. At the limb itself the rounded
    # discriminant (not a simplified analytic inequality) decides visibility.
    assert satellite.geostationary_footprint([3879500], [y]).item() is middle
    mask = satellite.geostationary_footprint(near, [y])
    for i, x in enumerate(near):
        if mask[0, i]:
            gm.crs_transform(satellite, 4326, x, y)
        else:
            with pytest.raises(gm.TransformError, match='outside of projection domain'):
                gm.crs_transform(satellite, 4326, x, y)


def test_footprint_rejects_unsupported_projection_and_bad_axes() -> None:
    with pytest.raises(gm.CRSError, match='geostationary'):
        gm.CRS(3857).geostationary_footprint([], [])
    with pytest.raises(gm.CRSError, match='east and north'):
        gm.CRS('+proj=geos +h=35785831 +axis=wsu').geostationary_footprint([0], [0])
    satellite = gm.CRS('+proj=geos +h=35785831')
    with pytest.raises(TypeError, match='one-dimensional'):
        satellite.geostationary_footprint(np.array(1.0), [0])
    with pytest.raises(TypeError, match='one-dimensional'):
        satellite.geostationary_footprint([0], np.array([[0.0]]))
    with pytest.raises(gm.InvalidGeometryError, match='finite'):
        satellite.geostationary_footprint([], np.array([np.nan]))

"""Packed geodesic array-to-array point-pair metric parity."""

from __future__ import annotations

import gometry as gm
import pytest

from tests._support import floats

WGS84 = 4326


def _scalar_row_oracle_distance(
    left: gm.GeometryArray, right: gm.GeometryArray
) -> list[float]:
    return [gm.distance(a, b) for a, b in zip(list(left), list(right), strict=True)]


def _scalar_row_oracle_dwithin(
    left: gm.GeometryArray, right: gm.GeometryArray, distance: float
) -> list[bool]:
    return [
        gm.dwithin(a, b, distance) for a, b in zip(list(left), list(right), strict=True)
    ]


def test_packed_geodesic_point_pair_distance_matches_scalar_row_oracle() -> None:
    xs = [0.0, 1.0, 10.0, -73.0, 170.0]
    ys = [0.0, 0.5, 45.0, 41.0, -10.0]
    left = gm.points(xs, ys, space=gm.Space(crs=WGS84))
    right = gm.points(
        [x + 0.1 for x in xs], [y + 0.1 for y in ys], space=gm.Space(crs=WGS84)
    )
    expected = _scalar_row_oracle_distance(left, right)
    assert floats(gm.distance(left, right)) == expected


def test_packed_geodesic_distance_keeps_ellipsoid_units_and_poles() -> None:
    """Packed distance remains Karney geodesic, not a spherical degree shortcut."""
    import numpy as np
    from pyproj import Geod

    planar = gm.Space(crs=WGS84, model='planar')
    left = gm.points([0.0, 10.0, 0.0], [0.0, 45.0, 90.0], space=planar)
    right = gm.points([179.999, -169.999, 180.0], [0.001, -45.0, -90.0], space=planar)
    expected = np.asarray(
        Geod(ellps='WGS84').inv(
            [0.0, 10.0, 0.0],
            [0.0, 45.0, 90.0],
            [179.999, -169.999, 180.0],
            [0.001, -45.0, -90.0],
        )[2],
        dtype=np.float64,
    )

    np.testing.assert_allclose(
        np.asarray(gm.distance(left, right, unit='meters'), dtype=np.float64),
        expected,
        rtol=1e-12,
        atol=1e-6,
    )
    # Cartesian measurement uses the Planar coordinate plane, not metres.
    np.testing.assert_allclose(
        np.asarray(gm.distance(left, right, metric='cartesian'), dtype=np.float64),
        np.hypot(
            np.asarray([0.0, 10.0, 0.0]) - np.asarray([179.999, -169.999, 180.0]),
            np.asarray([0.0, 45.0, 90.0]) - np.asarray([0.001, -45.0, -90.0]),
        ),
    )


def test_packed_geodesic_point_pair_dwithin_matches_scalar_row_oracle() -> None:
    xs = [0.0, 1.0, 10.0, -73.0, 170.0]
    ys = [0.0, 0.5, 45.0, 41.0, -10.0]
    left = gm.points(xs, ys, space=gm.Space(crs=WGS84))
    right = gm.points(
        [x + 0.1 for x in xs], [y + 0.1 for y in ys], space=gm.Space(crs=WGS84)
    )
    distance = 50000.0
    expected = _scalar_row_oracle_dwithin(left, right, distance)
    assert list(gm.dwithin(left, right, distance)) == expected


def test_packed_geodesic_point_pair_out_of_domain_latitude_raises_same_error() -> None:
    good = gm.points([0.0], [0.0], space=gm.Space(crs=WGS84))
    bad = gm.points([0.0], [95.0], space=gm.Space(crs=WGS84))
    with pytest.raises(
        gm.InvalidGeometryError,
        match=r'invalid longitude/latitude \(0, 95\); coordinates are \(x, y\) = \(lon, lat\) — use swap_xy\(\) for latitude-first data',
    ) as packed:
        gm.distance(good, bad)
    with pytest.raises(
        gm.InvalidGeometryError,
        match=r'invalid longitude/latitude \(0, 95\); coordinates are \(x, y\) = \(lon, lat\) — use swap_xy\(\) for latitude-first data',
    ) as scalar:
        gm.distance(next(iter(good)), next(iter(bad)))
    assert str(packed.value) == str(scalar.value)
    with pytest.raises(
        gm.InvalidGeometryError,
        match=r'invalid longitude/latitude \(0, 95\); coordinates are \(x, y\) = \(lon, lat\) — use swap_xy\(\) for latitude-first data',
    ) as packed_dw:
        gm.dwithin(good, bad, 1000.0)
    with pytest.raises(
        gm.InvalidGeometryError,
        match=r'invalid longitude/latitude \(0, 95\); coordinates are \(x, y\) = \(lon, lat\) — use swap_xy\(\) for latitude-first data',
    ) as scalar_dw:
        gm.dwithin(next(iter(good)), next(iter(bad)), 1000.0)
    assert str(packed_dw.value) == str(scalar_dw.value)

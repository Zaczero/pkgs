"""Geolocate a north-up full-disc satellite image at 3 km grid spacing."""

from __future__ import annotations

import sys
import time

from _observation import bootstrap, emit, finish_measurement, prepare_measurement

if __name__ == '__main__':
    bootstrap()

import gometry as gm
import numpy as np
from _validation import emit_validation

HEIGHT = 35_785_831
SOURCE = f'+proj=geos +ellps=WGS84 +h={HEIGHT} +sweep=y +units=m +type=crs'


def main(*, validate: bool) -> None:
    satellite = gm.CRS(SOURCE)
    axis = np.linspace(-5_568_000, 5_568_000, 33 if validate else 3713)
    x, y = np.meshgrid(axis, axis[::-1], copy=False)
    work = {'count': x.size, 'unit': 'pixels-transformed'}
    if validate:
        lon, lat, valid = gm.crs_transform(satellite, 4326, x, y, domain_errors='mask')
        measurement = None
    else:
        gm.crs_transform(satellite, 4326, x, y, domain_errors='mask')
        prepare_measurement()
        start = time.perf_counter()
        lon, lat, valid = gm.crs_transform(satellite, 4326, x, y, domain_errors='mask')
        measurement = time.perf_counter() - start, finish_measurement()

    # Sweep-y rays have east and north slopes tan(x/h), tan(y/h)/cos(x/h).
    # The tangent cone of the WGS84 ellipsoid bounds all visible pixels.
    a = 6_378_137
    b = a * (1 - 1 / 298.257223563)
    distance_sq = HEIGHT * (2 * a + HEIGHT)
    scan = axis / HEIGHT
    east_sq = (np.tan(scan) / a) ** 2
    north_sq = (np.tan(scan[::-1, None]) / b) ** 2
    expected = north_sq <= (1 / distance_sq - east_sq) * np.cos(scan) ** 2
    np.testing.assert_array_equal(valid, expected, strict=True)
    for component in (lon, lat):
        np.testing.assert_array_equal(np.isfinite(component), expected)
        np.testing.assert_array_equal(np.isnan(component), ~expected)

    # On the equator the Earth is a circle: use the sine rule in the
    # satellite / Earth centre / surface triangle to recover longitude.
    centre = axis.size // 2
    angles = scan[expected[centre]]
    longitude = np.arcsin((1 + HEIGHT / a) * np.sin(angles)) - angles
    np.testing.assert_allclose(
        lon[centre, valid[centre]], np.degrees(longitude), rtol=0, atol=1e-8
    )
    np.testing.assert_allclose(lat[centre, valid[centre]], 0, atol=1e-10)
    visible = valid[:, centre]
    np.testing.assert_array_equal(
        np.sign(lat[visible, centre]), np.sign(axis[::-1][visible])
    )

    if measurement is None:
        emit_validation('case_geos_masked_grid', useful_output=work)
    else:
        elapsed, case_process = measurement
        emit(
            metric='duration',
            raw_values=[elapsed],
            useful_work=work,
            oracle_identity='case_geos_masked_grid:wgs84-limb-and-equator',
            warmup_iterations=1,
            case_process=case_process,
        )


if __name__ == '__main__':
    main(validate='--validate' in sys.argv)

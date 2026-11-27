"""Train shortlink creation and resolution across realistic map zoom levels."""

from __future__ import annotations

import random
import sys
from pathlib import Path

import pgo_process

GENERATE_FLAGS = ()
PACKAGE = Path(__file__).resolve().parents[1]
OPERATIONS = 96_000
stage_generator = pgo_process.stage_generator
verify_runtime = pgo_process.verify_runtime
known_profile_diagnostic = pgo_process.known_profile_diagnostic


def collect(output: Path) -> Path:
    from osm_shortlink import _lib

    return pgo_process.collect(
        output,
        Path(__file__),
        Path(_lib.__file__),
        units=OPERATIONS,
        functions=['___pyfunction_shortlink_encode', '___pyfunction_shortlink_decode'],
    )


def test(output: Path) -> None:
    pgo_process.run_tests(output, PACKAGE)


def train() -> None:
    from osm_shortlink import _lib, shortlink_decode, shortlink_encode

    rng = random.Random(715893)
    # Weight everyday web-map zooms (4..19) more heavily while keeping full
    # 0..22 zoom coverage and occasional valid boundary/wrapped coordinates.
    points: list[tuple[float, float, int]] = []
    for zoom in range(23):
        count = 14 if 4 <= zoom <= 19 else 6
        points.extend(
            (rng.uniform(-180.0, 180.0), rng.uniform(-85.0, 85.0), zoom)
            for _ in range(count)
        )
    # Valid boundary and wrapped coordinates stay warm as a small minority;
    # malformed/invalid codes are intentionally excluded from training.
    points.extend(
        (lon, lat, zoom)
        for lon, lat in ((180.0, 90.0), (-180.0, -90.0), (540.0, 45.0), (-210.0, -35.0))
        for zoom in (0, 6, 12, 18)
    )
    points.extend(
        (rng.uniform(-180.0, 180.0), rng.uniform(-60.0, 60.0), 10 + (i % 8))
        for i in range(18)
    )
    codes = [shortlink_encode(*point) for point in points]
    units = 0
    for _ in range(150):
        for point, code in zip(points, codes, strict=True):
            if shortlink_encode(*point) != code:
                raise RuntimeError('shortlink training encoding changed')
            if shortlink_decode(code)[2] != point[2]:
                raise RuntimeError('shortlink training zoom changed')
            units += 2
    for _ in range(1_500):
        for code in ('0EEQjE--', '0OP4tXGMB', 'ecetE--', '0EEQjE..'):
            if len(shortlink_decode(code)) != 3:
                raise RuntimeError('shortlink training resolution failed')
            units += 1
    pgo_process.completed(units, Path(_lib.__file__))


if __name__ == '__main__':
    if sys.argv[1:] != ['train']:
        raise SystemExit('expected train')
    train()

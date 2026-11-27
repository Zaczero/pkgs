"""Train polyline encoding and decoding across realistic route scales and precisions."""

from __future__ import annotations

import random
import sys
from pathlib import Path

import pgo_process

GENERATE_FLAGS = ()
PACKAGE = Path(__file__).resolve().parents[1]
OPERATIONS = 24_000
stage_generator = pgo_process.stage_generator
verify_runtime = pgo_process.verify_runtime
known_profile_diagnostic = pgo_process.known_profile_diagnostic


def collect(output: Path) -> Path:
    from polyline_rs import _lib

    return pgo_process.collect(
        output,
        Path(__file__),
        Path(_lib.__file__),
        units=OPERATIONS,
        functions=['encode17encode_coordinate', 'decode17decode_next_value'],
    )


def test(output: Path) -> None:
    pgo_process.run_tests(output, PACKAGE)


def _route(
    rng: random.Random, size: int, step: float, start_lat: float, start_lon: float
) -> list[tuple[float, float]]:
    lat, lon = start_lat, start_lon
    points: list[tuple[float, float]] = []
    for _ in range(size):
        lat = max(-85.0, min(85.0, lat + rng.uniform(-step, step)))
        lon = max(-179.0, min(179.0, lon + rng.uniform(-step, step)))
        points.append((lat, lon))
    return points


def train() -> None:
    from polyline_rs import _lib, decode, encode

    rng = random.Random(5482)
    units = 0
    # Diverse route shapes: urban turns (1-2 byte VLQ), highway legs (2-3 byte
    # VLQ), and regional/flight jumps (3-5 byte VLQ) across both precision=5
    # (Google/standard, 75%) and precision=6 (OSRM/Valhalla, 25%).
    regimes = (
        # (size, step_deg, precision, reps)
        (8, 0.002, 5, 1_500),
        (40, 0.008, 5, 1_200),
        (200, 0.04, 5, 800),
        (800, 0.015, 5, 250),
        (120, 2.5, 5, 750),
        (24, 0.004, 6, 800),
        (160, 0.05, 6, 500),
        (600, 0.25, 6, 200),
    )
    for size, step, precision, reps in regimes:
        pool = []
        for start_lat, start_lon in (
            (43.0, -72.0),
            (-33.8, 151.2),
            (0.1, -0.1),
            (52.5, 13.4),
        ):
            latlon = _route(rng, size, step, start_lat, start_lon)
            lonlat = [(lon, lat) for lat, lon in latlon]
            enc_latlon = encode(latlon, precision=precision, order='latlon')
            enc_lonlat = encode(lonlat, precision=precision, order='lonlat')
            if (
                len(decode(enc_latlon, precision=precision, order='latlon')) != size
                or len(decode(enc_lonlat, precision=precision, order='lonlat')) != size
            ):
                raise RuntimeError('polyline training setup failed')
            pool.append((latlon, lonlat, enc_latlon, enc_lonlat))
        for idx in range(reps):
            latlon, lonlat, enc_latlon, enc_lonlat = pool[idx & 3]
            if not (
                encode(latlon, precision=precision, order='latlon')
                and encode(lonlat, precision=precision, order='lonlat')
                and decode(enc_latlon, precision=precision, order='latlon')
                and decode(enc_lonlat, precision=precision, order='lonlat')
            ):
                raise RuntimeError('polyline training returned an empty result')
            units += 4
    pgo_process.completed(units, Path(_lib.__file__))


if __name__ == '__main__':
    if sys.argv[1:] != ['train']:
        raise SystemExit('expected train')
    train()

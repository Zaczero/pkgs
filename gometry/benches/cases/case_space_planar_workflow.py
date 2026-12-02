"""Compare unchanged planar construction, selection and export across builds."""

from __future__ import annotations

import sys
import time

import numpy as np

from _observation import bootstrap, emit, finish_measurement, prepare_measurement

if __name__ == '__main__':
    bootstrap()

import gometry as gm
from _validation import emit_validation


def workload(count: int):
    """Build each result in the current or released pre-Space public API."""
    x = np.arange(count, dtype=np.float64) % 100
    y = np.arange(count, dtype=np.float64) // 100
    kwargs = (
        {'space': gm.Space(crs=3857, model='planar')}
        if hasattr(gm, 'Space')
        else {'crs': 3857}
    )
    bounds = gm.box(10.0, 10.0, 49.0, 49.0, **kwargs)

    def run():
        points = gm.points(x, y, **kwargs)
        selected = gm.intersects(bounds, points)
        return selected, points[selected].to_wkb()

    def validate(result):
        selected, payload = result
        expected = (x >= 10) & (x <= 49) & (y >= 10) & (y <= 49)
        np.testing.assert_array_equal(np.asarray(selected), expected)
        assert len(payload) == int(expected.sum())

    return run, validate


def main() -> None:
    run, validate = workload(10_000)
    validate(run())
    iterations = 16
    prepare_measurement()
    start = time.perf_counter()
    for _ in range(iterations):
        run()
    elapsed = time.perf_counter() - start
    case_process = finish_measurement()
    validate(run())
    emit(
        metric='duration',
        raw_values=[elapsed],
        useful_work={'count': 10_000 * iterations, 'unit': 'input-points'},
        oracle_identity='case_space_planar_workflow:selection-and-export',
        warmup_iterations=1,
        calibration_iterations=0,
        case_process=case_process,
    )


def validate_case() -> None:
    run, validate = workload(2_000)
    validate(run())
    emit_validation(
        'case_space_planar_workflow',
        useful_output={'count': 2_000, 'unit': 'input-points'},
    )


if __name__ == '__main__':
    validate_case() if '--validate' in sys.argv else main()

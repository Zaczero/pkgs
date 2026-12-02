"""Compare the unguarded planar raw-offset path across gometry builds."""

from __future__ import annotations

import sys
import time

import numpy as np

from _observation import bootstrap, emit, finish_measurement, prepare_measurement

if __name__ == '__main__':
    bootstrap()

import gometry as gm
from _validation import emit_validation


def workload():
    line = gm.LineString([(0.0, 0.0), (10.0, 0.0)])

    def run():
        return (
            line.offset_curve(1.0, mode='raw')
            if hasattr(gm, 'Space')
            else line.offset_curve(1.0)
        )

    def validate(value):
        np.testing.assert_allclose(
            np.asarray(value.coords), [[0.0, 1.0], [10.0, 1.0]], rtol=0.0, atol=1e-12
        )

    return run, validate


def main() -> None:
    run, validate = workload()
    validate(run())
    iterations = 2_048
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
        useful_work={'count': iterations, 'unit': 'offset-lines'},
        oracle_identity='case_space_raw_offset:parallel-line-coordinates',
        warmup_iterations=1,
        calibration_iterations=0,
        case_process=case_process,
    )


def validate_case() -> None:
    run, validate = workload()
    validate(run())
    emit_validation(
        'case_space_raw_offset', useful_output={'count': 1, 'unit': 'offset-line'}
    )


if __name__ == '__main__':
    validate_case() if '--validate' in sys.argv else main()

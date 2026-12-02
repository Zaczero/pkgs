"""Compare equivalent planar simplification without a topology guard."""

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
    source = gm.LineString([(0, 0), (1, 0.1), (2, -0.1), (3, 0)])

    def run():
        return source.simplify(0.5, method='dp', preserve_topology=False)

    def validate(value):
        np.testing.assert_array_equal(
            np.asarray(value.coords), [[0.0, 0.0], [3.0, 0.0]]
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
        useful_work={'count': 4 * iterations, 'unit': 'source-vertices'},
        oracle_identity='case_space_unguarded_simplify:straight-chord',
        warmup_iterations=1,
        calibration_iterations=0,
        case_process=case_process,
    )


def validate_case() -> None:
    run, validate = workload()
    validate(run())
    emit_validation(
        'case_space_unguarded_simplify', useful_output={'count': 2, 'unit': 'vertices'}
    )


if __name__ == '__main__':
    validate_case() if '--validate' in sys.argv else main()

"""Fresh-process first useful planar result for matched gometry builds."""

from __future__ import annotations

import sys
import time

import numpy as np

from _observation import bootstrap, emit, finish_measurement, prepare_measurement

if __name__ == '__main__':
    bootstrap()

import gometry as gm
from _validation import emit_validation


def useful_result():
    """Include Space admission, input construction, query and output export."""
    kwargs = (
        {'space': gm.Space(crs=3857, model='planar')}
        if hasattr(gm, 'Space')
        else {'crs': 3857}
    )
    points = gm.points([0.0, 2.0, 5.0], [0.0, 2.0, 5.0], **kwargs)
    bounds = gm.box(-1.0, -1.0, 3.0, 3.0, **kwargs)
    selected = gm.intersects(bounds, points)
    return selected, points[selected].to_wkb()


def validate(result) -> None:
    selected, payloads = result
    np.testing.assert_array_equal(np.asarray(selected), [True, True, False])
    assert len(payloads) == 2


def main() -> None:
    # Runtime admission records cold import separately before this first result.
    prepare_measurement()
    start = time.perf_counter()
    result = useful_result()
    elapsed = time.perf_counter() - start
    case_process = finish_measurement()
    validate(result)
    emit(
        metric='duration',
        raw_values=[elapsed],
        useful_work={'count': 3, 'unit': 'input-points'},
        oracle_identity='case_space_first_use:selection-and-export',
        phase='first-use',
        warmup_iterations=0,
        calibration_iterations=0,
        case_process=case_process,
    )


def validate_case() -> None:
    validate(useful_result())
    emit_validation(
        'case_space_first_use', useful_output={'count': 2, 'unit': 'selected-points'}
    )


if __name__ == '__main__':
    validate_case() if '--validate' in sys.argv else main()

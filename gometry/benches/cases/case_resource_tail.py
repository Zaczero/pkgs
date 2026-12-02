"""Bounded public-API latency/current-memory/Python-allocation probe.

Unlike ``bench_ab.py`` block medians, this case retains every kernel-call
sample so p99/p99.9 describe actual calls. RSS includes native allocations;
``tracemalloc`` and allocated-block deltas intentionally describe Python only.
Run one mode per fresh process. Current RSS and proportional set size (PSS) are
sampled at operation endpoints from ``/proc``. When Linux permits resetting
``VmHWM``, the isolated call also records a process high-water mark; Python
tracing does not count native allocations or coordinate copies.
"""

from __future__ import annotations

import argparse
import gc
import json
import os
import resource
import statistics
import sys
import time
import tracemalloc
from array import array
from pathlib import Path
from typing import TYPE_CHECKING
import numpy as np

_CASE_DIR = Path(__file__).resolve().parent
if str(_CASE_DIR) not in sys.path:
    sys.path.insert(0, str(_CASE_DIR))

from _observation import (
    bootstrap,
    finish_measurement,
    prepare_measurement,
    result_evidence,
)
from _validation import emit_validation

if __name__ == '__main__':
    bootstrap()

import gometry as gm

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Any


def percentile(values: list[float] | array[float], quantile: float) -> float:
    ordered = sorted(values)
    position = quantile * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def _proc_memory_kib(path: str, field: str) -> int | None:
    """Read one current process-memory field, or report unavailable."""
    status = Path(path)
    if not status.is_file():
        return None
    for line in status.read_text(encoding='utf-8').splitlines():
        if line.startswith(field):
            parts = line.split()
            return int(parts[1])
    return None


def current_rss_kib() -> int | None:
    """Current resident set size in KiB from /proc."""
    return _proc_memory_kib('/proc/self/status', 'VmRSS:')


def current_pss_kib() -> int | None:
    """Current proportional set size in KiB from /proc."""
    return _proc_memory_kib('/proc/self/smaps_rollup', 'Pss:')


def reset_peak_rss() -> bool:
    """Reset Linux's process high-water mark when the kernel permits it."""
    try:
        Path('/proc/self/clear_refs').write_text('5', encoding='ascii')
    except OSError:
        return False
    return True


def memory_delta_kib(after: int | None, before: int | None) -> int | None:
    """Return the signed endpoint delta when both samples are available."""
    if after is None or before is None:
        return None
    return after - before


def intersects_case() -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    xs = np.linspace(0.0, 100.0, 10_000, endpoint=False)
    ys = np.mod(np.arange(10_000) * 7919, 10_000) / 100.0
    points = gm.points(xs, ys, space=gm.Space(crs=3857))
    polygon = gm.box(0.0, 0.0, 100.0, 100.0, space=gm.Space(crs=3857))

    def run() -> Any:
        return gm.intersects(polygon, points)

    def validate(result: Any) -> None:
        assert len(result) == 10_000 and result.all()

    return run, validate, 10_000, 1_000


def bearing_case() -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    count = 10_000
    lon = np.linspace(-120.0, -119.0, count, endpoint=False)
    lat = np.linspace(35.0, 36.0, count, endpoint=False)
    left = gm.points(lon, lat, space=gm.Space(crs=4326))
    right = gm.points(lon + 0.01, lat + 0.015, space=gm.Space(crs=4326))

    def run() -> Any:
        return gm.bearing(left, right)

    def validate(result: Any) -> None:
        assert len(result) == count and np.isfinite(result).all()

    return run, validate, 2_000, 200


def features_case() -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    count = 1_000
    features = {
        'type': 'FeatureCollection',
        'features': [
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [i / 10.0, i / 20.0]},
                'properties': {'row': i},
                'id': i,
            }
            for i in range(count)
        ],
    }

    def run() -> Any:
        return gm.from_geojson(features, as_features=True)

    def validate(result: Any) -> None:
        assert len(result.geometries) == count
        assert result.ids == tuple(range(count))
        assert result.properties[-1] == {'row': count - 1}

    return run, validate, 10_000, 200


def mixed_case() -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    values = gm.GeometryArray(
        [
            gm.Point(179.9, 10.0, z=1.0, m=2.0, space=gm.Space(crs=4326)),
            None,
            gm.LineString(
                [(-179.9, 10.0), (179.8, 10.1)], z=[3.0, 4.0], space=gm.Space(crs=4326)
            ),
            gm.Polygon(
                [(179.7, 9.9), (-179.7, 9.9), (-179.7, 10.2), (179.7, 9.9)],
                space=gm.Space(crs=4326),
            ),
        ]
        * 2_500
    )

    def run() -> Any:
        return values.to_space(gm.Space(crs=3857, model='planar'))

    def validate(result: Any) -> None:
        assert len(result) == 10_000 and result[1] is None
        assert result[0].has_z and result[0].has_m

    return run, validate, 2_000, 100


def ownership_case() -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    """Release a large source, then process an ordinary batch."""
    count = 100_000
    xs = np.arange(count, dtype=np.float64)
    ys = xs * 0.5
    space = gm.Space(crs=3857, model='planar')
    indices = np.array([count - 1, 1, count - 1, 0], dtype=np.int64)

    def run() -> Any:
        source = gm.points(xs, ys, space=space)
        first_wkb = next(iter(source)).to_wkb()
        selected = source[::-1][indices]
        result = selected.materialize()
        del selected, source
        ordinary = gm.points(xs[:32], ys[:32], space=space)
        return result, ordinary, first_wkb

    def validate(result: Any) -> None:
        selected, ordinary, first_wkb = result
        assert len(selected) == 4 and len(ordinary) == 32
        np.testing.assert_array_equal(
            np.asarray(selected.coords)[:, 0],
            np.array([0.0, count - 2.0, 0.0, count - 1.0]),
        )
        np.testing.assert_array_equal(np.asarray(ordinary.coords)[:, 0], xs[:32])
        assert gm.from_wkb(first_wkb).x == 0.0

    return run, validate, 50, 20


def ownership_window_case(
    *, materialize: bool
) -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    """Compare a small window retaining its parent with a detached value."""
    xs = np.arange(100_000, dtype=np.float64)
    ys = xs * 0.5
    space = gm.Space(crs=3857, model='planar')

    def run() -> Any:
        source = gm.points(xs, ys, space=space)
        window = source[100:104]
        result = window.materialize() if materialize else window
        del window, source
        return result

    def validate(result: Any) -> None:
        assert result.space == space
        np.testing.assert_array_equal(np.asarray(result.coords)[:, 0], xs[100:104])

    return run, validate, 50, 20


def failed_import_case() -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    """Exercise cleanup after one valid row followed by malformed WKB."""
    source = gm.Point(1.0, 2.0, space=gm.Space(crs=3857, model='planar')).to_wkb()
    space = gm.Space(crs=3857, model='planar')

    def run() -> Any:
        try:
            gm.from_wkb([source, b'\x01'], space=space)
        except gm.ParseError as error:
            return type(error)
        raise AssertionError('malformed WKB unexpectedly succeeded')

    def validate(result: Any) -> None:
        assert result is gm.ParseError

    return run, validate, 2_000, 200


def all_missing_case() -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    """Keep all-missing selected rows through conversion and export."""
    source = gm.GeometryArray([None] * 10_000, space=gm.Space(crs=4326, model='planar'))
    target = gm.Space(crs=3857, model='planar')

    def run() -> Any:
        converted = source[::-2].to_space_vertices(target)
        return converted, converted.to_wkb()

    def validate(result: Any) -> None:
        converted, payloads = result
        assert converted.space == target
        assert len(payloads) == 5_000 and all(item is None for item in payloads)

    return run, validate, 100, 20


def offset_case(
    *, clean: bool
) -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    """Use a collection whose clean offset removes a hidden raw segment."""
    lower = gm.LineString([(0, 0), (4, 0)])
    upper = gm.LineString([(0, 0.5), (4, 0.5)])
    source = gm.GeometryCollection([lower, gm.GeometryCollection([upper])])

    def run() -> Any:
        return source.offset_curve(
            1.0, mode='clean' if clean else 'raw', join_style='miter', tolerance=0.01
        )

    def validate(result: Any) -> None:
        assert result[0].is_empty is clean
        assert not result[1][0].is_empty

    return run, validate, 200, 40


def simplify_case(
    *, guarded: bool
) -> tuple[Callable[[], Any], Callable[[Any], None], int, int]:
    """Use a polygon whose unguarded simplification collapses."""
    source = gm.from_wkt('POLYGON ((0 0, 10 0, 10 1, 5 0.4, 0 1, 0 0))')

    def run() -> Any:
        return source.simplify(2.0, method='dp', preserve_topology=guarded)

    def validate(result: Any) -> None:
        assert result.is_empty is not guarded
        if guarded:
            assert result.is_valid

    return run, validate, 200, 40


CASES = {
    'all-missing': all_missing_case,
    'bearing': bearing_case,
    'features': features_case,
    'failed-import': failed_import_case,
    'intersects': intersects_case,
    'mixed': mixed_case,
    'offset-clean': lambda: offset_case(clean=True),
    'offset-raw': lambda: offset_case(clean=False),
    'ownership': ownership_case,
    'ownership-materialized': lambda: ownership_window_case(materialize=True),
    'ownership-view': lambda: ownership_window_case(materialize=False),
    'simplify-guarded': lambda: simplify_case(guarded=True),
    'simplify-unguarded': lambda: simplify_case(guarded=False),
}


def cpu_state() -> dict[str, object]:
    affinity = sorted(os.sched_getaffinity(0))
    states: dict[str, dict[str, str]] = {}
    for cpu in affinity:
        root = Path(f'/sys/devices/system/cpu/cpu{cpu}/cpufreq')
        state: dict[str, str] = {}
        for name in ('scaling_driver', 'scaling_governor', 'scaling_cur_freq'):
            path = root / name
            if path.is_file():
                state[name] = path.read_text().strip()
        if state:
            states[str(cpu)] = state
    return {
        'affinity': affinity,
        'frequency': states,
        'load_average': os.getloadavg(),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=CASES, required=True)
    parser.add_argument('--output', type=Path)
    parser.add_argument(
        '--resource-only',
        action='store_true',
        help='observe resources without tail statistics',
    )
    args = parser.parse_args()

    producer_identity = prepare_measurement()
    environment_before = cpu_state()
    rss_current_before_setup = current_rss_kib()
    pss_current_before_setup = current_pss_kib()
    setup_started = time.perf_counter()
    run, validate, latency_iterations, allocation_iterations = CASES[args.mode]()
    setup_seconds = time.perf_counter() - setup_started
    rss_current_after_setup = current_rss_kib()
    pss_current_after_setup = current_pss_kib()
    warmup_iterations = 1 if args.resource_only else 64
    if args.resource_only:
        allocation_iterations = 1
    warmup_started = time.perf_counter()
    for _ in range(warmup_iterations):
        result = run()
    validate(result)
    del result
    warmup_seconds = time.perf_counter() - warmup_started

    # Isolated call: endpoint samples only; an in-call native peak needs a
    # child-process sampler or an allocation recorder and is not inferred here.
    gc.collect()
    rss_current_before_isolated = current_rss_kib()
    pss_current_before_isolated = current_pss_kib()
    peak_reset = reset_peak_rss()
    isolated_started = time.perf_counter() if args.resource_only else None
    isolated_result = run()
    isolated_seconds = (
        time.perf_counter() - isolated_started if isolated_started is not None else None
    )
    isolated_peak_rss = (
        _proc_memory_kib('/proc/self/status', 'VmHWM:') if peak_reset else None
    )
    validate(isolated_result)
    rss_current_after_isolated = current_rss_kib()
    pss_current_after_isolated = current_pss_kib()
    del isolated_result
    gc.collect()
    rss_current_after_release = current_rss_kib()
    pss_current_after_release = current_pss_kib()

    if not args.resource_only:
        rss_current_before_latency = current_rss_kib()
        pss_current_before_latency = current_pss_kib()
        samples = array('d')
        for _ in range(latency_iterations):
            started = time.perf_counter_ns()
            result = run()
            samples.append((time.perf_counter_ns() - started) / 1e9)
        validate(result)
        rss_current_after_latency = current_rss_kib()
        pss_current_after_latency = current_pss_kib()

    gc.collect()
    blocks_before = sys.getallocatedblocks()
    tracemalloc.start()
    for _ in range(allocation_iterations):
        result = run()
    _, python_peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    blocks_after = sys.getallocatedblocks()
    validate(result)
    # Lifetime high-water mark kept as diagnostic only (not endpoint arithmetic).
    rss_lifetime_maxrss = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)

    case_process = finish_measurement()
    payload = {
        'schema_version': 1,
        'mode': args.mode,
        'allocation_iterations': allocation_iterations,
        'setup_seconds': setup_seconds,
        'warmup_iterations': warmup_iterations,
        'warmup_seconds': warmup_seconds,
        'rss_current_before_setup_kib': rss_current_before_setup,
        'rss_current_after_setup_kib': rss_current_after_setup,
        'rss_current_before_isolated_kib': rss_current_before_isolated,
        'rss_current_after_isolated_kib': rss_current_after_isolated,
        'rss_isolated_peak_kib': isolated_peak_rss,
        'rss_current_after_release_kib': rss_current_after_release,
        'pss_current_after_release_kib': pss_current_after_release,
        'native_allocation_count': None,
        'coordinate_bytes_copied': None,
        'rss_current_isolated_endpoint_delta_kib': memory_delta_kib(
            rss_current_after_isolated, rss_current_before_isolated
        ),
        'pss_current_before_setup_kib': pss_current_before_setup,
        'pss_current_after_setup_kib': pss_current_after_setup,
        'pss_current_before_isolated_kib': pss_current_before_isolated,
        'pss_current_after_isolated_kib': pss_current_after_isolated,
        'pss_current_isolated_endpoint_delta_kib': memory_delta_kib(
            pss_current_after_isolated, pss_current_before_isolated
        ),
        'rss_lifetime_maxrss_kib': rss_lifetime_maxrss,
        'python_peak_traced_bytes': python_peak_bytes,
        'python_allocated_blocks_delta': blocks_after - blocks_before,
        'tracemalloc_active_during_latency': False,
        'producer_identity': producer_identity,
        'case_process': case_process,
        'python': sys.version,
        'environment_before': environment_before,
        'environment_after': cpu_state(),
    }
    if args.resource_only:
        payload.update({
            'observation_kind': 'resource-only',
            'isolated_seconds': isolated_seconds,
        })
    else:
        payload.update({
            'latency_iterations': latency_iterations,
            'median_seconds': statistics.median(samples),
            'p99_seconds': percentile(samples, 0.99),
            'p999_seconds': percentile(samples, 0.999),
            'latency_samples_seconds': list(samples),
            'rss_current_before_latency_kib': rss_current_before_latency,
            'rss_current_after_latency_kib': rss_current_after_latency,
            'rss_current_latency_endpoint_delta_kib': memory_delta_kib(
                rss_current_after_latency, rss_current_before_latency
            ),
            'pss_current_before_latency_kib': pss_current_before_latency,
            'pss_current_after_latency_kib': pss_current_after_latency,
            'pss_current_latency_endpoint_delta_kib': memory_delta_kib(
                pss_current_after_latency, pss_current_before_latency
            ),
        })
    encoded = json.dumps(result_evidence(payload), sort_keys=True)
    if args.output is None:
        print(encoded)
    else:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + '\n', encoding='utf-8')


def validate_case() -> None:
    for build in CASES.values():
        run, validate, _, _ = build()
        validate(run())
    emit_validation(
        'case_resource_tail',
        useful_output={'count': len(CASES), 'unit': 'modes'},
    )


if __name__ == '__main__':
    validate_case() if '--validate' in sys.argv else main()

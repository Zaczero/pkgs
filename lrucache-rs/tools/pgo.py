"""Collect a realistic mixed cache workload across str, tuple, and int keys."""

from __future__ import annotations

import random
import sys
from pathlib import Path

import pgo_process

GENERATE_FLAGS = ()
PACKAGE = Path(__file__).resolve().parents[1]
OPERATIONS = 103_208
EXPECTED_FUNCTIONS = ['8LRUCache6access', '5Store6insert', 'snapshot_entries']
stage_generator = pgo_process.stage_generator
verify_runtime = pgo_process.verify_runtime
known_profile_diagnostic = pgo_process.known_profile_diagnostic


def collect(output: Path) -> Path:
    from lrucache_rs import _lib

    return pgo_process.collect(
        output,
        Path(__file__),
        Path(_lib.__file__),
        units=OPERATIONS,
        functions=EXPECTED_FUNCTIONS,
    )


def test(output: Path) -> None:
    pgo_process.run_tests(output, PACKAGE, ignore=('test_stubs.py',))


def _train_session(
    maxsize: int,
    hot_keys: list[object],
    cold_keys: list[object],
    miss_keys: list[object],
    steps: int,
    rng: random.Random,
) -> int:
    from lrucache_rs import LRUCache

    cache: LRUCache[object, int] = LRUCache(maxsize)
    for idx, key in enumerate(hot_keys):
        cache[key] = idx
    for idx, key in enumerate(cold_keys[: max(0, maxsize - len(hot_keys))]):
        cache[key] = idx

    units = 0
    hot_len = len(hot_keys)
    cold_len = len(cold_keys)
    miss_len = len(miss_keys)
    for i in range(steps):
        # Skewed hot-set access (80% hot hits, 20% cold lookups/inserts).
        key = hot_keys[rng.randrange(hot_len)]
        if cache.get(key) is None:
            cache[key] = i
        units += 1

        if i % 4 == 0:
            # Periodic miss lookup without raising KeyError.
            if cache.get(miss_keys[i % miss_len]) is not None:
                raise RuntimeError('cache training miss unexpectedly hit')
            units += 1

        if i % 8 == 0:
            # In-place update of a hot key + non-touching peek/membership check.
            cache[key] = i
            if key not in cache or cache.peek(key) != i:
                raise RuntimeError('cache training update/peek lost key')
            units += 3

        if i % 16 == 0:
            # Cold insertion driving steady-state LRU eviction + setdefault hit.
            cold_key = cold_keys[(i // 16) % cold_len]
            cache[cold_key] = i
            _ = cache.setdefault(key, i)
            units += 2

        if i % 64 == 0:
            # Explicit pop of a transient key (hit + default miss path).
            victim = cold_keys[(i // 64) % cold_len]
            cache[victim] = i
            if cache.pop(victim, -1) != i or cache.pop(miss_keys[0], None) is not None:
                raise RuntimeError('cache training pop failed')
            units += 3

        if i % 1024 == 0:
            items = list(cache.items())
            keys = list(cache)
            values = list(cache.values())
            if (
                len(items) != len(cache)
                or keys != [k for k, _ in items]
                or values != [v for _, v in items]
            ):
                raise RuntimeError('cache training snapshots lost entries or order')
            units += 3
    return units


def train() -> None:
    from lrucache_rs import _lib

    rng = random.Random(20261127)
    units = 0
    # Practical Python key types: strings (URLs/IDs, dominant), composite tuples,
    # and integers across small, medium, and large cache capacities.
    sessions = (
        (
            512,
            [f'route:/api/v1/users/{i}' for i in range(128)],
            [f'route:/api/v1/items/{i}' for i in range(2_048)],
            [f'route:/missing/{i}' for i in range(64)],
            24_576,
        ),
        (
            2048,
            [('tenant', i, 'profile') for i in range(512)],
            [('tenant', i, 'blob') for i in range(4_096)],
            [('tenant', -1, f'miss-{i}') for i in range(64)],
            16_384,
        ),
        (
            64,
            list(range(24)),
            list(range(24, 1_024)),
            list(range(100_000, 100_064)),
            8_192,
        ),
        (
            4096,
            list(range(1024)),
            list(range(1024, 8_192)),
            list(range(200_000, 200_064)),
            8_192,
        ),
    )
    for maxsize, hot, cold, miss, steps in sessions:
        units += _train_session(maxsize, hot, cold, miss, steps, rng)
    pgo_process.completed(units, Path(_lib.__file__))


if __name__ == '__main__':
    if sys.argv[1:] != ['train']:
        raise SystemExit('expected train')
    train()

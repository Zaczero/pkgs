import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from itertools import pairwise
from time import time_ns

import pytest
from zid import generate, generate_many, timestamp_ms

# Python's `time_ns()` and the Rust extension's `SystemTime::now()` can differ by a few milliseconds
# on some platforms (notably Windows) due to different clock sources / resolution.
MAX_CLOCK_SKEW_MS = 50


def assert_ms_in_window(
    value_ms: int,
    *,
    start_ms: int,
    end_ms: int,
    skew_ms: int = MAX_CLOCK_SKEW_MS,
) -> None:
    assert start_ms - skew_ms <= value_ms <= end_ms + skew_ms


def test_generate_reservations_increase():
    ids = [generate() for _ in range(4096)]
    assert all(left < right for left, right in pairwise(ids))


def test_generate_many_uniqueness():
    batch = generate_many(65536)
    assert batch == list(range(batch[0], batch[0] + 65536))
    assert generate() > batch[-1]


def test_overlapping_reservations():
    def reserve(_):
        return [generate(), *generate_many(1024), generate()]

    with ThreadPoolExecutor(max_workers=8) as executor:
        batches = list(executor.map(reserve, range(64)))
    ids = [value for batch in batches for value in batch]
    assert len(set(ids)) == 64 * 1026
    for batch in batches:
        assert all(left < right for left, right in pairwise(batch))


def test_zero_batch():
    assert generate_many(0) == []


@pytest.mark.parametrize('count', [-1, -(1 << 100), 65537, 1 << 64])
def test_generate_many_out_of_range_raises_value_error(count):
    with pytest.raises(ValueError, match='between 0 and 65536'):
        generate_many(count)


def test_positional_only_signatures():
    with pytest.raises(TypeError):
        generate_many(n=1)  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError):
        timestamp_ms(zid=0)  # pyright: ignore[reportCallIssue]


@pytest.mark.parametrize('value', [-1, 1 << 64])
def test_timestamp_out_of_range(value):
    with pytest.raises(OverflowError):
        timestamp_ms(value)


def test_timestamp_field():
    assert timestamp_ms((123456789 << 16) | 54321) == 123456789
    assert timestamp_ms((1 << 63) - 1) == (1 << 47) - 1
    assert timestamp_ms((1 << 64) - 1) == (1 << 48) - 1


@pytest.mark.skipif(
    not hasattr(os, 'fork'), reason='fork/exec is a POSIX process boundary'
)
def test_fork_exec_starts_a_usable_generator():
    child = (
        'from zid import generate, generate_many; '
        'first = generate(); batch = generate_many(65536); '
        'assert first < batch[0]; '
        'assert batch == list(range(batch[0], batch[0] + 65536)); '
        'assert generate() > batch[-1]'
    )
    # A fresh single-threaded launcher avoids forking pytest's worker threads.
    launcher = f"""
import os
import sys
from zid import generate, generate_many
generate()
generate_many(65536)
pid = os.fork()
if pid == 0:
    os.execv(sys.executable, [sys.executable, '-c', {child!r}])
_, status = os.waitpid(pid, 0)
assert os.waitstatus_to_exitcode(status) == 0
"""
    subprocess.run([sys.executable, '-c', launcher], check=True, timeout=30)


def test_generate_timestamp():
    ts = time_ns() // 1_000_000
    zid_ = generate()
    te = time_ns() // 1_000_000
    zid_ts = timestamp_ms(zid_)
    assert_ms_in_window(zid_ts, start_ms=ts, end_ms=te)


def test_generate_many_timestamp():
    ts = time_ns() // 1_000_000
    zids_ = generate_many(65536)
    te = time_ns() // 1_000_000
    zid_ts = timestamp_ms(zids_[0])
    assert_ms_in_window(zid_ts, start_ms=ts, end_ms=te)
    assert len(set(map(timestamp_ms, zids_))) == 1


def test_generate_many_preserves_index_overflow_and_handles_huge_int():
    class OverflowIndex:
        def __index__(self) -> int:
            msg = 'provider overflow'
            raise OverflowError(msg)

    with pytest.raises(OverflowError, match='provider overflow'):
        generate_many(OverflowIndex())

    with pytest.raises(ValueError, match='n must be between 0 and 65536'):
        generate_many(10**10_000)

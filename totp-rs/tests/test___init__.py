import array
import base64
import math
import sys
from collections.abc import Callable
from functools import partial

import pytest
from totp_rs import Algorithm, counter, generate, verify

SECRET_SHA1 = b'12345678901234567890'
SECRET_SHA256 = b'12345678901234567890123456789012'
SECRET_SHA512 = b'1234567890123456789012345678901234567890123456789012345678901234'

SECRET_SHA1_B32 = 'GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ'
SECRET_SHA256_B32 = 'GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZA===='
SECRET_SHA512_B32 = (
    'GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ'
    'GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNA='
)

_TIME_OPERATIONS = [
    pytest.param(counter, id='counter'),
    pytest.param(partial(generate, SECRET_SHA1), id='generate'),
    pytest.param(partial(verify, SECRET_SHA1, '123456'), id='verify'),
]


@pytest.mark.parametrize(
    ('secret', 'algorithm', 'time', 'expected'),
    [
        (SECRET_SHA1, 'sha1', 59, '94287082'),
        (SECRET_SHA256, 'sha256', 59, '46119246'),
        (SECRET_SHA512, 'sha512', 59, '90693936'),
        (SECRET_SHA1, 'sha1', 1111111109, '07081804'),
        (SECRET_SHA256, 'sha256', 1111111109, '68084774'),
        (SECRET_SHA512, 'sha512', 1111111109, '25091201'),
        (SECRET_SHA1, 'sha1', 1111111111, '14050471'),
        (SECRET_SHA256, 'sha256', 1111111111, '67062674'),
        (SECRET_SHA512, 'sha512', 1111111111, '99943326'),
        (SECRET_SHA1, 'sha1', 1234567890, '89005924'),
        (SECRET_SHA256, 'sha256', 1234567890, '91819424'),
        (SECRET_SHA512, 'sha512', 1234567890, '93441116'),
        (SECRET_SHA1, 'sha1', 2000000000, '69279037'),
        (SECRET_SHA256, 'sha256', 2000000000, '90698825'),
        (SECRET_SHA512, 'sha512', 2000000000, '38618901'),
        (SECRET_SHA1, 'sha1', 20000000000, '65353130'),
        (SECRET_SHA256, 'sha256', 20000000000, '77737706'),
        (SECRET_SHA512, 'sha512', 20000000000, '47863826'),
    ],
)
def test_rfc6238_vectors(
    secret: bytes, algorithm: Algorithm, time: int, expected: str
) -> None:
    assert (
        generate(
            secret,
            digits=8,
            algorithm=algorithm,
            time=time,
            step_seconds=30,
            t0=0,
        )
        == expected
    )
    assert verify(
        secret,
        expected,
        digits=8,
        algorithm=algorithm,
        time=time,
        step_seconds=30,
        t0=0,
        window=0,
    )
    assert verify(
        secret,
        f' {expected[:4]} {expected[4:6]}-{expected[6:]}\n',
        digits=8,
        algorithm=algorithm,
        time=time,
        step_seconds=30,
        t0=0,
        window=0,
    )
    assert not verify(
        secret,
        expected[:-1] + ('0' if expected[-1] != '0' else '1'),
        digits=8,
        algorithm=algorithm,
        time=time,
        step_seconds=30,
        t0=0,
        window=0,
    )


def test_counter_and_counter_override() -> None:
    assert counter(0, step_seconds=30, t0=0) == 0
    assert counter(29, step_seconds=30, t0=0) == 0
    assert counter(30, step_seconds=30, t0=0) == 1
    assert counter(59, step_seconds=30, t0=0) == 1
    assert counter(60, step_seconds=30, t0=0) == 2

    c = counter(59, step_seconds=30, t0=0)
    assert generate(SECRET_SHA1, digits=8, algorithm='sha1', counter=c) == '94287082'
    assert (
        generate(
            SECRET_SHA1,
            digits=8,
            algorithm='sha1',
            counter=c,
            step_seconds=0,
        )
        == '94287082'
    )


def test_negative_t0_hybrid() -> None:
    assert counter(0, step_seconds=30, t0=-30) == 1

    code = generate(
        SECRET_SHA1,
        digits=8,
        algorithm='sha1',
        time=-1,
        t0=-60,
        step_seconds=30,
    )
    assert verify(
        SECRET_SHA1,
        code,
        digits=8,
        algorithm='sha1',
        time=-1,
        t0=-60,
        step_seconds=30,
        window=0,
    )

    c = counter(-1, step_seconds=30, t0=-60)
    assert verify(
        SECRET_SHA1,
        code,
        digits=8,
        algorithm='sha1',
        counter=c,
        window=0,
    )


def test_verify_window_allows_drift() -> None:
    # Arrange: RFC vector at t=59s is counter=1.
    code = 94287082

    # Act / Assert: verifying at t=61s is counter=2, so window=1 should accept (delta=-1).
    assert verify(
        SECRET_SHA1,
        code,
        digits=8,
        algorithm='sha1',
        time=61,
        step_seconds=30,
        t0=0,
        window=1,
    )
    assert not verify(
        SECRET_SHA1,
        code,
        digits=8,
        algorithm='sha1',
        time=61,
        step_seconds=30,
        t0=0,
        window=0,
    )


def test_time_accepts_float_seconds() -> None:
    assert counter(59.9, step_seconds=30, t0=0) == counter(59, step_seconds=30, t0=0)


@pytest.mark.parametrize('operation', _TIME_OPERATIONS)
@pytest.mark.parametrize('period', [0, -1, -30])
def test_time_derivation_rejects_nonpositive_periods(
    operation: Callable[..., object], period: int
) -> None:
    with pytest.raises(ValueError, match='step_seconds'):
        operation(time=59, step_seconds=period)


@pytest.mark.parametrize('operation', _TIME_OPERATIONS)
@pytest.mark.parametrize(
    'timestamp',
    [
        pytest.param(float('nan'), id='nan'),
        pytest.param(float('inf'), id='positive-infinity'),
        pytest.param(float('-inf'), id='negative-infinity'),
        pytest.param(float(1 << 63), id='upper-bound'),
        pytest.param(
            math.nextafter(float(-(1 << 63)), -math.inf), id='below-lower-bound'
        ),
    ],
)
def test_time_derivation_rejects_nonfinite_or_out_of_range_seconds(
    operation: Callable[..., object], timestamp: float
) -> None:
    with pytest.raises(ValueError, match='time'):
        operation(time=timestamp)


@pytest.mark.parametrize(
    ('timestamp', 'expected'),
    [
        pytest.param(-0.1, -1, id='negative-fraction'),
        pytest.param(float(-(1 << 63)), -(1 << 63), id='lower-bound'),
        pytest.param(
            math.nextafter(float(1 << 63), 0.0),
            9_223_372_036_854_774_784,
            id='largest-representable-in-range',
        ),
    ],
)
def test_time_seconds_floor_without_saturating(timestamp: float, expected: int) -> None:
    assert counter(timestamp, step_seconds=1) == expected


@pytest.mark.parametrize(
    ('secret_bytes', 'secret_b32', 'algorithm'),
    [
        (SECRET_SHA1, SECRET_SHA1_B32, 'sha1'),
        (SECRET_SHA256, SECRET_SHA256_B32, 'sha256'),
        (SECRET_SHA512, SECRET_SHA512_B32, 'sha512'),
    ],
)
def test_secret_accepts_base32_str(
    secret_bytes: bytes, secret_b32: str, algorithm: Algorithm
) -> None:
    expected = generate(
        secret_bytes,
        digits=8,
        algorithm=algorithm,
        time=59,
        step_seconds=30,
        t0=0,
    )
    assert (
        generate(
            secret_b32,
            digits=8,
            algorithm=algorithm,
            time=59,
            step_seconds=30,
            t0=0,
        )
        == expected
    )
    assert (
        generate(
            secret_b32.rstrip('='),
            digits=8,
            algorithm=algorithm,
            time=59,
            step_seconds=30,
            t0=0,
        )
        == expected
    )
    assert (
        generate(
            secret_b32.lower().rstrip('='),
            digits=8,
            algorithm=algorithm,
            time=59,
            step_seconds=30,
            t0=0,
        )
        == expected
    )


def test_secret_accepts_buffer_objects() -> None:
    expected = generate(SECRET_SHA1, digits=8, time=59)
    interleaved = bytes(byte for value in SECRET_SHA1 for byte in (value, 0))
    for secret in (
        bytearray(SECRET_SHA1),
        memoryview(SECRET_SHA1),
        memoryview(bytearray(SECRET_SHA1)),
        memoryview(interleaved)[::2],
        array.array('B', SECRET_SHA1),
    ):
        assert generate(secret, digits=8, time=59) == expected
        assert verify(secret, expected, digits=8, time=59, window=0)

    released = memoryview(SECRET_SHA1)
    released.release()
    with pytest.raises(ValueError, match='released'):
        generate(released, time=59)

    with pytest.raises(BufferError):
        generate(memoryview(array.array('I', [1, 2, 3])), time=59)


@pytest.mark.skipif(
    sys.version_info < (3, 12), reason='requires Python-level buffer protocol'
)
def test_secret_propagates_buffer_exporter_type_error() -> None:
    failure = TypeError('buffer unavailable')

    class FailingBuffer:
        def __buffer__(self, _flags: int, /) -> memoryview:
            raise failure

    with pytest.raises(TypeError) as caught:
        generate(FailingBuffer(), time=59)
    assert caught.value is failure


@pytest.mark.parametrize('length', range(10))
def test_base32_partial_groups_and_ignored_characters(length: int) -> None:
    secret = bytes(range(length))
    encoded = base64.b32encode(secret).decode().rstrip('=')
    spaced = ' \t=\n'.join(encoded)
    assert generate(spaced, counter=7) == generate(secret, counter=7)


def test_invalid_inputs() -> None:
    with pytest.raises(ValueError, match='step_seconds must be positive'):
        counter(0, step_seconds=0)

    for digits in (0, 10):
        with pytest.raises(
            ValueError,
            match=f'digits must be between 1 and 9, got {digits}',
        ):
            generate(SECRET_SHA1, digits=digits)

    with pytest.raises(
        ValueError,
        match='algorithm must be sha1, sha256, or sha512',
    ):
        generate(SECRET_SHA1, algorithm='md5')  # pyright: ignore[reportCallIssue, reportArgumentType]

    with pytest.raises(
        ValueError,
        match='time and counter cannot both be set',
    ):
        generate(SECRET_SHA1, time=0, counter=0)  # pyright: ignore[reportCallIssue, reportArgumentType]

    with pytest.raises(
        ValueError,
        match='time and counter cannot both be set',
    ):
        verify(  # pyright: ignore[reportCallIssue]
            SECRET_SHA1,
            '94287082',
            digits=8,
            time=59,
            counter=1,  # pyright: ignore[reportArgumentType]
        )

    for code in ('not-a-code', '12345', '1234567'):
        assert not verify(SECRET_SHA1, code, digits=6)

    assert not verify(SECRET_SHA1, '123456', digits=1)
    assert not verify(SECRET_SHA1, 10_000_000_000, digits=9)
    assert not verify(SECRET_SHA1, -1, digits=6)


@pytest.mark.parametrize('code', ['not-a-code', '123456', -1, 10**100])
def test_invalid_secret_is_not_hidden_by_candidate(code: str | int) -> None:
    with pytest.raises(
        ValueError,
        match='secret contains an invalid Base32 character at index 0',
    ):
        verify('0', code)


@pytest.mark.parametrize('secret', [None, 123, []])
def test_secret_type_errors(secret: object) -> None:
    with pytest.raises(
        TypeError, match='secret must be a bytes-like object or a Base32 string'
    ):
        generate(secret)  # pyright: ignore[reportCallIssue, reportArgumentType]
    with pytest.raises(
        TypeError, match='secret must be a bytes-like object or a Base32 string'
    ):
        verify(secret, '123456')  # pyright: ignore[reportCallIssue, reportArgumentType]
    with pytest.raises(
        TypeError, match='secret must be a bytes-like object or a Base32 string'
    ):
        verify(secret, 'not-a-code')  # pyright: ignore[reportCallIssue, reportArgumentType]


@pytest.mark.parametrize('code', [None, 123456.0, b'123456', [], object()])
def test_code_type_errors(code: object) -> None:
    with pytest.raises(TypeError, match='code must be a string or an integer'):
        verify(SECRET_SHA1, code)  # pyright: ignore[reportCallIssue, reportArgumentType]


def test_large_integer_time_is_exact_above_float64_precision() -> None:
    base = 1 << 53
    assert counter(base, step_seconds=1, t0=base) == 0
    assert counter(base + 1, step_seconds=1, t0=base) == 1
    assert counter(base + 2, step_seconds=1, t0=base) == 2
    assert (
        generate(SECRET_SHA1, time=base + 1, step_seconds=1, t0=base)
        == generate(SECRET_SHA1, counter=1)
    )
    assert verify(
        SECRET_SHA1,
        generate(SECRET_SHA1, counter=1),
        time=base + 1,
        step_seconds=1,
        t0=base,
        window=0,
    )

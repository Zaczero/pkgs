import sys
from typing import Literal, SupportsIndex, TypeAlias, overload

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
else:
    from typing_extensions import Buffer

_Algorithm: TypeAlias = Literal['sha1', 'sha256', 'sha512']

__all__ = ['counter', 'generate', 'verify']

def counter(
    time: float | None = None,
    *,
    step_seconds: SupportsIndex = 30,
    t0: SupportsIndex = 0,
) -> int:
    """Return the TOTP counter for a Unix timestamp in seconds.

    Finite ``time`` values are floored to whole seconds. If ``time`` is omitted,
    the current system time is used. The counter is
    ``floor((floor(time) - t0) / step_seconds)``. Negative timestamps are
    supported.

    Parameters
    ----------
    time : float or None, default None
        Unix timestamp in seconds, or ``None`` to use the current system time.
    step_seconds : int, default 30
        Positive time-step duration in seconds.
    t0 : int, default 0
        Unix time origin in signed 64-bit seconds.

    Returns
    -------
    int
        The derived signed 64-bit TOTP counter.

    Raises
    ------
    ValueError
        If ``step_seconds`` is nonpositive, ``time`` is nonfinite or out of
        range, or the derived counter does not fit a signed 64-bit integer.
    TypeError
        If a typed time or integer argument has an incompatible Python type.
    OverflowError
        If ``step_seconds`` or ``t0`` is outside the signed 64-bit integer
        range.
    """

@overload
def generate(
    secret: Buffer | str,
    *,
    digits: SupportsIndex = 6,
    algorithm: _Algorithm = 'sha1',
    time: float | None = None,
    counter: None = None,
    step_seconds: SupportsIndex = 30,
    t0: SupportsIndex = 0,
) -> str: ...
@overload
def generate(
    secret: Buffer | str,
    *,
    digits: SupportsIndex = 6,
    algorithm: _Algorithm = 'sha1',
    time: None = None,
    counter: SupportsIndex,
    step_seconds: SupportsIndex = 30,
    t0: SupportsIndex = 0,
) -> str: ...
@overload
def generate(
    secret: Buffer | str,
    *,
    digits: SupportsIndex = 6,
    algorithm: _Algorithm = 'sha1',
    time: None = None,
    counter: SupportsIndex | None = None,
    step_seconds: SupportsIndex = 30,
    t0: SupportsIndex = 0,
) -> str:
    """Generate a zero-padded TOTP code for the supplied counter or time.

    ``secret`` may be a bytes-like buffer or Base32 text. Base32 text is
    case-insensitive; ASCII whitespace and ``=`` are ignored. ``time`` and
    ``counter`` are mutually exclusive. If ``counter`` is supplied,
    ``step_seconds`` and ``t0`` are unused. When neither is supplied, the
    current system time is used with ``step_seconds`` and ``t0``.

    Parameters
    ----------
    secret : Buffer or str
        Raw secret bytes (any C-contiguous or strided unsigned 1-byte buffer) or a
        Base32-encoded string.
    digits : int, default 6
        Number of decimal digits in the generated code (1 through 9).
    algorithm : {'sha1', 'sha256', 'sha512'}, default 'sha1'
        HMAC digest algorithm.
    time : float or None, default None
        Unix timestamp in seconds; mutually exclusive with ``counter``.
    counter : int or None, optional
        Explicit signed 64-bit counter; mutually exclusive with ``time``.
    step_seconds : int, default 30
        Positive time-step duration in seconds when deriving a counter.
    t0 : int, default 0
        Unix time origin in signed 64-bit seconds when deriving a counter.

    Returns
    -------
    str
        Zero-padded decimal TOTP code of length ``digits``.

    Raises
    ------
    ValueError
        If the secret contains invalid Base32 text, the algorithm or digit
        count is unsupported, ``time`` and ``counter`` are both set, a derived
        counter uses a nonpositive step, a time or derived counter is out of
        range or nonfinite, or a memoryview secret has been released.
    TypeError
        If the secret is not a bytes-like object or string, or a typed option
        has an incompatible Python type.
    BufferError
        If a buffer secret cannot be viewed as unsigned bytes.
    OverflowError
        If ``digits`` is outside the unsigned-byte range or an ``i64``
        time/counter option is outside its signed range.
    """

@overload
def verify(
    secret: Buffer | str,
    code: str | int,
    *,
    digits: SupportsIndex = 6,
    algorithm: _Algorithm = 'sha1',
    time: float | None = None,
    counter: None = None,
    step_seconds: SupportsIndex = 30,
    t0: SupportsIndex = 0,
    window: SupportsIndex = 1,
) -> bool: ...
@overload
def verify(
    secret: Buffer | str,
    code: str | int,
    *,
    digits: SupportsIndex = 6,
    algorithm: _Algorithm = 'sha1',
    time: None = None,
    counter: SupportsIndex,
    step_seconds: SupportsIndex = 30,
    t0: SupportsIndex = 0,
    window: SupportsIndex = 1,
) -> bool: ...
@overload
def verify(
    secret: Buffer | str,
    code: str | int,
    *,
    digits: SupportsIndex = 6,
    algorithm: _Algorithm = 'sha1',
    time: None = None,
    counter: SupportsIndex | None = None,
    step_seconds: SupportsIndex = 30,
    t0: SupportsIndex = 0,
    window: SupportsIndex = 1,
) -> bool:
    """Verify a candidate TOTP code against the supplied counter or time.

    ``secret`` may be a bytes-like buffer or Base32 text. Base32 text is
    case-insensitive; ASCII whitespace and ``=`` are ignored. ``time`` and
    ``counter`` are mutually exclusive. String codes use their ASCII decimal
    digits; other bytes are ignored, and exactly ``digits`` decimal digits are
    required. Integer codes must satisfy ``0 <= code < 10**digits``. With valid
    secret and configuration arguments, a malformed or nonmatching candidate
    returns ``False``. An invalid secret raises an exception even when the
    candidate is malformed.

    The candidate code comparison uses a constant-time comparison. Complete
    verification is not constant-time: validation and counter search can return
    early. Verification is stateless and does not prevent replay or limit
    attempts.

    Parameters
    ----------
    secret : Buffer or str
        Raw secret bytes (any C-contiguous or strided unsigned 1-byte buffer) or a
        Base32-encoded string.
    code : str or int
        Candidate TOTP code to verify.
    digits : int, default 6
        Number of decimal digits in the expected code (1 through 9).
    algorithm : {'sha1', 'sha256', 'sha512'}, default 'sha1'
        HMAC digest algorithm.
    time : float or None, default None
        Unix timestamp in seconds; mutually exclusive with ``counter``.
    counter : int or None, optional
        Explicit signed 64-bit counter; mutually exclusive with ``time``.
    step_seconds : int, default 30
        Positive time-step duration in seconds when deriving a counter.
    t0 : int, default 0
        Unix time origin in signed 64-bit seconds when deriving a counter.
    window : int, default 1
        Allowed counter drift in steps (checked in order T, T-1, T+1, ...).

    Returns
    -------
    bool
        ``True`` if ``code`` matches within ``window``, ``False`` otherwise.

    Raises
    ------
    ValueError
        If the secret contains invalid Base32 text, the algorithm or digit
        count is unsupported, ``time`` and ``counter`` are both set, a derived
        counter uses a nonpositive step, a time or derived counter is out of
        range or nonfinite, or a memoryview secret has been released.
    TypeError
        If the secret is not a bytes-like object or string, the code is not a
        string or integer, or a typed option has an incompatible Python type.
    BufferError
        If a buffer secret cannot be viewed as unsigned bytes.
    OverflowError
        If ``digits`` or ``window`` is outside the unsigned-byte range or an
        ``i64`` time/counter option is outside its signed range.
    """

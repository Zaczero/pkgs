from typing import SupportsIndex

__all__ = ['generate', 'generate_many', 'timestamp_ms']

def generate() -> int:
    """Reserve one increasing, signed-64-bit-compatible identifier in this process's shared state.

    Logical milliseconds advance on sequence exhaustion and never move backward.
    Independently initialized processes can collide. Forked children must exec
    before generation; there is no automatic reset.

    Returns
    -------
    int
        A nonnegative 63-bit integer identifier.

    Raises
    ------
    OverflowError
        If the 47-bit millisecond timestamp horizon is exhausted.
    """

def generate_many(n: SupportsIndex, /) -> list[int]:
    """Reserve ``n`` contiguous increasing identifiers at one logical millisecond.

    Zero returns an empty list without reserving. Concurrent calls reserve
    disjoint intervals in reservation order. Forked children must exec before
    generation; there is no automatic reset.

    Parameters
    ----------
    n : int
        Number of identifiers to reserve, from 0 through 65536 inclusive.

    Returns
    -------
    list[int]
        Contiguous increasing 63-bit integer identifiers.

    Raises
    ------
    ValueError
        If ``n`` is negative or greater than 65536.
    TypeError
        If ``n`` is not an integer (``__index__``).
    OverflowError
        If the 47-bit millisecond timestamp horizon is exhausted.
    """

def timestamp_ms(zid: SupportsIndex, /) -> int:
    """Extract the upper 48 bits of an unsigned 64-bit integer as UNIX milliseconds.

    Generated ZIDs use only 47 timestamp bits and may lead physical time. This
    function extracts bits and does not validate provenance.

    Parameters
    ----------
    zid : int
        Unsigned 64-bit integer identifier.

    Returns
    -------
    int
        Logical UNIX millisecond timestamp in the upper 48 bits.

    Raises
    ------
    OverflowError
        If ``zid`` is outside the unsigned 64-bit integer range.
    TypeError
        If ``zid`` is not an integer (``__index__``).
    """

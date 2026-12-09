from typing import SupportsIndex

__all__ = ['decode_rgb', 'encode_rgb']

def encode_rgb(
    rgb: bytes,
    width: SupportsIndex,
    height: SupportsIndex,
    x_components: SupportsIndex = 4,
    y_components: SupportsIndex = 3,
) -> str:
    """Encode a packed 8-bit RGB buffer as a BlurHash string.

    Parameters
    ----------
    rgb : bytes
        Packed RGB pixel buffer of length ``width * height * 3``.
    width : int
        Positive image width in pixels.
    height : int
        Positive image height in pixels.
    x_components : int, default 4
        Horizontal component count from 1 through 9.
    y_components : int, default 3
        Vertical component count from 1 through 9.

    Returns
    -------
    str
        The encoded ASCII BlurHash string.

    Raises
    ------
    ValueError
        If ``width`` or ``height`` is zero or exceeds supported storage, ``rgb``
        does not contain ``width * height * 3`` bytes, or ``x_components`` or
        ``y_components`` is outside ``1..=9``.
    TypeError
        If an argument has an incompatible Python type.
    OverflowError
        If ``width`` or ``height`` is negative or outside the native unsigned
        pointer-sized integer range.
    """

def decode_rgb(
    blurhash: str,
    width: SupportsIndex,
    height: SupportsIndex,
    *,
    punch: float = 1.0,
) -> bytes:
    """Decode a BlurHash string into packed 8-bit RGB pixel bytes.

    Surrounding whitespace on ``blurhash`` is ignored. The output buffer has
    length ``width * height * 3`` in row-major RGB order.

    Parameters
    ----------
    blurhash : str
        The encoded BlurHash string.
    width : int
        Positive output width in pixels.
    height : int
        Positive output height in pixels.
    punch : float, default 1.0
        Finite, nonnegative AC-component contrast scale.

    Returns
    -------
    bytes
        Packed RGB pixel data of length ``width * height * 3``.

    Raises
    ------
    ValueError
        If ``blurhash`` is malformed, ``width`` or ``height`` is zero or exceeds
        supported storage, or ``punch`` is negative or nonfinite.
    TypeError
        If an argument has an incompatible Python type.
    OverflowError
        If ``width`` or ``height`` is negative or outside the native unsigned
        pointer-sized integer range, or ``punch`` cannot be converted to a float.
    MemoryError
        If Python cannot allocate the output byte buffer.
    """

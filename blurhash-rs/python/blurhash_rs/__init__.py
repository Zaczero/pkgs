from __future__ import annotations

from contextlib import nullcontext

from blurhash_rs._lib import decode_rgb, encode_rgb

TYPE_CHECKING = False
if TYPE_CHECKING:
    from os import PathLike
    from typing import IO

    from PIL import Image

__all__ = [
    'BlurhashDecodeError',
    'decode',
    'decode_rgb',
    'encode',
    'encode_rgb',
]


class BlurhashDecodeError(ValueError):
    """A hash or output-dimension error raised by ``decode``.

    The ``blurhash`` attribute retains the input passed to the decoder.
    """

    def __init__(self, blurhash: str, message: str | None = None):
        self._message = message
        super().__init__(
            f'invalid blurhash: {blurhash!r}' if message is None else message
        )
        self.blurhash = blurhash

    def __reduce__(
        self,
    ) -> tuple[type[BlurhashDecodeError], tuple[str, str | None]]:
        return (type(self), (self.blurhash, self._message))


def encode(
    image: Image.Image | str | bytes | PathLike[str] | PathLike[bytes] | IO[bytes],
    x_components: int = 4,
    y_components: int = 3,
) -> str:
    """Encode a Pillow image or image source as a BlurHash string.

    Parameters
    ----------
    image
        A Pillow image, or an image source accepted by ``PIL.Image.open``.
    x_components, y_components
        Component counts from 1 through 9.

    Returns
    -------
    str
        The encoded BlurHash.

    Notes
    -----
    A caller-supplied Pillow image remains open and unchanged. Images opened by
    this function from a filename or path are closed after encoding; a
    caller-supplied file-like object remains open. Non-RGB images are converted
    to RGB; alpha is discarded rather than composited against a background.

    Raises
    ------
    ValueError
        If the image dimensions or component counts are invalid.
    TypeError
        If an argument has an incompatible type.
    OSError
        If Pillow cannot read the image source.
    """
    from PIL import Image

    with (
        nullcontext(image)
        if isinstance(image, Image.Image)
        else Image.open(image) as img
    ):
        if img.mode != 'RGB':
            img = img.convert('RGB')
        width, height = img.size
        data = img.tobytes()
        return encode_rgb(data, width, height, x_components, y_components)


def decode(
    blurhash: str,
    width: int,
    height: int,
    *,
    punch: float = 1.0,
) -> Image.Image:
    """Decode a BlurHash into an RGB Pillow image.

    Parameters
    ----------
    blurhash
        The encoded BlurHash string.
    width, height
        Positive output dimensions in pixels.
    punch
        Finite, nonnegative AC-component contrast scale. Zero removes contrast,
        values between zero and one reduce it, and values above one increase
        it. The DC color is preserved; output RGB channels are clipped to their
        displayable range.

    Returns
    -------
    PIL.Image.Image
        The decoded image in RGB mode.

    Notes
    -----
    The decoder allocates ``width * height * 3`` bytes for RGB pixel data.
    Representability checks do not impose a memory budget.

    Raises
    ------
    BlurhashDecodeError
        If the hash is malformed or the dimensions are nonpositive or outside
        the supported storage range, or ``punch`` is negative or nonfinite.
        The exception retains ``blurhash``.
    TypeError
        If an argument has an incompatible type.
    MemoryError
        If Pillow or Python cannot allocate the output image.
    """
    from PIL import Image

    if width <= 0 or height <= 0:
        raise BlurhashDecodeError(
            blurhash,
            f'width and height must be positive, got {width}x{height}',
        )
    try:
        data = decode_rgb(blurhash, width, height, punch=punch)
    except (OverflowError, ValueError) as e:
        raise BlurhashDecodeError(blurhash, str(e)) from e
    else:
        return Image.frombuffer('RGB', (width, height), data, 'raw', 'RGB', 0, 1)

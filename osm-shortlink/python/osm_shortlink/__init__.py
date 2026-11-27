from typing import NamedTuple

from osm_shortlink._lib import decode as _decode
from osm_shortlink._lib import encode

__all__ = (
    'ShortlinkLocation',
    'decode',
    'encode',
)


class ShortlinkLocation(NamedTuple):
    """Decoded OpenStreetMap shortlink cell location.

    Attributes
    ----------
    lon : float
        Quantized longitude in degrees.
    lat : float
        Quantized latitude in degrees.
    zoom : int
        Zoom level from 0 through 22 inclusive.
    """

    lon: float
    lat: float
    zoom: int


def decode(code: str, /) -> ShortlinkLocation:
    """Decode a shortlink code into a quantized location and zoom.

    The decoded coordinate identifies the encoded grid cell; it is not
    necessarily the original coordinate supplied to ``encode``. Characters
    outside the shortlink alphabet are ignored, and legacy ``@`` and ``=``
    spellings remain accepted. This function decodes a code, not a complete
    URL.

    Parameters
    ----------
    code : str
        The OpenStreetMap shortlink code.

    Returns
    -------
    ShortlinkLocation
        Named tuple ``(lon, lat, zoom)`` supporting both tuple unpacking and
        attribute access.

    Raises
    ------
    ValueError
        If the token has too few or too many encoded coordinate bits.
    TypeError
        If ``code`` is not a string.
    """
    return ShortlinkLocation(*_decode(code))

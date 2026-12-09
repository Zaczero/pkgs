from typing import SupportsIndex

__all__ = ['decode', 'encode']

def encode(lon: float, lat: float, *, zoom: SupportsIndex = 16) -> str:
    """Encode a coordinate pair and zoom level into an OpenStreetMap shortlink code.

    Longitude and latitude must be finite. Longitude wraps around the world;
    latitude reflects across the poles with a corresponding 180-degree
    longitude shift. The north pole maps to the highest latitude cell.
    Coordinate values are quantized to the selected shortlink cell. After
    Python argument conversion, zoom range is checked before coordinate
    finiteness.

    Parameters
    ----------
    lon : float
        Longitude in degrees.
    lat : float
        Latitude in degrees.
    zoom : int, default 16
        Zoom level from 0 through 22 inclusive.

    Returns
    -------
    str
        The encoded ASCII shortlink code.

    Raises
    ------
    ValueError
        If a coordinate is not finite or ``zoom`` is greater than 22.
    TypeError
        If an argument has an incompatible Python type.
    OverflowError
        If a coordinate cannot be converted to a float or ``zoom`` cannot be
        extracted as an unsigned byte.

    Examples
    --------
    >>> encode(0.055, 51.511, zoom=9)
    '0EEQjE--'
    """

def decode(code: str, /) -> tuple[float, float, int]:
    """Decode a shortlink code into a quantized (longitude, latitude, zoom) tuple.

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
    tuple[float, float, int]
        Quantized ``(lon, lat, zoom)`` tuple.

    Raises
    ------
    ValueError
        If the token has too few or too many encoded coordinate bits.
    TypeError
        If ``code`` is not a string.

    Examples
    --------
    >>> decode('0EEQjE--')
    (0.054931640625, 51.510772705078125, 9)
    """

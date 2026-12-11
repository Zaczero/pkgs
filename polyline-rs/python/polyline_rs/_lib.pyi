from collections.abc import Iterable
from typing import Literal, SupportsIndex, TypeAlias

__all__ = ['decode', 'encode']

_Order: TypeAlias = Literal['lonlat', 'latlon']

def encode(
    coordinates: Iterable[Iterable[float]],
    *,
    precision: SupportsIndex = 5,
    order: _Order = 'lonlat',
) -> str:
    """Encode coordinate pairs into a Google Encoded Polyline string.

    Extra values in each coordinate row are ignored. Coordinates are rounded
    half away from zero after scaling. The rounded scaled coordinates and their
    successive deltas must fit signed 32-bit integers. Precision is accepted
    when its decimal scale and inverse are finite and positive and the decoded
    signed 32-bit coordinate range remains finite.

    Parameters
    ----------
    coordinates : Iterable[Iterable[float]]
        Sequence or iterable of coordinate pairs ordered according to ``order``.
    precision : int, default 5
        Decimal precision (typically ``5`` for Google Polylines or ``6`` for
        OSRM/Valhalla).
    order : {'lonlat', 'latlon'}, default 'lonlat'
        Axis order of each input coordinate pair.

    Returns
    -------
    str
        The ASCII-encoded polyline string.

    Raises
    ------
    ValueError
        If ``order`` is invalid, a row has fewer than two values, a coordinate
        or delta is not representable, or ``precision`` cannot be represented
        by the codec.
    TypeError
        If ``coordinates`` or a coordinate row is not iterable, a value cannot
        be converted to a float, or a typed option has an incompatible Python
        type. Exceptions raised by user-defined iterators propagate.
    OverflowError
        If ``precision`` or a coordinate value is outside its supported
        Python-to-native numeric range.
    """

def decode(
    polyline: str,
    *,
    precision: SupportsIndex = 5,
    order: _Order = 'lonlat',
) -> list[tuple[float, float]]:
    """Decode a Google Encoded Polyline string into coordinate pairs.

    Surrounding whitespace is stripped. The decoder accepts only the encoded
    ASCII value range and rejects malformed or overflowing values.

    Parameters
    ----------
    polyline : str
        The encoded polyline string.
    precision : int, default 5
        Decimal precision matching the encoder.
    order : {'lonlat', 'latlon'}, default 'lonlat'
        Axis order of each returned coordinate pair.

    Returns
    -------
    list[tuple[float, float]]
        Decoded coordinate pairs ordered according to ``order``.

    Raises
    ------
    ValueError
        If ``order`` is invalid, ``precision`` is not representable, or the
        encoded values are invalid, incomplete, or overflow signed 32-bit
        coordinates.
    TypeError
        If ``polyline`` or ``order`` is not a string, or ``precision`` is not
        an integer.
    OverflowError
        If ``precision`` is outside the signed 32-bit integer range.
    """

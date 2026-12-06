"""JSON encoding intent and source-preserving PostgreSQL documents."""

import json
import math
from dataclasses import dataclass
from decimal import Decimal, DecimalException
from typing import Generic, Literal, TypeVar

from gres import errors
from gres._buffer import Buffer, snapshot

_T_co = TypeVar('_T_co', covariant=True)


@dataclass(frozen=True, slots=True)
class Json(Generic[_T_co]):
    """Bind a Python value as a JSON value, encoded when the statement is admitted.

    Needed only where a bare parameter means something else: `Json('text')` is a JSON
    string, whereas a bare `str` is JSON source text, and `Json(None)` is JSON `null`,
    whereas a bare `None` is SQL NULL.
    """

    value: _T_co


def _float(token: str) -> float:
    number = float(token)
    if not math.isfinite(number) or (not number and not Decimal(token).is_zero()):
        raise errors.DecodingError(
            'JSON number is outside the Python float range; use document mode'
        )
    return number


def _integer(token: str) -> int:
    try:
        return int(token)
    except ValueError:
        # The JSON scanner supplies a valid integer. Decimal avoids the interpreter's
        # decimal-string digit limit without changing process-wide settings.
        return int(Decimal(token))


def _constant(token: str) -> object:
    raise errors.DecodingError(f'{token} is not a JSON number')


_DECODERS = {
    mode: json.JSONDecoder(
        parse_float=parse_float, parse_int=_integer, parse_constant=_constant
    )
    for mode, parse_float in (('python', _float), ('decimal', Decimal))
}


def parse_json(
    text: str, *, numbers: Literal['python', 'decimal'] = 'python'
) -> object:
    if numbers not in ('python', 'decimal'):
        raise ValueError('numbers must be python or decimal')
    decoder = _DECODERS[numbers]
    try:
        # JSONB has no surrounding whitespace. Skip the two whitespace scans but
        # still require one complete value; json and caller-owned documents may be padded.
        if text and text[0] not in ' \t\n\r' and text[-1] not in ' \t\n\r':
            value, end = decoder.raw_decode(text)
            if end != len(text):
                raise ValueError('trailing JSON data')
            return value
        return decoder.decode(text)
    except (ValueError, RecursionError, DecimalException) as exc:
        raise errors.DecodingError('invalid or unrepresentable JSON document') from exc


def json_classes(document: bool) -> tuple[type, ...]:
    """Parsed JSON can also produce None from a non-NULL wire cell."""
    return (
        (JsonDocument,) if document else (dict, list, str, int, float, bool, type(None))
    )


@dataclass(frozen=True, slots=True, init=False)
class JsonDocument:
    """Unparsed JSON source text. JSONB preserves only the server's rendered form."""

    text: str

    def __init__(self, text: str | Buffer, /) -> None:
        if isinstance(text, str):
            source = str.__str__(text)
        else:
            source = snapshot(text).decode('utf-8')
        object.__setattr__(self, 'text', source)

    def __str__(self) -> str:
        return self.text

    def decode(self, *, numbers: Literal['python', 'decimal'] = 'python') -> object:
        """Parse the document. Decimal mode retains exact non-integer numeric tokens."""
        return parse_json(self.text, numbers=numbers)

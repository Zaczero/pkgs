"""Immutable result representation policy for connections and individual operations."""

from dataclasses import dataclass
from typing import Literal

from gres import errors
from gres._types import TemporalMode


@dataclass(frozen=True, slots=True, kw_only=True)
class Decoding:
    """Row decoding policy for a connection or individual call. Unspecified fields inherit the connection policy.

    With no overrides, arrays become lists, PostGIS rows use gometry, JSON is
    parsed, temporal values use standard `datetime` types, and unknown types return
    qualified `PgValue` objects. Use `geometry='exact'` for EWKB without gometry.
    Arrow result fields have their own schema and do not use these row defaults.
    """

    arrays: Literal['list', 'exact'] | None = None
    geometry: Literal['exact', 'gometry'] | None = None
    json: Literal['parsed', 'document'] | None = None
    temporal: TemporalMode | None = None
    unknown: Literal['value', 'error'] | None = None

    def __post_init__(self) -> None:
        if self.arrays not in ('list', 'exact', None):
            raise errors.ConfigurationError('arrays decoding must be list or exact')
        if self.json not in ('parsed', 'document', None):
            raise errors.ConfigurationError('json decoding must be parsed or document')
        if self.temporal not in ('standard', 'exact', None):
            raise errors.ConfigurationError(
                'temporal decoding must be standard or exact'
            )
        if self.unknown not in ('value', 'error', None):
            raise errors.ConfigurationError('unknown decoding must be value or error')
        if self.geometry not in ('exact', 'gometry', None):
            raise errors.ConfigurationError(
                'geometry decoding must be exact or gometry'
            )

    def _with(self, override: 'Decoding | None') -> 'Decoding':
        if override is None:
            return self
        return Decoding(
            arrays=override.arrays or self.arrays,
            geometry=override.geometry or self.geometry,
            json=override.json or self.json,
            temporal=override.temporal or self.temporal,
            unknown=override.unknown or self.unknown,
        )

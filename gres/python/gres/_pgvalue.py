"""Qualified PostgreSQL values whose representation is selected explicitly, not inferred from their bytes."""

from dataclasses import dataclass
from typing import Literal

from gres._buffer import Buffer, snapshot
from gres._identifier import Identifier


@dataclass(frozen=True, slots=True, init=False)
class PgValue:
    """Owning text or binary payload labelled with its PostgreSQL schema and type name.

    A label identifies the intended type, not an equivalent definition in another database.
    Text uses the destination's input routine and session settings; binary data must already
    have the representation expected by that type's receive function.
    """

    data: str | bytes
    type: Identifier

    def __init__(self, data: str | Buffer, /, *, type: Identifier) -> None:
        if not isinstance(type, Identifier) or len(type.parts) != 2:  # pyright: ignore[reportUnnecessaryIsInstance] - public boundary.
            raise ValueError('PgValue requires a schema-qualified type identifier')
        if isinstance(data, str):
            payload = str.__str__(data)
            if '\x00' in payload:
                raise ValueError('PostgreSQL text input cannot contain NUL')
        else:
            payload = snapshot(data)
        object.__setattr__(self, 'data', payload)
        object.__setattr__(self, 'type', type)

    @property
    def format(self) -> Literal['text', 'binary']:
        """PostgreSQL protocol format of the owned payload."""
        return 'text' if isinstance(self.data, str) else 'binary'

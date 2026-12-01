"""PostgreSQL identifier components for composing names, never values or SQL expressions."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True, init=False)
class Identifier:
    """One or more literal name components. A dot inside a component is part of the name."""

    parts: tuple[str, ...]

    def __init__(self, *parts: str) -> None:
        if not parts:
            raise ValueError('an identifier requires at least one name')
        for part in parts:
            if not isinstance(part, str):  # pyright: ignore[reportUnnecessaryIsInstance] - runtime admission for untyped callers.
                raise TypeError('identifier components must be strings')
            if not part or '\x00' in part:
                raise ValueError(
                    'identifier components must be nonempty and cannot contain NUL'
                )
        object.__setattr__(self, 'parts', parts)

    def _sql(self) -> str:
        return '.'.join('"' + str.replace(part, '"', '""') + '"' for part in self.parts)

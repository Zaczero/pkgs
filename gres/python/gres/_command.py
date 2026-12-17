"""Statement completion metadata from PostgreSQL CommandComplete."""

from dataclasses import dataclass

from gres._lib import row_count


@dataclass(frozen=True, slots=True)
class Command:
    """PostgreSQL's final completion tag, not necessarily a transaction commit."""

    tag: str

    @property
    def row_count(self) -> int | None:
        """Affected row count parsed from `tag`, or `None` when the command reports no count."""
        return row_count(self.tag)


@dataclass(frozen=True, slots=True)
class BatchResult:
    """Acknowledged executions, not necessarily committed. The total row count is `None` for commands without a count."""

    commands: int
    row_count: int | None

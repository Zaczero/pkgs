"""PostgreSQL temporal infinities, distinct from finite values and SQL NULL."""

from enum import Enum


class Infinity(Enum):
    """Use with a temporal SQL destination. Exact temporal decoding preserves both signs."""

    NEGATIVE = -1
    POSITIVE = 1

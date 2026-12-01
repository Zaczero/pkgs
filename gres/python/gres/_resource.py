"""Live resources cannot be reconstructed from a snapshot of their Python attributes."""

from typing import Never, SupportsIndex


class SessionResource:
    __slots__ = ()

    def __reduce_ex__(self, protocol: SupportsIndex, /) -> Never:
        raise TypeError(
            f'{type(self).__name__} owns session state and cannot be copied or pickled'
        )

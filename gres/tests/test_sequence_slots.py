"""Python subscription and CPython's native sequence API must agree on bounds."""

from __future__ import annotations

import ctypes
from typing import TYPE_CHECKING

import pytest
from gres import HalfVector, PgPath, PgPoint, PgPolygon, Vector

if TYPE_CHECKING:
    from collections.abc import Sequence


_POINTS = tuple(PgPoint(i, i) for i in range(3))


@pytest.mark.parametrize(
    'values',
    [Vector([0, 1, 2]), HalfVector([0, 1, 2]), PgPath(_POINTS), PgPolygon(_POINTS)],
    ids=['vector', 'halfvec', 'path', 'polygon'],
)
def test_sequence_index_adjusted_once(values: Sequence[object]) -> None:
    # Use uncached function objects so argtypes do not affect other callers.
    size = ctypes.pythonapi['PySequence_Size']
    size.argtypes = [ctypes.py_object]
    size.restype = ctypes.c_ssize_t
    item = ctypes.pythonapi['PySequence_GetItem']
    item.argtypes = [ctypes.py_object, ctypes.c_ssize_t]
    item.restype = ctypes.py_object

    assert size(values) == len(values) == 3
    for i in (-3, -1, 0, 2):
        assert item(values, i) == values[i] == values[i % 3]
    assert tuple(values[::-1]) == tuple(reversed(values))
    for i in (3, -4, -5):
        with pytest.raises(IndexError):
            _ = values[i]
        with pytest.raises(IndexError):
            item(values, i)

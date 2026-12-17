"""Capture the logical byte sequence of a PostgreSQL value's buffer input."""

import sys

__all__ = ['Buffer', 'snapshot']

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
else:
    from typing_extensions import Buffer


def snapshot(data: Buffer) -> bytes:
    """Keep exact bytes; copy other one-byte exporters in logical C order."""
    if type(data) is bytes:
        return data
    if type(data) is memoryview:
        return _one_byte(data)
    with memoryview(data) as view:
        return _one_byte(view)


def _one_byte(view: memoryview) -> bytes:
    if view.itemsize != 1:
        raise ValueError('expected a one-byte buffer')
    return view.tobytes()

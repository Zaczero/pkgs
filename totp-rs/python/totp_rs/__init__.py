from typing import Literal, TypeAlias

from totp_rs._lib import counter, generate, verify

Algorithm: TypeAlias = Literal['sha1', 'sha256', 'sha512']

__all__ = [
    'Algorithm',
    'counter',
    'generate',
    'verify',
]

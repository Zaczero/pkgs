"""Bind policy denials to HTTPX2's request context."""

import httpcore2
import httpx2
from httpcore2 import AutoBackend

from httpx_secure import SSRFProtectionError as _BaseError
from httpx_secure._network import Stack


class SSRFProtectionError(_BaseError[httpx2.Request], httpx2.RequestError):
    pass


STACK = Stack(httpx2, httpcore2, AutoBackend, SSRFProtectionError)

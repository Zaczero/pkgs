"""Bind policy denials to HTTPX's request context."""

import httpcore
import httpx
from httpcore._backends.auto import AutoBackend

from httpx_secure import SSRFProtectionError as _BaseError
from httpx_secure._network import Stack


class SSRFProtectionError(_BaseError[httpx.Request], httpx.RequestError):
    pass


STACK = Stack(httpx, httpcore, AutoBackend, SSRFProtectionError)

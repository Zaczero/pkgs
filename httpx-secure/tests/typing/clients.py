"""The same helper preserves concrete client types and accepts matching callbacks."""

from __future__ import annotations

from ipaddress import IPv4Address, IPv6Address
from typing import assert_type

import httpx
import httpx2

from httpx_secure import SSRFProtectionError, httpx_ssrf_protection


class AppClient(httpx.Client):
    pass


class AsyncAppClient(httpx2.AsyncClient):
    pass


def allowed(host: str, address: IPv4Address | IPv6Address, port: int) -> bool:
    return port == 443


async def async_allowed(
    host: str, address: IPv4Address | IPv6Address, port: int
) -> bool:
    return allowed(host, address, port)


def configure(
    sync: AppClient,
    sync2: httpx2.Client,
    async_client: httpx.AsyncClient,
    async_client2: AsyncAppClient,
) -> None:
    assert_type(httpx_ssrf_protection(sync, custom_validator=allowed), AppClient)
    assert_type(httpx_ssrf_protection(sync2), httpx2.Client)
    assert_type(
        httpx_ssrf_protection(async_client, custom_validator=allowed), httpx.AsyncClient
    )
    assert_type(
        httpx_ssrf_protection(async_client2, custom_validator=async_allowed),
        AsyncAppClient,
    )


def describe(error: SSRFProtectionError) -> None:
    assert_type(error.request.url.path, str)
    assert_type(error.request.method, str)
    assert_type(error.ip_addr, IPv4Address | IPv6Address | None)

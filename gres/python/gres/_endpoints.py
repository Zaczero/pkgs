"""Resolve PostgreSQL host-list settings into ordered network identities and addresses."""

from __future__ import annotations

import ipaddress
import os
import sys
from typing import TYPE_CHECKING

from gres import errors

if TYPE_CHECKING:
    from collections.abc import Sequence

_SOCKET_DIR = '/tmp'  # ruff: ignore[hardcoded-temp-file] - PostgreSQL socket directory.


def _list(value: str | Sequence[str] | None, setting: str) -> tuple[str, ...]:
    if value is None:
        value = ''
    items = tuple(value.split(',')) if isinstance(value, str) else tuple(value)
    if not items or any(not isinstance(s, str) or '\0' in s for s in items):  # pyright: ignore[reportUnnecessaryIsInstance] - untyped configuration.
        raise errors.ConfigurationError(
            f'{setting} requires a nonempty list of host entries without NUL'
        )
    return items


def endpoints(
    host: str | Sequence[str] | None,
    hostaddr: str | Sequence[str] | None,
    port: int | str | Sequence[int] | None,
) -> tuple[tuple[str, str | None, int], ...]:
    """A singleton port broadcasts. A missing host selects local sockets unless an IP was supplied."""
    hosts = _list(host, 'host')
    addresses = _list(hostaddr, 'hostaddr')
    if hosts == ('',):
        hosts *= len(addresses)
    if addresses == ('',):
        addresses *= len(hosts)
    if port is None:
        port = ''
    ports = (
        tuple(port.split(','))
        if isinstance(port, str)
        else (port,)
        if isinstance(port, int)
        else tuple(port)
    )
    if len(ports) == 1:
        ports *= len(hosts)
    if len(hosts) != len(addresses) or len(hosts) != len(ports):
        raise errors.ConfigurationError(
            'host, hostaddr and port list lengths must agree, or one port can apply to every host'
        )
    result: list[tuple[str, str | None, int]] = []
    for hostname, address, p in zip(hosts, addresses, ports, strict=True):
        try:
            number = 5432 if isinstance(p, str) and not p else int(p)
        except (ValueError, TypeError) as exc:
            raise errors.ConfigurationError('invalid PostgreSQL port') from exc
        if not 1 <= number <= 65535 or isinstance(p, bool):
            raise errors.ConfigurationError('port must be between 1 and 65535')
        if address:
            try:
                ipaddress.ip_address(address)
            except ValueError as exc:
                raise errors.ConfigurationError(
                    'hostaddr requires a numeric IP address'
                ) from exc
        if identity := hostname or address:
            result.append((identity, address or None, number))
        else:
            defaults = (
                ('localhost',)
                if os.name == 'nt'
                else ('/var/run/postgresql', _SOCKET_DIR)
                if sys.platform.startswith('linux')
                else (_SOCKET_DIR,)
            )
            result.extend((local, None, number) for local in defaults)
    return tuple(result)

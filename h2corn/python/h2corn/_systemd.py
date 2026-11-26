"""Best-effort `sd_notify(3)` (`READY=1` / `STOPPING=1`) over `AF_UNIX` `$NOTIFY_SOCKET`.

No-op when `$NOTIFY_SOCKET` is unset.
"""

from __future__ import annotations

import os
import socket
import sys

_MESSAGE_READY = b'READY=1'
_MESSAGE_STOPPING = b'STOPPING=1'


def _address() -> str | None:
    """Return the `AF_UNIX` notification socket path (or abstract `@` address), or `None`."""
    address = os.environ.get('NOTIFY_SOCKET')
    if not address:
        return None
    if address.startswith('@'):
        return '\0' + address.removeprefix('@')
    if not address.startswith('/'):
        return None
    return address


def _notify(message: bytes) -> bool:
    """Send a non-blocking datagram to `$NOTIFY_SOCKET`; returns `False` on error without raising or logging."""
    if sys.platform == 'win32':
        return False
    address = _address()
    if address is None:
        return False
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            # Non-blocking: a full receive queue, or a `systemd` that has
            # stopped draining, would otherwise park startup or shutdown here
            # indefinitely. `EAGAIN` is simply an undelivered notification.
            sock.setblocking(False)
            _ = sock.sendto(message, address)
    except OSError:
        return False
    return True


def notify_ready() -> bool:
    """Report that the server is now accepting requests."""
    return _notify(_MESSAGE_READY)


def notify_stopping() -> bool:
    """Report that shutdown has begun.

    Sent as draining starts rather than after it, so the unit's published state
    matches what the process is actually doing. This reports state; it does not
    start or extend `TimeoutStopSec`, which `systemd` runs independently.
    """
    return _notify(_MESSAGE_STOPPING)


def notification_configured() -> bool:
    """Whether a `Type=notify` endpoint is present at all.

    Lets a caller tell "nothing to notify" from "tried and failed", which are
    the same `False` from `notify_ready`.
    """
    return _address() is not None

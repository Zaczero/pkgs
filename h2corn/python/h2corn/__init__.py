"""
High-performance ASGI server for Python, built in Rust.

`h2corn` accepts HTTP/1.1 and cleartext HTTP/2 (`h2c`) and can terminate TLS
directly. Keep cleartext `h2c` connections within a private network.

The two entrypoints are:

- [`serve`][h2corn.serve] — start the server through the multi-worker supervisor
  (Unix) or in-process (Windows). This matches the behavior of the `h2corn` CLI.
- [`Server`][h2corn.Server] — embed a single-worker server in your own event loop.

Configuration is provided through [`Config`][h2corn.Config] and
[`RequestPolicy`][h2corn.RequestPolicy], and ASGI/configuration typing aliases
live in `h2corn.types`.
"""

from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Any as _Any

from h2corn._config import Config, RequestPolicy

if _TYPE_CHECKING:
    from h2corn._lib import SendAfterCloseError
    from h2corn._server import Server, serve

__all__ = (
    'Config',
    'RequestPolicy',
    'SendAfterCloseError',
    'Server',
    'serve',
)


def __getattr__(name: str) -> _Any:
    if name in {'Server', 'serve'}:
        import h2corn._server as server_module

        value = getattr(server_module, name)
    elif name == 'SendAfterCloseError':
        import h2corn._lib as lib_module

        value = getattr(lib_module, name)
    else:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')

    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})

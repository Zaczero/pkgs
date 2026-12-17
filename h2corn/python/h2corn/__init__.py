"""
ASGI server for Python, built in Rust.

`h2corn` accepts HTTP/1.1 and cleartext HTTP/2 (`h2c`) and can terminate TLS
directly. Keep cleartext `h2c` connections within a private network.

- [`run`][h2corn.run] — run under the Unix worker supervisor or in-process
  on Windows, like the `h2corn` CLI.
- [`Server`][h2corn.Server] — embed a single-worker server in your own event loop.

[`Config`][h2corn.Config] sets server defaults and [`RequestPolicy`][h2corn.RequestPolicy]
overrides limits and timeouts by path. `h2corn.types` defines ASGI and configuration
type aliases.
"""

from typing import TYPE_CHECKING
from typing import Any as _Any

from h2corn._config import Config, RequestPolicy

__all__ = (
    'Config',
    'RequestPolicy',
    'SendAfterCloseError',
    'Server',
    'run',
)


if TYPE_CHECKING:
    from h2corn._lib import SendAfterCloseError
    from h2corn._server import Server, run
else:
    del TYPE_CHECKING

    # Only the runtime needs a fallback. Advertising one to type checkers
    # would make every misspelled import a valid application entrypoint.
    def __getattr__(name: str) -> _Any:
        if name in {'Server', 'run'}:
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

from collections.abc import Awaitable, Callable, Sequence
from typing import Never, Self, final

from h2corn._config import Config
from h2corn._lifespan import PreparedApplication
from h2corn._server import TlsMaterial

__all__ = [
    'SendAfterCloseError',
    '_PreparedTls',
    'duration_fits_monotonic_clock',
    'emit_banner',
    'prepare_tls',
    'serve_fds',
    'validate_response_headers',
]

class SendAfterCloseError(OSError):
    """Raised when an application sends on an HTTP or WebSocket stream the server has already closed."""

@final
class _PreparedTls:
    """Validated, immutable TLS acceptor state prepared once from PEM bytes.

    Built while the process can still read the key files; workers reuse the
    same value after privilege drop and never reopen the paths.
    """

    def __new__(cls, _nonconstructible: Never, /) -> Self: ...

def duration_fits_monotonic_clock(seconds: float) -> bool:
    """Check whether a duration can be added to the current monotonic time.

    Args:
        seconds: Duration in seconds.

    Returns:
        True if seconds can form a native monotonic deadline; otherwise False.
    """

def validate_response_headers(headers: tuple[str, ...]) -> None:
    """Check configured response header syntax without retaining a native copy.

    Args:
        headers: Strings in lowercase ``name: value`` form.

    Raises:
        ValueError: A header has an invalid or reserved name or a malformed value.
    """

def prepare_tls(
    config: Config,
    tls_material: TlsMaterial | None = None,
) -> _PreparedTls:
    """Convert PEM material into an immutable native TLS acceptor, or plaintext.

    Runs the same `server_config` extraction serving uses so `--check-config`
    rejects bad cert/key/CA bytes before any worker starts.

    Args:
        config: The server configuration to extract from.
        tls_material: PEM certificate, key and CA bytes; `None` serves plaintext.

    Returns:
        The prepared acceptor, to be handed to every worker.

    Raises:
        ValueError: If `config` contains an invalid native setting or
            `tls_material` contains invalid PEM certificates, private key, or
            CA bundle data.
    """

def emit_banner(config: Config, tls: _PreparedTls) -> None:
    """Print the startup banner for a validated server configuration.

    Args:
        config: The validated server configuration.
        tls: The prepared acceptor, which decides whether the banner says HTTPS.

    Raises:
        ValueError: If `config` contains an invalid native setting.
    """

def serve_fds(
    prepared_application: PreparedApplication,
    fds: Sequence[int],
    config: Config,
    shutdown_trigger: Awaitable[str],
    retire_trigger: Callable[[], None] | None = None,
    ready_trigger: Callable[[BaseException | None], None] | None = None,
    quiesce_fd: int | None = None,
    *,
    prepared_tls: _PreparedTls,
) -> Awaitable[None]:
    """Adopt listener file descriptors and run one worker until shutdown.

    Borrows every descriptor in `fds` and `quiesce_fd` for this synchronous call,
    duplicating them before returning the awaitable. The caller retains and may
    close the sources immediately after return; native duplicates are closed
    when serving ends or startup fails.

    `prepared_tls` is required: PEM is converted once in `prepare_tls` and
    reused here. There is no path that reopens certificate files in a worker.

    Args:
        prepared_application: The primary loop's prepared app and source.
        fds: Listener descriptors to borrow and duplicate.
        config: The validated server configuration.
        shutdown_trigger: Awaited to begin a graceful shutdown.
        retire_trigger: Called when accepting stops while in-flight requests drain.
        ready_trigger: Called with `None` when the worker accepts connections,
            or a startup error before retained rollback.
        quiesce_fd: Descriptor signalling quiesce; borrowed and duplicated on Unix.
        prepared_tls: The acceptor built once by `prepare_tls`.

    Returns:
        Completes when the worker has stopped serving.

    Raises:
        ValueError: If `fds` or `config` contains an invalid value,
            `runtime_threads` differs from an earlier call in the same process,
            or `loop_threads > 1` is requested on a custom event loop.
        OSError: If duplicating or adopting a listener or quiesce descriptor
            fails.
        RuntimeError: If no asyncio event loop is running, loop-thread startup
            fails, or the server task panics.
    """

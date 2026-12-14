from __future__ import annotations

import asyncio
import os
import re
import sys
import threading
import warnings
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast, overload

from h2corn._cli import ImportSettings, run_cli
from h2corn._config import Config, config_options, option_name
from h2corn._lifespan import (
    LifespanStartupError,
    PreparedApplication,
    await_with_timeout,
    cancel_task,
    startup_timeout_message,
)
from h2corn._log import Event, exit_on_error
from h2corn._socket import (
    ListenerLease,
    bound_addresses,
    bound_sockets,
    lease_owned_fds,
    nonblocking_pipe,
)
from h2corn._systemd import notify_ready, notify_stopping

if TYPE_CHECKING:
    from collections.abc import (
        Awaitable,
        Callable,
        Coroutine,
        Generator,
        Iterable,
        Sequence,
    )

    from h2corn._lib import _PreparedConfig
    from h2corn.types import Application, ApplicationFactory


_ENV_KEY_PATTERN = re.compile(r'[A-Za-z_][A-Za-z0-9_]*\Z')


def event_loop_factory(loop: str) -> Callable[[], asyncio.AbstractEventLoop]:
    """Return a worker-loop constructor that registers its loop as current."""
    import importlib
    import importlib.util

    new_event_loop: Callable[[], asyncio.AbstractEventLoop]
    if loop == 'uvloop':
        if sys.platform == 'win32':
            raise NotImplementedError("loop='uvloop' is not supported on Windows")
        if importlib.util.find_spec('uvloop') is None:
            raise ModuleNotFoundError(
                "loop='uvloop' requires the uvloop package — install the "
                "'h2corn[uvloop]' extra",
                name='uvloop',
            )
        new_event_loop = cast(
            'Callable[[], asyncio.AbstractEventLoop]',
            importlib.import_module('uvloop').new_event_loop,
        )
    elif (
        sys.platform == 'win32'
        or loop == 'asyncio'
        or importlib.util.find_spec('uvloop') is None
    ):
        new_event_loop = asyncio.new_event_loop
    else:
        new_event_loop = cast(
            'Callable[[], asyncio.AbstractEventLoop]',
            importlib.import_module('uvloop').new_event_loop,
        )

    def create_current_event_loop() -> asyncio.AbstractEventLoop:
        event_loop = new_event_loop()
        asyncio.set_event_loop(event_loop)
        return event_loop

    return create_current_event_loop


def _run_loop_thread(  # pyright: ignore[reportUnusedFunction] - Called by Rust.
    run: Callable[[asyncio.AbstractEventLoop], None],
    loop_factory: Callable[[], asyncio.AbstractEventLoop],
) -> None:
    # Keep a Python frame alive while native loop setup and teardown call
    # debug traceback capture on a freshly attached thread.
    def create_current_loop() -> asyncio.AbstractEventLoop:
        loop = loop_factory()
        asyncio.set_event_loop(loop)
        return loop

    try:
        with asyncio.Runner(loop_factory=create_current_loop) as runner:
            run(runner.get_loop())
    finally:
        asyncio.set_event_loop(None)


@contextmanager
def event_loop_runner(loop: str) -> Generator[asyncio.Runner, None, None]:
    """Run on a new current loop and leave no current loop behind.

    This matches `asyncio.run`, which also clears the current loop on exit.
    Reading the previous loop first would call `asyncio.get_event_loop()`,
    which on Python 3.12 and 3.13 creates and leaks a loop in a fresh process.
    """
    try:
        with asyncio.Runner(loop_factory=event_loop_factory(loop)) as runner:
            yield runner
    finally:
        asyncio.set_event_loop(None)


@dataclass(frozen=True, slots=True)
class ProcessIdentity:
    uid: int | None = None
    gid: int | None = None
    username: str | None = None


@dataclass(frozen=True, slots=True)
class TlsMaterial:
    """
    PEM bytes for the configured TLS identity.

    A private key is normally readable only by the user the server starts
    as, so it is a privileged resource in exactly the way a port below 1024
    is: read it while the process can, and carry the bytes across the
    `setuid` that follows.
    """

    certificate: bytes
    private_key: bytes
    client_ca: bytes | None


def _read_pem(path: Path, option: str) -> bytes:
    try:
        return Path(path).read_bytes()
    except OSError as exc:
        exc.strerror = (
            f'{option_name(option)} must name a readable PEM file: {exc.strerror}'
        )
        raise
    except ValueError as exc:
        raise ValueError(
            f'{option_name(option)} must name a readable PEM file: {exc}'
        ) from exc


def load_tls_material(config: Config) -> TlsMaterial | None:
    """Read the configured TLS files, or return `None` when TLS is off."""
    if config.certfile is None:
        return None
    # Config validation pairs certfile with keyfile, and cafile with
    # client_cert_mode, so only the presence of a certificate is checked here.
    assert config.keyfile is not None
    return TlsMaterial(
        certificate=_read_pem(config.certfile, 'certfile'),
        private_key=_read_pem(config.keyfile, 'keyfile'),
        client_ca=None if config.cafile is None else _read_pem(config.cafile, 'cafile'),
    )


@contextmanager
def _pidfile(config: Config):
    """Open the pidfile and yield its descriptor (or `None` when unset).

    The open fd is part of the supervisor's child-discard set: workers must
    not inherit a write handle on the live pidfile.
    """
    path = config.pidfile
    if path is None:
        yield None
        return

    pid_text = f'{os.getpid()}\n'.encode()

    fd = os.open(
        path,
        (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_EXCL
            | getattr(os, 'O_CLOEXEC', 0)
            | getattr(os, 'O_NOFOLLOW', 0)
        ),
        0o644,
    )

    try:
        _ = os.write(fd, pid_text)
        yield fd
    finally:
        try:
            is_ours = os.path.samestat(os.fstat(fd), os.lstat(path))
        except OSError:
            is_ours = False
        os.close(fd)
        if is_ours:
            try:
                path.unlink()
            except OSError as exc:
                # Most often a server that dropped privileges into a
                # directory it may no longer write. Saying so beats leaving
                # an operator to find a stale pidfile and wonder.
                warnings.warn(
                    f'could not remove the pidfile {path}: {exc.strerror}',
                    stacklevel=2,
                )


@contextmanager
def _process_umask(config: Config):
    if config.umask is None:
        yield
        return

    previous = os.umask(config.umask)
    try:
        yield
    finally:
        os.umask(previous)


def resolve_process_identity(config: Config) -> ProcessIdentity:
    if sys.platform == 'win32':
        if config.user is None and config.group is None:
            return ProcessIdentity()
        raise NotImplementedError(
            f'{option_name("user")} and {option_name("group")} are supported only on Unix'
        )

    import grp
    import pwd

    uid = gid = None
    username = None
    primary_gid = None
    user = config.user
    group = config.group

    if isinstance(user, int):
        uid = user
        try:
            passwd = pwd.getpwuid(uid)
        except KeyError:
            passwd = None
        if passwd is not None:
            username = passwd.pw_name
            primary_gid = passwd.pw_gid
    elif isinstance(user, str):
        try:
            passwd = pwd.getpwnam(user)
        except KeyError as exc:
            raise ValueError(
                f'unknown {option_name("user")}: {user!r}; expected a known user name or numeric UID'
            ) from exc
        uid = passwd.pw_uid
        username = passwd.pw_name
        primary_gid = passwd.pw_gid

    if isinstance(group, int):
        gid = group
    elif isinstance(group, str):
        try:
            gid = grp.getgrnam(group).gr_gid
        except KeyError as exc:
            raise ValueError(
                f'unknown {option_name("group")}: {group!r}; expected a known group name or numeric GID'
            ) from exc
    elif primary_gid is not None:
        gid = primary_gid

    if config.user is not None and uid is not None and gid is None:
        raise ValueError(
            f'{option_name("group")} is required when {option_name("user")} does not resolve to a primary group'
        )

    return ProcessIdentity(uid=uid, gid=gid, username=username)


def drop_process_privileges(identity: ProcessIdentity) -> None:
    if identity.uid is None and identity.gid is None:
        return
    if sys.platform == 'win32':
        raise NotImplementedError('process identities require POSIX')
    else:
        if (
            identity.uid is not None
            and identity.username is not None
            and os.geteuid() == 0
        ):
            os.initgroups(
                identity.username,
                os.getegid() if identity.gid is None else identity.gid,
            )
        elif (
            identity.gid is not None and hasattr(os, 'setgroups') and os.geteuid() == 0
        ):
            os.setgroups([identity.gid])

        if identity.gid is not None and os.getegid() != identity.gid:
            os.setgid(identity.gid)
        if identity.uid is not None and os.geteuid() != identity.uid:
            os.setuid(identity.uid)


def _resolve_on_owning_loop(
    waiter: asyncio.Future[None],
    error: BaseException | None,
) -> None:
    def settle() -> None:
        if waiter.done():
            return
        if error is None:
            waiter.set_result(None)
        else:
            waiter.set_exception(error)

    loop = waiter.get_loop()
    if loop.is_closed():
        return
    try:
        loop.call_soon_threadsafe(settle)
    except RuntimeError:
        # The loop closed between the check and the call, which means the
        # task waiting on it is gone too. There is no one left to tell.
        pass


class _Readiness(StrEnum):
    """Whether this server is accepting connections, and if not, why not.

    The four states are what `wait_started()` has to distinguish: a server
    that has not begun, one on its way up, one accepting, and one on its way
    down. A server both serving and shutting down is not representable.
    """

    IDLE = 'idle'
    STARTING = 'starting'
    SERVING = 'serving'
    STOPPING = 'stopping'


class _ShutdownKind(StrEnum):
    STOP = 'stop'
    RESTART = 'restart'


@dataclass(slots=True)
class _ServeGeneration:
    """One exclusive serve lifecycle.

    The generation remains the sole owner of listeners, native drain, primary
    lifespan, secondary lifespans and the reuse guard until every one has
    actually released. A public return or timeout is not ownership release:
    `returned` may settle at the graceful deadline while `released` still
    owns the application.
    """

    loop: asyncio.AbstractEventLoop
    shutdown: asyncio.Future[_ShutdownKind]
    returned: asyncio.Future[None]
    released: asyncio.Task[None]
    closed_waiters: set[asyncio.Future[None]] = field(
        default_factory=set[asyncio.Future[None]]
    )
    quiesce_write_fd: int | None = None
    first_error: BaseException | None = None


class Server:
    """In-process, single-worker ASGI server.

    Embed `h2corn` inside an existing event loop (for example, a test harness
    or custom process manager). For standalone deployments, prefer
    [`serve`][h2corn.serve], which runs the multi-worker supervisor.

    `workers` must be 1. Supervisor-only options (`max_requests`,
    `max_requests_jitter`, `timeout_worker_healthcheck`) are ignored with a
    warning.

    Args:
        app: An ASGI 3 application callable, or a synchronous zero-argument
            constructor when `factory=True`.
        config: Server configuration; defaults to `Config()`.
        factory: Call `app` with no arguments to create an application for each
            request loop each time the server starts. Without this flag,
            request loops share the same application object.

    Raises:
        TypeError: If `config` is neither `None` nor a [`Config`][h2corn.Config]
            instance.

    Examples:
        With `asyncio`, `Config`, and your ASGI application `app` already
        available, run this fragment inside a coroutine. For a complete
        example, see [Embedding](../guide/embedding.md#inside-an-asyncio-app).

        ```python
        server = Server(app, Config(bind=('127.0.0.1:0',)))
        serving = asyncio.create_task(server.serve())
        await server.wait_started()
        print(server.addresses)
        server.shutdown()
        await serving
        ```
    """

    app: Application | ApplicationFactory
    config: Config
    factory: bool

    @overload
    def __init__(
        self,
        app: Application,
        config: Config | None = None,
        *,
        factory: Literal[False] = False,
    ) -> None: ...

    @overload
    def __init__(
        self,
        app: ApplicationFactory,
        config: Config | None = None,
        *,
        factory: Literal[True],
    ) -> None: ...

    @overload
    def __init__(
        self,
        app: Application | ApplicationFactory,
        config: Config | None = None,
        *,
        factory: bool,
    ) -> None: ...

    def __init__(
        self,
        app: Application | ApplicationFactory,
        config: Config | None = None,
        *,
        factory: bool = False,
    ) -> None:
        if config is None:
            config = Config()
        elif not isinstance(config, Config):  # pyright: ignore[reportUnnecessaryIsInstance] - Runtime guard for untyped callers.
            raise TypeError(
                f'config must be a Config or None, got {type(config).__name__}'
            )
        self.app = app
        self.factory = factory
        self.config = config
        self._state_lock = threading.Lock()
        self._generation: _ServeGeneration | None = None
        self._addresses: tuple[str, ...] = ()
        self._readiness = _Readiness.IDLE
        self._started_waiters: list[asyncio.Future[None]] = []

    def _fail_started(self, error: BaseException) -> None:
        """Fail current readiness waiters without retaining a generation's error.

        Readiness is a fact about the process, not about one event loop: a
        `Server` may be driven from another thread's loop entirely, so each
        waiter is resolved on the loop it is waiting in.

        Someone who starts waiting after a failure asks about the next lifecycle
        rather than inheriting an answer to a question they did not ask.
        """
        with self._state_lock:
            if self._readiness is _Readiness.IDLE:
                return
            self._readiness = _Readiness.IDLE
            waiters = self._started_waiters
            self._started_waiters = []
        for waiter in waiters:
            _resolve_on_owning_loop(waiter, error)

    def _forget_started_waiter(self, waiter: asyncio.Future[None]) -> None:
        with self._state_lock:
            if waiter in self._started_waiters:
                self._started_waiters.remove(waiter)

    async def wait_started(self) -> None:
        """Wait until listeners are bound, lifespan startup has finished, and the server is accepting connections.

        Returns immediately if the server is already ready. A startup failure
        reaches calls already waiting. Once the failed start has cleaned up,
        new calls wait for the next start. You can wait from another thread's
        event loop.

        Raises:
            RuntimeError: If the server is already shutting down, or if
                lifespan startup fails.
            BaseException: Any error raised while binding listeners, preparing
                TLS, or running lifespan startup.

        Examples:
            Inside a coroutine with an existing `server` and `asyncio` imported:

            ```python
            serving = asyncio.create_task(server.serve())
            await server.wait_started()
            ```
        """
        loop = asyncio.get_running_loop()
        with self._state_lock:
            if self._readiness is _Readiness.SERVING:
                return
            if self._readiness is _Readiness.STOPPING:
                # Do not queue waiters for a future lifecycle while stopping.
                raise RuntimeError('the server is shutting down')
            waiter = loop.create_future()
            self._started_waiters.append(waiter)
        # This waiter belongs to this call alone, so cancelling it affects
        # nobody else — and awaiting it directly is what lets a caller who
        # gives up take its future off the list on the way out.
        waiter.add_done_callback(self._forget_started_waiter)
        await waiter

    def wait_closed(self) -> Coroutine[None, None, None]:
        """Wait for the current serve generation to release its resources.

        Returns immediately when idle. May be awaited on another event loop.
        Cancelling the wait does not stop cleanup; errors belong to `serve()`.
        """
        with self._state_lock:
            generation = self._generation
        return self._wait_released(generation)

    async def _wait_released(self, generation: _ServeGeneration | None) -> None:
        loop = asyncio.get_running_loop()
        with self._state_lock:
            if generation is None or self._generation is not generation:
                return
            waiter = loop.create_future()
            generation.closed_waiters.add(waiter)
        try:
            await waiter
        finally:
            with self._state_lock:
                generation.closed_waiters.discard(waiter)

    @property
    def is_draining(self) -> bool:
        """
        Whether a previous `serve()` is still draining and releasing application resources.

        A startup error or shutdown timeout can end `serve()` before cleanup
        finishes. Await [`wait_closed()`][h2corn.Server.wait_closed] before calling
        `serve()` again. Lifespan shutdown waits for outstanding requests.
        """
        with self._state_lock:
            generation = self._generation
            if generation is None:
                return False
            return generation.returned.done() and not generation.released.done()

    @property
    def addresses(self) -> tuple[str, ...]:
        """Resolved listener addresses in `Config.bind` string form.

        Empty until [`serve()`][h2corn.Server.serve] has bound the listeners.
        Carries the kernel-assigned port when bound to port `0`.

        Examples:
            Inside a coroutine with an existing `server` and `asyncio` imported:

            ```python
            serving = asyncio.create_task(server.serve())
            await server.wait_started()
            print(server.addresses)
            server.shutdown()
            await serving
            ```
        """
        with self._state_lock:
            return self._addresses

    def shutdown(self) -> None:
        """
        Initiate a graceful shutdown of an in-flight `serve()` call.

        Safe to call from any thread or coroutine. Calling it while idle
        has no effect on the next `serve()` call. Native acceptance stops
        immediately and cooperative tasks receive up to
        `Config.timeout_graceful_shutdown` seconds to finish. Arbitrary
        synchronous Python code cannot be preempted in-process; use supervised
        workers when a hard kill bound is required.
        """
        self._request_shutdown(_ShutdownKind.STOP)

    def _request_restart(self) -> None:
        """Ask a supervisor-owned worker to finish this generation for restart."""
        self._request_shutdown(_ShutdownKind.RESTART)

    def _request_shutdown(
        self, kind: _ShutdownKind, *, lifespan_error: RuntimeError | None = None
    ) -> _Readiness | None:
        """Request stop or restart on the active generation, if any.

        The generation is published before binding and lifespan startup, so an
        immediate request is retained rather than dropped on the floor. Return
        the state this request stopped, or None if it was ignored.
        """
        with self._state_lock:
            generation = self._generation
            # After failure the old generation may still own cleanup, but
            # readiness waiters already belong to the next serve() call.
            previous = self._readiness
            if generation is None:
                return None
            if lifespan_error is not None:
                if generation.first_error is not None or previous is _Readiness.IDLE:
                    # A peer already failed. Its error owns both public waits;
                    # the watcher consumed this task's result, so report it here.
                    generation.loop.call_soon_threadsafe(
                        generation.loop.call_exception_handler,
                        {
                            'message': 'additional lifespan failure',
                            'exception': lifespan_error,
                        },
                    )
                    return None
                if previous is _Readiness.STARTING:
                    # startup.complete commits one loop's resources. Only the
                    # native ready callback commits the worker to service.
                    failure = LifespanStartupError(*lifespan_error.args)
                    failure.__cause__ = lifespan_error.__cause__
                    lifespan_error = failure
                generation.first_error = lifespan_error
            if previous is _Readiness.IDLE:
                return None
            self._readiness = _Readiness.STOPPING
            startup_error = generation.first_error
            waiters = self._started_waiters
            self._started_waiters = []
            future = generation.shutdown
            loop = generation.loop
            quiesce_write_fd = generation.quiesce_write_fd
            generation.quiesce_write_fd = None

            def _resolve() -> None:
                if not future.done():
                    future.set_result(kind)

            # `_clear_generation()` takes this lock before its owning
            # lifecycle can be forgotten and its loop closed. Publishing while
            # the generation is still locked makes a snapshot of that loop
            # and a closed loop mutually exclusive.
            loop.call_soon_threadsafe(_resolve)

        if quiesce_write_fd is not None:
            try:
                os.write(
                    quiesce_write_fd,
                    b'R' if kind is _ShutdownKind.RESTART else b'S',
                )
            except OSError:
                # Closing the writer becomes a fail-closed native stop.
                pass
            finally:
                os.close(quiesce_write_fd)

        for waiter in waiters:
            _resolve_on_owning_loop(
                waiter,
                startup_error
                if startup_error is not None
                else RuntimeError('the server is shutting down'),
            )
        # A supervisor-internal RESTART must not signal unit shutdown.
        if kind is _ShutdownKind.STOP:
            notify_stopping()
        return previous

    def _finish_returned(
        self,
        generation: _ServeGeneration,
        error: BaseException | None,
    ) -> None:
        """Settle the public caller boundary for one generation once."""
        if generation.returned.done():
            return
        # A lifespan failure initiates the drain; even an over-budget drain
        # must report that original failure, not replace it with a timeout.
        with self._state_lock:
            if generation.first_error is None:
                generation.first_error = error
            error = generation.first_error
        if error is None:
            generation.returned.set_result(None)
        else:
            generation.returned.set_exception(error)

    def _clear_generation(
        self, generation: _ServeGeneration, task: asyncio.Task[None]
    ) -> None:
        """Drop the reuse guard only after this generation has fully released."""
        with self._state_lock:
            if self._generation is generation:
                self._generation = None
            waiters = tuple(generation.closed_waiters)
            generation.closed_waiters.clear()
        for waiter in waiters:
            _resolve_on_owning_loop(waiter, None)
        # A lifespan may fail after a public return but before release. Never
        # report the same failure twice.
        cleanup_error = None if task.cancelled() else task.exception()
        if cleanup_error is generation.first_error:
            cleanup_error = None
        for error in (generation.first_error, cleanup_error):
            if error is not None and error is not generation.returned.exception():
                generation.loop.call_exception_handler({
                    'message': 'server cleanup failed',
                    'exception': error,
                    'future': task,
                })

    async def _await_generation(self, generation: _ServeGeneration) -> None:
        """Wait on the public boundary, absorbing cancellation into shutdown."""
        cancellation: asyncio.CancelledError | None = None
        while True:
            try:
                await asyncio.shield(generation.returned)
                break
            except asyncio.CancelledError as exc:
                if generation.returned.done():
                    break
                if cancellation is None:
                    cancellation = exc
                    self._request_shutdown(_ShutdownKind.STOP)
                continue
            except BaseException:
                if cancellation is not None:
                    raise cancellation from None
                raise
        if cancellation is not None:
            raise cancellation
        await generation.returned

    def _claim_generation(
        self,
        body: Callable[[_ServeGeneration], Awaitable[None]],
    ) -> _ServeGeneration:
        """Publish a generation before any binding or lifespan work begins."""
        loop = asyncio.get_running_loop()
        with self._state_lock:
            existing = self._generation
            if existing is not None:
                if existing.returned.done() and not existing.released.done():
                    raise RuntimeError(
                        'this Server is still releasing a previous serve() call'
                    )
                raise RuntimeError('this Server already has an active serve() call')

            shutdown = loop.create_future()
            returned = loop.create_future()
            published: asyncio.Future[_ServeGeneration] = loop.create_future()

            async def _lifecycle() -> None:
                generation = await published
                error: BaseException | None = None
                try:
                    await body(generation)
                except BaseException as exc:
                    error = exc
                    raise
                finally:
                    self._finish_returned(generation, error)
                    self._fail_started(
                        RuntimeError('the server stopped before it started serving')
                        if error is None
                        else error,
                    )

            released = loop.create_task(_lifecycle())
            generation = _ServeGeneration(
                loop=loop,
                shutdown=shutdown,
                returned=returned,
                released=released,
            )
            released.add_done_callback(
                lambda task: self._clear_generation(generation, task)
            )
            self._generation = generation
            # Publication is one transaction: a cross-thread shutdown must
            # observe STARTING with the generation it is stopping, never a
            # later write that resurrects readiness after STOPPING.
            self._readiness = _Readiness.STARTING
            published.set_result(generation)
        return generation

    async def serve(self) -> None:
        """Run the server until [`shutdown()`][h2corn.Server.shutdown] or task cancellation.

        Binds listeners, runs lifespan startup, serves requests, drains
        in-flight work, and then runs lifespan shutdown. Call again only once
        the previous call has returned and [`wait_closed()`][h2corn.Server.wait_closed]
        has completed. Concurrent calls raise `RuntimeError`.

        Cancelling the `serve()` task triggers the same bounded graceful drain
        as `shutdown()` and re-raises `CancelledError` once the drain settles
        or times out. If a cancellation-resistant request outlives the drain
        budget, `serve()` raises `RuntimeError` while
        [`is_draining`][h2corn.Server.is_draining] stays true until cleanup and
        lifespan shutdown finish. Blocking synchronous Python code cannot be
        preempted in-process; use [`serve`][h2corn.serve] when a hard kill
        bound is required. Startup/serving errors take precedence over rollback
        errors; deferred cleanup failures go to the loop's exception handler.

        Raises:
            NotImplementedError: If `Config.workers` is not 1, or an enabled
                option (`unix:` listeners, `user`/`group`) is unsupported on
                this platform.
            ValueError: If `Config.pidfile` is combined with `user`/`group`,
                TLS PEM material or native configuration is invalid, or a user
                or group cannot be resolved.
            OSError: If reading TLS files, creating the pidfile, or binding a
                listener socket fails.
            RuntimeError: If this `Server` already has an active or draining
                `serve()` call, lifespan fails or times out,
                or requests outlive the graceful shutdown budget.
        """
        generation = self._claim_generation(self._serve_embedded)
        await self._await_generation(generation)

    async def _serve_worker_fds(
        self,
        fds: Iterable[int],
        *,
        retire_trigger: Callable[[], None] | None = None,
        ready_trigger: Callable[[], None] | None = None,
        drain_complete_trigger: Callable[[], None] | None = None,
        lifespan_failure_trigger: Callable[[RuntimeError], None] | None = None,
        quiesce_fd: int | None = None,
        prepared_config: _PreparedConfig,
        worker_max_requests: int | None = None,
    ) -> None:
        """Run one worker lifecycle from already-owned listener fds.

        Supervisor workers hand inherited listeners and control triggers here
        instead of rebinding. Ownership of `fds` transfers unconditionally.
        `lifespan_failure_trigger` runs on the first request loop to report a
        failure while serving, which may be a secondary thread.
        """
        listeners = lease_owned_fds(fds, quiesce_fd=quiesce_fd)
        released = False

        def _release_owned() -> BaseException | None:
            nonlocal released
            if released:
                return None
            released = True
            cleanup_error: BaseException | None = None
            for listener in reversed(listeners):
                try:
                    listener.release()
                except BaseException as exc:
                    if cleanup_error is None:
                        cleanup_error = exc
            if quiesce_fd is not None:
                try:
                    os.close(quiesce_fd)
                except BaseException as exc:
                    if cleanup_error is None:
                        cleanup_error = exc
            if cleanup_error is not None:
                return cleanup_error
            return None

        async def _body(generation: _ServeGeneration) -> None:
            try:
                await self._serve_with_primary_lifespan(
                    generation,
                    listeners,
                    retire_trigger=retire_trigger,
                    ready_trigger=ready_trigger,
                    drain_complete_trigger=drain_complete_trigger,
                    lifespan_failure_trigger=lifespan_failure_trigger,
                    quiesce_fd=quiesce_fd,
                    release_pre_native_listeners=_release_owned,
                    prepared_config=prepared_config,
                    worker_max_requests=worker_max_requests,
                )
            except BaseException:
                _release_owned()
                raise
            else:
                cleanup_error = _release_owned()
                if cleanup_error is not None:
                    raise cleanup_error

        try:
            generation = self._claim_generation(_body)
        except BaseException:
            _release_owned()
            raise
        try:
            await self._await_generation(generation)
        finally:
            # This call ends the worker process. Let the generation finish
            # releasing inside the running loop: returning first would leave
            # `asyncio.Runner` to cancel that cleanup mid-flight and report its
            # error a second time during shutdown. A cleanup error distinct from
            # the returned one is reported by `_clear_generation`.
            await asyncio.wait({generation.released})

    def _warn_about_supervisor_only_settings(self) -> None:
        """Name the settings this entry point cannot act on.

        These are honoured for a worker the supervisor drives (it owns the
        process model they describe), so the warning belongs to `serve()`,
        which is the entry point that has no supervisor behind it.
        """
        defaults = {option.name: option.default for option in config_options()}
        ignored = [
            name
            for name in (
                'max_requests',
                'max_requests_jitter',
                'timeout_worker_healthcheck',
            )
            if getattr(self.config, name) != defaults[name]
        ]
        if ignored:
            names = ', '.join(ignored)
            verb = 'describes' if len(ignored) == 1 else 'describe'
            warnings.warn(
                f'{names} {verb} when a supervisor replaces a worker, and '
                'nothing supervises Server.serve(): it will run until you '
                'shut it down. Use h2corn.serve() to get that.',
                stacklevel=3,
            )

    async def _serve_embedded(self, generation: _ServeGeneration) -> None:
        """Bind listeners and run one embedded lifecycle for `serve()`."""
        if self.config.pidfile is not None and (
            self.config.user is not None or self.config.group is not None
        ):
            raise ValueError(
                'Server.serve() cannot combine pidfile with user or group; '
                'use h2corn.serve() so the privileged supervisor owns the pidfile'
            )
        if self.config.workers != 1:
            raise NotImplementedError(
                'Server.serve() is the in-process API and only supports workers=1'
            )
        self._warn_about_supervisor_only_settings()
        identity = resolve_process_identity(self.config)
        # Everything that needs the starting user's privileges is acquired
        # before `drop_process_privileges` below: the listening sockets and
        # the TLS key, which is routinely root-owned and mode 0600.
        # Read PEM → prepare acceptor → banner, all before the drop so workers
        # never reopen certificate paths.
        from h2corn._lib import emit_banner, prepare_config

        tls_material = load_tls_material(self.config)
        prepared_config = prepare_config(self.config, tls_material)
        with (
            _process_umask(self.config),
            bound_sockets(
                self.config,
                socket_owner=(identity.uid, identity.gid),
            ) as leases,
        ):
            with self._state_lock:
                self._addresses = bound_addresses(
                    tuple(lease.socket for lease in leases if lease.socket is not None)
                )
            try:
                # The pidfile is written before the drop for the same reason
                # the listeners are bound before it: its directory is often
                # writable only by the starting user.
                with _pidfile(self.config):
                    emit_banner(
                        self.addresses,
                        prepared_config,
                    )
                    drop_process_privileges(identity)
                    await self._serve_with_primary_lifespan(
                        generation,
                        leases,
                        prepared_config=prepared_config,
                    )
            finally:
                with self._state_lock:
                    self._addresses = ()

    async def _serve_with_primary_lifespan(
        self,
        generation: _ServeGeneration,
        listeners: Sequence[ListenerLease],
        *,
        retire_trigger: Callable[[], None] | None = None,
        ready_trigger: Callable[[], None] | None = None,
        drain_complete_trigger: Callable[[], None] | None = None,
        lifespan_failure_trigger: Callable[[RuntimeError], None] | None = None,
        quiesce_fd: int | None = None,
        release_pre_native_listeners: Callable[[], BaseException | None] | None = None,
        prepared_config: _PreparedConfig,
        worker_max_requests: int | None = None,
    ) -> None:
        """Run primary lifespan around the native server for one generation."""
        mode = self.config.lifespan
        startup_timeout = self.config.timeout_lifespan_startup
        shutdown_timeout = self.config.timeout_lifespan_shutdown
        if release_pre_native_listeners is None:

            def _release_bound_listeners() -> BaseException | None:
                # Lifespan is the last fallible step before native ownership. A
                # public startup error must not leave the bound descriptors (or a
                # created Unix path) live while retained lifespan cleanup runs.
                cleanup_error: BaseException | None = None
                for listener in reversed(listeners):
                    try:
                        listener.release()
                    except BaseException as exc:
                        if cleanup_error is None:
                            cleanup_error = exc
                with self._state_lock:
                    self._addresses = ()
                return cleanup_error

            release_pre_native_listeners = _release_bound_listeners

        def publish_shutdown_error(error: BaseException) -> None:
            # Secondary lifespans run on their own Python threads.
            generation.loop.call_soon_threadsafe(
                self._finish_returned, generation, error
            )

        def stop_on_failure(
            error: RuntimeError, wake_native: Callable[[], None] | None = None
        ) -> None:
            # A secondary loop can be the first to observe the crash. Stop
            # native acceptance without waiting for the primary loop to run.
            try:
                previous = self._request_shutdown(
                    _ShutdownKind.STOP, lifespan_error=error
                )
            finally:
                if wake_native is not None:
                    wake_native()
            if previous is _Readiness.SERVING and lifespan_failure_trigger is not None:
                lifespan_failure_trigger(error)

        lifespan = PreparedApplication(
            self.app, self.factory, mode, publish_shutdown_error, stop_on_failure
        )
        try:
            await self._run_primary_startup(
                generation,
                lifespan,
                mode,
                startup_timeout,
                release_pre_native_listeners,
            )
            # The lifespan may have failed while its startup waiter settled.
            if generation.first_error is not None:
                raise generation.first_error
        except _StartupAborted as exc:
            # Shutdown was requested before startup finished; the public
            # boundary settles without error and cancellation is re-raised
            # by the caller if that is how stop was asked for.
            if exc.cleanup_error is not None:
                raise exc.cleanup_error from None
            return
        except BaseException as exc:
            # Startup is the primary failure; cleanup must not replace it.
            release_pre_native_listeners()
            self._fail_started(exc)
            await self._retain_until_lifespan_settles(
                generation, lifespan, startup_timeout, exc
            )
            raise

        try:
            await self._native_serve(
                generation,
                listeners,
                prepared_application=lifespan,
                retire_trigger=retire_trigger,
                ready_trigger=ready_trigger,
                quiesce_fd=quiesce_fd,
                prepared_config=prepared_config,
                worker_max_requests=worker_max_requests,
            )
        except BaseException as exc:
            release_pre_native_listeners()
            self._fail_started(exc)
            self._finish_returned(generation, exc)
            raise
        finally:
            # Native serving has released both requests and secondary loops.
            # Secondary shutdown shares the supervisor's request and cleanup
            # budget; only primary shutdown gets a fresh deadline.
            if drain_complete_trigger is not None:
                drain_complete_trigger()
            await lifespan.stop(shutdown_timeout)

    async def _run_primary_startup(
        self,
        generation: _ServeGeneration,
        lifespan: PreparedApplication,
        mode: str,
        startup_timeout: float | None,
        release_pre_native_listeners: Callable[[], BaseException | None],
    ) -> None:
        """Run primary lifespan startup, aborting if shutdown is requested first."""
        startup = asyncio.ensure_future(
            await_with_timeout(
                lifespan.startup(required=mode == 'on'),
                startup_timeout,
                startup_timeout_message(startup_timeout or 0),
                LifespanStartupError,
            )
        )

        async def _wait_shutdown() -> None:
            # Shield so cancelling this waiter cannot cancel the generation's
            # shutdown future (asyncio cancels a Future when its last waiter
            # is cancelled).
            await asyncio.shield(generation.shutdown)

        stop = asyncio.create_task(_wait_shutdown())
        try:
            done, _pending = await asyncio.wait(
                {startup, stop},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if startup in done:
                await startup
                return
            # Shutdown won the race: abandon startup so a cooperative app
            # observes cancellation, and retain ownership if it does not.
            try:
                cleanup_error = release_pre_native_listeners()
            except BaseException as exc:
                cleanup_error = exc
            if cleanup_error is None:
                self._finish_returned(generation, None)
            startup.cancel()
            try:
                await startup
            except (Exception, asyncio.CancelledError):
                pass
            settled = await lifespan.discard_task(startup_timeout)
            if not settled:
                await lifespan.wait_retained_task()
            if cleanup_error is not None:
                self._finish_returned(generation, cleanup_error)
            raise _StartupAborted(cleanup_error)
        finally:
            if not stop.done():
                stop.cancel()
                try:
                    await stop
                except (Exception, asyncio.CancelledError):
                    pass
            if not startup.done():
                startup.cancel()
                try:
                    await startup
                except (Exception, asyncio.CancelledError):
                    pass

    async def _retain_until_lifespan_settles(
        self,
        generation: _ServeGeneration,
        lifespan: PreparedApplication,
        timeout: float | None,
        error: BaseException,
    ) -> None:
        """Publish the public error, then wait out a cancellation-resistant task."""
        self._finish_returned(generation, error)
        settled = await lifespan.discard_task(timeout)
        if not settled:
            await lifespan.wait_retained_task()

    async def _native_serve(
        self,
        generation: _ServeGeneration,
        listeners: Sequence[ListenerLease],
        *,
        prepared_application: PreparedApplication,
        retire_trigger: Callable[[], None] | None,
        ready_trigger: Callable[[], None] | None,
        quiesce_fd: int | None,
        prepared_config: _PreparedConfig,
        worker_max_requests: int | None = None,
    ) -> None:
        """Drive one native serve lifecycle owned by `generation`."""
        from h2corn._lib import serve_fds

        internal_quiesce_write_fd: int | None = None
        if quiesce_fd is None and sys.platform != 'win32':
            quiesce_fd, internal_quiesce_write_fd = nonblocking_pipe()
        with self._state_lock:
            if self._generation is not generation:
                if internal_quiesce_write_fd is not None:
                    assert quiesce_fd is not None
                    os.close(quiesce_fd)
                    os.close(internal_quiesce_write_fd)
                raise RuntimeError('this Server already has an active serve() call')
            generation.quiesce_write_fd = internal_quiesce_write_fd

        def _mark_started(error: BaseException | None = None) -> None:
            # Readiness is SERVING only after lifespan startup (already done
            # when this runs) and native acceptance.
            if error is not None:
                # Claim the cause before releasing listeners. A peer can
                # still crash on another loop during startup rollback.
                with self._state_lock:
                    if generation.first_error is None:
                        generation.first_error = error
                    error = generation.first_error
                try:
                    for listener in reversed(listeners):
                        listener.release()
                finally:
                    with self._state_lock:
                        self._addresses = ()
                    self._fail_started(error)
                    self._finish_returned(generation, error)
                return
            with self._state_lock:
                if (
                    self._generation is not generation
                    or self._readiness is not _Readiness.STARTING
                    or generation.shutdown.done()
                ):
                    return
                self._readiness = _Readiness.SERVING
                waiters = self._started_waiters
                self._started_waiters = []
            notify_ready()
            for waiter in waiters:
                _resolve_on_owning_loop(waiter, None)
            if ready_trigger is not None:
                ready_trigger()

        if generation.shutdown.done():
            # A request published before native construction still stops
            # acceptance immediately once the native side exists.
            self._request_shutdown(generation.shutdown.result())

        async def _await_shutdown() -> str:
            # Shield: cancel_task(shutdown_task) must not cancel the
            # generation future that _request_shutdown publishes into.
            kind = await asyncio.shield(generation.shutdown)
            return kind.value

        shutdown_task = asyncio.create_task(_await_shutdown())
        # The drain's budget is an instant, not a task: it starts when shutdown
        # is requested, and whether it has passed is a question for the clock.
        drain_expires_at: float | None = None
        requests_drained = False

        def mark_requests_drained(error: BaseException | None) -> None:
            nonlocal requests_drained
            requests_drained = True
            # A crash while peers are starting can stop native startup
            # without a ready callback. Native fds are now gone; don't wait
            # for retained secondary rollback to release our listeners.
            if (
                isinstance(generation.first_error, LifespanStartupError)
                and not generation.returned.done()
            ):
                _mark_started(generation.first_error)
            elif error is not None:
                self._finish_returned(generation, error)

        try:
            # Native duplication is synchronous. Keep the leases alive while
            # it runs, then the caller may close them without affecting native.
            native_result = serve_fds(
                prepared_application,
                [listener.raw_handle() for listener in listeners],
                prepared_config,
                shutdown_task,
                retire_trigger,
                _mark_started,
                quiesce_fd,
                worker_max_requests=worker_max_requests,
                drain_trigger=mark_requests_drained,
            )
            native_serve = asyncio.ensure_future(native_result)
            while True:
                shielded = asyncio.shield(native_serve)
                try:
                    if drain_expires_at is None:
                        if generation.shutdown.done():
                            if native_serve.done():
                                await shielded
                                break
                            # The native side spends up to
                            # `timeout_graceful_shutdown` letting requests
                            # finish and only then cancels them, so cleanup
                            # gets the same budget again. A zero budget still
                            # waits for an empty drain to finish; only a
                            # positive budget can settle the public boundary
                            # early while ownership continues.
                            budget = 2 * self.config.timeout_graceful_shutdown
                            if budget <= 0:
                                await shielded
                                break
                            drain_expires_at = generation.loop.time() + budget
                            continue
                        await asyncio.wait(
                            (shielded, shutdown_task),
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    else:
                        if drain_expires_at > generation.loop.time():
                            with suppress(TimeoutError):
                                async with asyncio.timeout_at(drain_expires_at):
                                    await shielded
                        if native_serve.done() or requests_drained:
                            await asyncio.shield(native_serve)
                            break
                        # Budget spent with the native server still releasing.
                        # Public callers may leave; this generation keeps
                        # ownership until drain and lifespan shutdown finish.
                        self._finish_returned(
                            generation,
                            RuntimeError(
                                'shutdown finished with requests still running: they '
                                'ignored cancellation for longer than '
                                f'{2 * self.config.timeout_graceful_shutdown:g}s '
                                '(twice timeout_graceful_shutdown). Lifespan '
                                'shutdown will run after those requests release'
                            ),
                        )
                        await asyncio.shield(native_serve)
                        return
                    if native_serve.done():
                        await shielded
                        break
                    continue
                except asyncio.CancelledError:
                    if native_serve.cancelled():
                        # Native cancellation is a real failure, not a graceful
                        # request to absorb into shutdown.
                        await native_serve
                    # The released task is not cancelled by the public caller;
                    # keep draining under the generation's ownership.
                    if not generation.shutdown.done():
                        self._request_shutdown(_ShutdownKind.STOP)
                    continue
        finally:
            try:
                await cancel_task(shutdown_task)
            finally:
                with self._state_lock:
                    if self._generation is generation:
                        quiesce_write_fd = generation.quiesce_write_fd
                        generation.quiesce_write_fd = None
                    else:
                        quiesce_write_fd = None
                if quiesce_write_fd is not None:
                    os.close(quiesce_write_fd)
                # A caller-supplied quiesce source is borrowed by serve_fds.
                # Its owner is _serve_worker_fds (or the internal pipe branch
                # below), not this native lifecycle.
                if internal_quiesce_write_fd is not None:
                    assert quiesce_fd is not None
                    os.close(quiesce_fd)


class _StartupAborted(BaseException):
    """Internal: primary lifespan startup stopped because shutdown was requested."""

    def __init__(self, cleanup_error: BaseException | None = None) -> None:
        self.cleanup_error = cleanup_error


@overload
def serve(
    app: Application,
    config: Config | None = None,
    *,
    factory: Literal[False] = False,
) -> None: ...


@overload
def serve(
    app: ApplicationFactory,
    config: Config | None = None,
    *,
    factory: Literal[True],
) -> None: ...


@overload
def serve(
    app: Application | ApplicationFactory,
    config: Config | None = None,
    *,
    factory: bool,
) -> None: ...


def serve(
    app: Application | ApplicationFactory,
    config: Config | None = None,
    *,
    factory: bool = False,
) -> None:
    """Start the server, matching the `h2corn` CLI.

    On Unix, runs the multi-worker supervisor (even for `workers=1`) with
    inherited listeners and process signal handling (`SIGINT`/`SIGTERM`,
    `SIGHUP`, `SIGTTIN`, `SIGTTOU`; see
    [Operations](../guide/operations.md#signals)). On Windows, runs a single
    in-process worker. For in-process embedding inside an existing event loop,
    use [`Server`][h2corn.Server].

    Args:
        app: An ASGI 3 application callable, or a synchronous zero-argument
            constructor when `factory=True`.
        config: Server configuration; defaults to `Config()`.
        factory: Call `app` with no arguments to create an application for each
            request loop when a worker starts. Without this flag, request
            loops in the same worker share the application object.

    Raises:
        TypeError: If `config` is neither `None` nor a [`Config`][h2corn.Config]
            instance.
        ValueError: If TLS PEM material, native configuration, or the
            configured user/group is invalid.
        OSError: If reading TLS files, creating the pidfile, or binding a
            listener socket fails.
        NotImplementedError: If a configured option (`workers > 1`, `unix:`
            listeners, `user`/`group`, or `loop='uvloop'`) is unsupported on
            this platform.
        ModuleNotFoundError: If `config.loop == 'uvloop'` without `uvloop`
            installed.
        RuntimeError: If workers fail to start or exit repeatedly during
            supervision, or if lifespan startup/shutdown fails in-process.

    Examples:
        On POSIX, with your ASGI application `app` already defined:

        ```python
        from h2corn import Config, serve

        serve(app, Config(workers=4))
        ```
    """
    if config is None:
        config = Config()
    elif not isinstance(config, Config):  # pyright: ignore[reportUnnecessaryIsInstance] - Runtime guard for untyped callers.
        raise TypeError(f'config must be a Config or None, got {type(config).__name__}')
    if sys.platform != 'win32':
        from h2corn._supervisor import serve_with_supervisor

        with _process_umask(config), _pidfile(config) as pid_fd:
            serve_with_supervisor(app, config, pid_fd=pid_fd, factory=factory)
        return

    with event_loop_runner(config.loop) as runner:
        server = (
            Server(cast('ApplicationFactory', app), config, factory=True)
            if factory
            else Server(cast('Application', app), config)
        )
        runner.run(server.serve())


def _serve_import_target(import_settings: ImportSettings, config: Config) -> None:
    """Serve a `module:attr` target, importing it inside each worker.

    The import is deferred rather than done here and inherited through `fork`,
    so a replacement worker picks up the current code — which is what makes
    `SIGHUP` reload the application rather than restart workers around the
    module the parent imported at startup. It also stops workers sharing
    whatever the import opened.
    """
    if sys.platform != 'win32':
        from h2corn._supervisor import serve_with_supervisor

        with _process_umask(config), _pidfile(config) as pid_fd:
            serve_with_supervisor(import_settings, config, pid_fd=pid_fd)
        return

    source = import_target(import_settings)
    if import_settings.factory:
        serve(cast('ApplicationFactory', source), config, factory=True)
    else:
        serve(cast('Application', source), config)


def load_env_file(path: Path) -> None:
    """Apply an env file to this process, without overriding what is set."""
    with path.open(encoding='utf-8') as handle:
        for number, raw_line in enumerate(handle, start=1):
            line = raw_line.strip()
            if not line or line.startswith('#'):
                continue
            line = line.removeprefix('export ').lstrip()

            key, sep, value = line.partition('=')
            key = key.strip()
            if not sep or not _ENV_KEY_PATTERN.fullmatch(key):
                raise ValueError(f'invalid env file entry at {path}:{number}')

            value = value.strip()
            if value[:1] in {'"', "'"}:
                if value[-1:] != value[:1]:
                    raise ValueError(f'invalid quoted env value at {path}:{number}')
                try:
                    import ast

                    parsed = ast.literal_eval(value)
                except (SyntaxError, ValueError) as exc:
                    raise ValueError(
                        f'invalid quoted env value at {path}:{number}'
                    ) from exc
                if not isinstance(parsed, str):
                    raise ValueError(f'invalid quoted env value at {path}:{number}')
                value = parsed
            elif ' #' in value:
                value = value.split(' #', 1)[0].rstrip()

            os.environ.setdefault(key, value)


def import_target(import_settings: ImportSettings) -> Application | ApplicationFactory:
    import importlib

    target = import_settings.target
    module_name, _, attr = target.partition(':')
    if not module_name or not attr:
        raise ValueError('target must be in module:app form')

    if import_settings.env_file is not None:
        load_env_file(import_settings.env_file)

    import_dir = (
        os.getcwd()
        if import_settings.app_dir is None
        else os.fspath(import_settings.app_dir)
    )
    sys.path[:] = [entry for entry in sys.path if entry != import_dir]
    sys.path.insert(0, import_dir)

    try:
        module = importlib.import_module(module_name)
    except Exception as exc:
        raise RuntimeError(
            f'could not import module {module_name!r} from target {target!r}'
        ) from exc
    target_obj = getattr(module, attr)
    if not callable(target_obj):
        raise TypeError(f'import target {target!r} is not callable')
    return cast('Application | ApplicationFactory', target_obj)


def main() -> None:
    with exit_on_error(Event.CLI_ERROR, 'h2corn: error: {detail}'):
        run_cli(_serve_import_target)


if __name__ == '__main__':
    main()

from __future__ import annotations

import asyncio
import os
import re
import sys
import threading
import warnings
from collections.abc import Coroutine  # ruff: ignore[typing-only-standard-library-import] - Public wait_closed() annotations resolve at runtime.
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, cast, overload

from h2corn._cli import run_cli
from h2corn._config import Config, ImportSettings, config_options, option_name
from h2corn._lifespan import (
    Factory,
    LifespanStartupError,
    PreparedApplication,
    StartupStopped,
)
from h2corn._log import Event, ImportTargetError, exit_on_error
from h2corn._socket import (
    ListenerLease,
    bound_addresses,
    bound_sockets,
    close_listener_sockets,
    lease_owned_fds,
    nonblocking_pipe,
)
from h2corn._systemd import notify_ready, notify_stopping
from h2corn.types import Application, ApplicationFactory  # ruff: ignore[typing-only-first-party-import] - Public signatures support get_type_hints().

if TYPE_CHECKING:
    from collections.abc import (
        Awaitable,
        Callable,
        Generator,
        Iterable,
        Sequence,
    )
    from contextlib import AbstractContextManager

    from h2corn._lib import _PreparedConfig
    from h2corn.types import LoopImpl


_ENV_KEY_PATTERN = re.compile(r'[A-Za-z_][A-Za-z0-9_]*\Z')


def event_loop_factory(loop: LoopImpl) -> Callable[[], asyncio.AbstractEventLoop]:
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

    with _owned_runner(create_current_loop) as runner:
        run(runner.get_loop())


@contextmanager
def _owned_runner(
    create_loop: Callable[[], asyncio.AbstractEventLoop],
) -> Generator[asyncio.Runner, None, None]:
    try:
        with asyncio.Runner(loop_factory=create_loop) as runner:
            try:
                yield runner
            finally:
                # Runner closes async generators and the default executor via
                # new tasks. Application admission stops before loop teardown.
                runner.get_loop().set_task_factory(None)
    finally:
        asyncio.set_event_loop(None)


def event_loop_runner(loop: LoopImpl) -> AbstractContextManager[asyncio.Runner]:
    """Run on a new current loop and leave no current loop behind.

    This matches `asyncio.run`, which also clears the current loop on exit.
    Reading the previous loop first would call `asyncio.get_event_loop()`,
    which on Python 3.12 and 3.13 creates and leaks a loop in a fresh process.
    """
    return _owned_runner(event_loop_factory(loop))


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
def _pidfile(config: Config) -> Generator[int | None, None, None]:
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
def _process_umask(config: Config) -> Generator[None, None, None]:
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
    # Attached after claiming the generation, before `returned` can settle.
    released: asyncio.Task[None] = field(init=False, repr=False)
    closed_waiters: set[asyncio.Future[None]] = field(
        default_factory=set[asyncio.Future[None]]
    )
    quiesce_write_fd: int | None = None
    first_error: BaseException | None = None


def _server_config(config: object) -> Config:
    if config is not None and not isinstance(config, Config):
        raise TypeError(f'config must be a Config or None, got {type(config).__name__}')
    return Config() if config is None else config


def _source(
    app: Application | None, factory: ApplicationFactory | None
) -> Application | Factory:
    if (app is None) == (factory is None):
        raise TypeError('pass exactly one of app or factory')
    if factory is not None:
        if not callable(factory):
            raise TypeError(
                'factory must be callable; use run() for module:app imports'
            )
        return Factory(factory)
    if not callable(app):
        raise TypeError('app must be callable; use run() for module:app imports')
    return app


class Server:
    """In-process, single-worker ASGI server.

    Use an existing event loop, for example in tests or a custom process
    manager. For standalone deployments, prefer [`run`][h2corn.run].

    `workers` must be 1. Supervisor-only options (`max_requests`,
    `max_requests_jitter`, `timeout_worker_healthcheck`) are ignored with a
    warning.

    Args:
        app: An ASGI 3 callable shared by the request loops. Pass either
            `app` or `factory`, never both. Use [`run`][h2corn.run] for imports.
        config: Server configuration; defaults to `Config()`.
        factory: Synchronous zero-argument constructor called on each request
            loop each time the server starts, e.g. `Server(factory=create_app)`.

    Raises:
        TypeError: Unless exactly one callable is supplied, or if `config`
            is neither `None` nor a [`Config`][h2corn.Config] instance.

    Examples:
        Inside a coroutine (full example: [Embedding](../guide/embedding.md#inside-an-asyncio-app)):

        ```python
        server = Server(app, Config(bind='127.0.0.1:0'))
        serving = asyncio.create_task(server.serve())
        await server.wait_started()
        print(server.addresses)
        server.shutdown()
        await serving
        ```
    """

    config: Config

    @overload
    def __init__(self, app: Application, config: Config | None = None) -> None: ...

    @overload
    def __init__(
        self, *, factory: ApplicationFactory, config: Config | None = None
    ) -> None: ...

    def __init__(
        self,
        app: Application | None = None,
        config: Config | None = None,
        *,
        factory: ApplicationFactory | None = None,
    ) -> None:
        self._source = _source(app, factory)
        self.config = _server_config(config)
        # Shutdown publishes to the loop while holding this lock. A scheduling
        # hook can inspect the already committed state on the same thread.
        self._state_lock = threading.RLock()
        self._generation: _ServeGeneration | None = None
        self._addresses: tuple[str, ...] = ()
        self._readiness = _Readiness.IDLE
        self._started_waiters: list[asyncio.Future[None]] = []

    @property
    def app(self) -> Application | None:
        """The shared application, or `None` when a factory owns construction."""
        return None if isinstance(self._source, Factory) else self._source

    @property
    def factory(self) -> ApplicationFactory | None:
        """The per-loop constructor, or `None` for a shared application."""
        return self._source.create if isinstance(self._source, Factory) else None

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

        Returns immediately if the server is accepting connections. If startup
        fails, pending calls raise the startup error. After cleanup, new calls
        wait for the next start. You can await this from another thread's loop.

        Raises:
            RuntimeError: If the server is already shutting down, or if
                lifespan startup fails.
            BaseException: Any error raised while binding listeners, preparing
                TLS, or running lifespan startup.

        Examples:
            Inside a coroutine:

            ```python
            serving = asyncio.create_task(server.serve())
            await server.wait_started()
            ```
        """
        waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        with self._state_lock:
            if self._readiness is _Readiness.SERVING:
                return
            if self._readiness is _Readiness.STOPPING:
                # Do not queue waiters for a future lifecycle while stopping.
                raise RuntimeError('the server is shutting down')
            self._started_waiters.append(waiter)
        # This waiter belongs to this call alone, so cancelling it affects
        # nobody else — and awaiting it directly is what lets a caller who
        # gives up take its future off the list on the way out.
        waiter.add_done_callback(self._forget_started_waiter)
        await waiter

    def wait_closed(self) -> Coroutine[None, None, None]:
        """Wait for cleanup from the current `serve()` call to finish.

        Returns immediately when idle. May be awaited on another event loop.
        Cancelling the wait does not stop cleanup; errors belong to `serve()`.
        """
        with self._state_lock:
            generation = self._generation
        return self._wait_released(generation)

    async def _wait_released(self, generation: _ServeGeneration | None) -> None:
        if generation is None:
            return
        waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        with self._state_lock:
            if self._generation is not generation:
                return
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
        For port `0`, the addresses include the port assigned by the OS.

        Examples:
            Inside a coroutine:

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
        Request graceful shutdown of the active `serve()` call.

        Safe to call from any thread or coroutine. Calling it while idle
        has no effect on the next `serve()` call. The server stops waiting for new
        connections. It takes queued connections within the connection limit,
        closes its listeners and gives cooperative tasks up to
        `Config.timeout_graceful_shutdown` seconds to finish. With zero grace,
        h2corn checks for unfinished requests after the callbacks queued by
        cancellation, without waiting for another turn of the event loop.
        Synchronous Python code cannot be preempted in-process; use
        supervised workers when a hard kill bound is required.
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
            # Only the first request owns the stop kind and the pipe. A loop
            # hook reentering shutdown must not schedule itself recursively.
            if previous in {_Readiness.IDLE, _Readiness.STOPPING}:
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
        # Observe rather than shield: a cancelled shield can report the
        # later drain error to the loop even though we consume it here.
        while not generation.returned.done():
            try:
                await asyncio.wait((generation.returned,))
            except asyncio.CancelledError as exc:
                if cancellation is None:
                    cancellation = exc
                    if not generation.returned.done():
                        self._request_shutdown(_ShutdownKind.STOP)
        if cancellation is not None:
            generation.returned.exception()
            raise cancellation
        generation.returned.result()

    def _claim_generation(
        self,
        body: Callable[[_ServeGeneration], Awaitable[None]],
    ) -> _ServeGeneration:
        """Publish a generation before any binding or lifespan work begins."""
        loop = asyncio.get_running_loop()
        generation = _ServeGeneration(
            loop=loop, shutdown=loop.create_future(), returned=loop.create_future()
        )
        with self._state_lock:
            existing = self._generation
            if existing is not None:
                if existing.returned.done() and not existing.released.done():
                    raise RuntimeError(
                        'this Server is still releasing a previous serve() call'
                    )
                raise RuntimeError('this Server already has an active serve() call')

            # Claim before scheduling: even a synchronous hook must see the
            # active generation and a shutdown must never lose to STARTING.
            self._generation = generation
            self._readiness = _Readiness.STARTING

        async def _lifecycle() -> None:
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

        # The private owner cannot be refused or started eagerly by the
        # application's task factory. The application itself still uses it.
        generation.released = asyncio.Task(_lifecycle(), loop=loop, name='h2corn.serve')
        generation.released.add_done_callback(
            lambda task: self._clear_generation(generation, task)
        )
        return generation

    async def serve(self) -> None:
        """Run the server until [`shutdown()`][h2corn.Server.shutdown] or task cancellation.

        Binds listeners, runs lifespan startup, serves requests, drains
        in-flight work, and then runs lifespan shutdown. Call again only once
        the previous call has returned and [`wait_closed()`][h2corn.Server.wait_closed]
        has completed. Concurrent calls raise `RuntimeError`.

        Cancelling the `serve()` task triggers the same graceful drain as
        `shutdown()`. If requests outlive the shutdown budget, `serve()` raises
        `RuntimeError` on shutdown. If you cancelled the task, it re-raises
        `CancelledError` instead, even if the drain times out. After a timeout,
        [`is_draining`][h2corn.Server.is_draining] stays true until cleanup and
        lifespan shutdown finish.

        Blocking synchronous Python code cannot be preempted in-process. For a
        hard deadline, use the POSIX supervisor via [`run`][h2corn.run] or an
        external process manager. Startup/serving errors take precedence over rollback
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
                or requests outlive the graceful shutdown budget after `shutdown()`.
            CancelledError: If you cancel the `serve()` task.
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
        failure during startup or service, which may be a secondary thread.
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
                    supervised=True,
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
                'shut it down. Use h2corn.run() to get that.',
                stacklevel=3,
            )

    async def _serve_embedded(self, generation: _ServeGeneration) -> None:
        """Bind listeners and run one embedded lifecycle for `serve()`."""
        if self.config.pidfile is not None and (
            self.config.user is not None or self.config.group is not None
        ):
            raise ValueError(
                'Server.serve() cannot combine pidfile with user or group; '
                'use h2corn.run() so the privileged supervisor owns the pidfile'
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
            addresses = bound_addresses(
                tuple(lease.socket for lease in leases if lease.socket is not None)
            )
            with self._state_lock:
                self._addresses = addresses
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
        supervised: bool = False,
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
            if lifespan_failure_trigger is None:
                return
            if previous is _Readiness.STARTING:
                # The worker hasn't committed to service. A peer can still
                # be starting, so report before waiting for its rollback.
                assert isinstance(generation.first_error, LifespanStartupError)
                lifespan_failure_trigger(generation.first_error)
            elif previous is _Readiness.SERVING:
                lifespan_failure_trigger(error)

        lifespan = PreparedApplication(
            self._source,
            mode,
            publish_shutdown_error,
            stop_on_failure,
            supervised=supervised,
            startup_failure=lifespan_failure_trigger,
        )
        try:
            await lifespan.startup(
                required=mode == 'on', timeout=startup_timeout, stop=generation.shutdown
            )
            # The lifespan may have failed while its startup waiter settled.
            if generation.first_error is not None:
                raise generation.first_error
        except StartupStopped:
            # Stop won before the app replied. Release listeners and the
            # public waiter before joining cancellation-resistant cleanup.
            try:
                cleanup_error = release_pre_native_listeners()
            except BaseException as exc:
                cleanup_error = exc
            await self._retain_until_lifespan_settles(
                generation, lifespan, startup_timeout, cleanup_error
            )
            if cleanup_error is not None:
                raise cleanup_error from None
            return
        except BaseException as exc:
            # Startup is the primary failure; cleanup must not replace it.
            release_pre_native_listeners()
            self._fail_started(exc)
            await self._retain_until_lifespan_settles(
                generation, lifespan, startup_timeout, exc
            )
            raise

        primary_shutdown: asyncio.Task[None] | None = None

        def start_shutdown() -> None:
            # Native has released all request owners. Give every supervised
            # loop the same shutdown window, without serializing the primary
            # behind a slow secondary. Startup rollback still settles first.
            nonlocal primary_shutdown
            if drain_complete_trigger is not None:
                drain_complete_trigger()
            primary_shutdown = asyncio.Task(
                lifespan.stop(shutdown_timeout),
                loop=generation.loop,
                name='h2corn.shutdown',
            )

        try:
            await self._native_serve(
                generation,
                listeners,
                prepared_application=lifespan,
                retire_trigger=retire_trigger,
                ready_trigger=ready_trigger,
                drain_complete_trigger=start_shutdown if supervised else None,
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
            if primary_shutdown is None:
                await lifespan.stop(shutdown_timeout)
            else:
                await primary_shutdown

    async def _retain_until_lifespan_settles(
        self,
        generation: _ServeGeneration,
        lifespan: PreparedApplication,
        timeout: float | None,
        error: BaseException | None,
    ) -> None:
        """Publish the startup outcome, then wait out a cancellation-resistant task."""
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
        drain_complete_trigger: Callable[[], None] | None,
        quiesce_fd: int | None,
        prepared_config: _PreparedConfig,
        worker_max_requests: int | None = None,
    ) -> None:
        """Drive one native serve lifecycle owned by `generation`."""
        from h2corn._lib import serve_fds

        started = False

        def _mark_started(error: BaseException | None = None) -> None:
            nonlocal started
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
                started = True
                waiters = self._started_waiters
                self._started_waiters = []
            notify_ready()
            for waiter in waiters:
                _resolve_on_owning_loop(waiter, None)
            if ready_trigger is not None:
                ready_trigger()

        # Native drain allows one grace period before cancellation and
        # cleanup gets the same budget again. With no grace, only the task's
        # loop can check for pending work behind Task.cancel().
        budget = 2 * self.config.timeout_graceful_shutdown
        requests_drained = False

        def report_pending(error: BaseException | None) -> None:
            if error is not None:
                _mark_started(error)
                return
            self._finish_returned(
                generation,
                RuntimeError(
                    'shutdown finished with requests still running: '
                    f'cancellation cleanup exceeded the {budget:g}s shutdown budget '
                    '(twice timeout_graceful_shutdown). Lifespan '
                    'shutdown will run after those requests release'
                ),
            )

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
            if started and drain_complete_trigger is not None:
                drain_complete_trigger()

        # A stop before this handoff needs no native server. Afterwards the
        # requester takes the writer even if the loop hasn't run its callback.
        internal_pipe = quiesce_fd is None and sys.platform != 'win32'
        with self._state_lock:
            if self._generation is not generation:
                raise RuntimeError('this Server already has an active serve() call')
            if self._readiness is _Readiness.STOPPING:
                return
            if internal_pipe:
                quiesce_fd, generation.quiesce_write_fd = nonblocking_pipe()
        try:
            # Native duplication is synchronous. Keep the leases alive while
            # it runs, then the caller may close them without affecting native.
            native_result = serve_fds(
                prepared_application,
                [listener.raw_handle() for listener in listeners],
                prepared_config,
                # The native wait may be cancelled when the pipe wins. It
                # does not own the generation's shutdown signal.
                asyncio.shield(generation.shutdown),
                retire_trigger,
                _mark_started,
                quiesce_fd,
                worker_max_requests=worker_max_requests,
                drain_trigger=mark_requests_drained,
                pending_trigger=report_pending
                if drain_complete_trigger is None
                else None,
            )
            # Native now owns acceptance. Keeping a second descriptor until
            # lifespan shutdown would keep routing connections during drain.
            close_listener_sockets(listeners)
            native_serve = asyncio.ensure_future(native_result)
            # The native duck future also implements the coroutine protocol;
            # asyncio.wait rejects it. Only observe completion here, then read
            # its result without exposing it to cancellation or a lost shield.
            completed = generation.loop.create_future()
            native_serve.add_done_callback(lambda _: completed.set_result(None))
            drain_expires_at: float | None = None
            while not native_serve.done():
                try:
                    if not budget or requests_drained or generation.returned.done():
                        # A public timeout never releases the generation.
                        await asyncio.wait((completed,))
                    elif not generation.shutdown.done():
                        await asyncio.wait(
                            (completed, generation.shutdown),
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    else:
                        if drain_expires_at is None:
                            drain_expires_at = generation.loop.time() + budget
                        await asyncio.wait(
                            (completed,),
                            timeout=drain_expires_at - generation.loop.time(),
                        )
                        if not native_serve.done() and not requests_drained:
                            report_pending(None)
                except asyncio.CancelledError:
                    if not generation.shutdown.done():
                        self._request_shutdown(_ShutdownKind.STOP)
            native_serve.result()
        finally:
            if internal_pipe:
                with self._state_lock:
                    quiesce_write_fd = generation.quiesce_write_fd
                    generation.quiesce_write_fd = None
                if quiesce_write_fd is not None:
                    os.close(quiesce_write_fd)
                assert quiesce_fd is not None
                os.close(quiesce_fd)


@overload
def run(app: Application | str, config: Config | None = None) -> None: ...


@overload
def run(*, factory: ApplicationFactory | str, config: Config | None = None) -> None: ...


def run(
    app: Application | str | None = None,
    config: Config | None = None,
    *,
    factory: ApplicationFactory | str | None = None,
) -> None:
    """Run the server until shutdown, blocking the calling thread like the `h2corn` CLI.

    On Unix, runs the multi-worker supervisor (even for `workers=1`) with
    inherited listeners and process signal handling (`SIGINT`/`SIGTERM`,
    `SIGHUP`, `SIGTTIN`, `SIGTTOU`; see
    [Operations](../guide/operations.md#signals)). On Windows, runs a single
    in-process worker. For an existing event loop, use [`Server`][h2corn.Server].

    Call on the main thread. Each worker resolves import strings on Python's
    normal search path. To pick up code changes on `SIGHUP`, keep the
    launcher separate and don't import the application in the parent.
    Workers inherit direct callables; [restart the supervisor](../guide/operations.md#what-sighup-reloads)
    to update their code.

    Args:
        app: An ASGI 3 callable shared by a worker's request loops, or an
            import string like `"shop:app"`. Supply either `app` or `factory`.
        config: Server settings. Defaults to `Config()`; pass `Config.load()`
            to apply TOML and environment settings.
        factory: A synchronous zero-argument constructor, or an import string
            like `"shop:create_app"`. Called once on each running request loop.

    Raises:
        TypeError: Unless exactly one target is supplied, or if `config`
            is neither `None` nor a [`Config`][h2corn.Config] instance.
        ValueError: If the import string, TLS PEM material, native configuration, or the
            configured user/group is invalid.
        OSError: If reading TLS files, creating the pidfile, or binding a
            listener socket fails.
        NotImplementedError: If a configured option (`workers > 1`, `unix:`
            listeners, `user`/`group`, or `loop='uvloop'`) is unsupported on
            this platform.
        ModuleNotFoundError: If `config.loop == 'uvloop'` without `uvloop`
            installed.
        SystemExit: With code 1 after the Unix supervisor reports a fatal
            worker failure. Catch `SystemExit` to handle it in your launcher.
        RuntimeError: If lifespan startup/shutdown fails in-process.

    Examples:
        On POSIX, with your ASGI application `app` already defined:

        ```python
        from h2corn import Config, run

        run(app, Config(workers=4))
        ```
    """
    settings = _server_config(config)
    target: Application | Factory | ImportSettings
    if isinstance(app, str) and factory is None:
        target = ImportSettings(target=app)
    elif isinstance(factory, str) and app is None:
        target = ImportSettings(target=factory, factory=True)
    elif isinstance(app, str) or isinstance(factory, str):
        raise TypeError('pass exactly one of app or factory')
    else:
        target = _source(app, factory)
    _launch(target, settings)


def _launch(app: Application | Factory | ImportSettings, config: Config) -> None:
    """Only workers resolve imports, after fork and any privilege drop."""
    if sys.platform != 'win32':
        from h2corn._supervisor import serve_with_supervisor

        with _process_umask(config), _pidfile(config) as pid_fd:
            serve_with_supervisor(app, config, pid_fd=pid_fd)
        return

    if isinstance(app, ImportSettings):
        app = import_target(app)
    with event_loop_runner(config.loop) as runner:
        runner.run(worker_server(app, config).serve())


def worker_server(source: Application | Factory, config: Config) -> Server:
    if isinstance(source, Factory):
        return Server(factory=source.create, config=config)
    return Server(source, config)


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


def import_target(import_settings: ImportSettings) -> Application | Factory:
    import importlib

    target = import_settings.target
    assert target is not None
    module_name, _, attr = target.partition(':')
    if import_settings.env_file is not None:
        load_env_file(import_settings.env_file)
    if import_settings.app_dir is not None:
        import_dir = os.fspath(import_settings.app_dir)
        sys.path[:] = [entry for entry in sys.path if entry != import_dir]
        sys.path.insert(0, import_dir)

    try:
        module = importlib.import_module(module_name)
    except Exception as exc:
        raise ImportTargetError(
            target, f'could not import module {module_name!r}'
        ) from exc
    target_obj: object = module
    try:
        for part in attr.split('.'):
            target_obj = getattr(target_obj, part)
    except AttributeError as exc:
        raise ImportTargetError(
            target, f'could not resolve attribute {attr!r}'
        ) from exc
    if not callable(target_obj):
        raise TypeError(f'import target {target!r} is not callable')
    if import_settings.factory:
        return Factory(cast('ApplicationFactory', target_obj))
    return cast('Application', target_obj)


def main() -> None:
    with exit_on_error(Event.CLI_ERROR, 'h2corn: error: {detail}'):
        run_cli(_launch)


if __name__ == '__main__':
    main()

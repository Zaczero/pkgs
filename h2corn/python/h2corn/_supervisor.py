from __future__ import annotations

import asyncio
import multiprocessing
import os
import random
import selectors
import signal
import sys
import threading
import time
import traceback
from collections import OrderedDict, deque
from contextlib import suppress
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import TYPE_CHECKING, cast

from h2corn._config import ImportSettings
from h2corn._lifespan import ApplicationFactoryError, LifespanStartupError, cancel_task
from h2corn._log import Event, ImportTargetError, exit_on_error, set_format
from h2corn._reload import take_reload_parent_liveness_fd
from h2corn._socket import (
    SignalWakeupPipe,
    bound_addresses,
    bound_sockets,
    drain_fd,
    nonblocking_pipe,
    signal_wakeup_pipe,
    swap_signal_handlers,
)
from h2corn._systemd import notification_configured, notify_ready, notify_stopping

if TYPE_CHECKING:
    import socket
    from typing import Protocol

    class _WorkerProcess(Protocol):
        """What the supervisor needs of a worker process.

        Narrower than `BaseProcess` on purpose: it names the dependency
        exactly, and it lets a test double stand in structurally instead of
        subclassing a process implementation it would have to keep in step.
        """

        @property
        def pid(self) -> int | None: ...
        @property
        def exitcode(self) -> int | None: ...
        @property
        def sentinel(self) -> int: ...
        def start(self) -> None: ...
        def is_alive(self) -> bool: ...
        def join(self, timeout: float | None = None) -> None: ...
        def terminate(self) -> None: ...
        def kill(self) -> None: ...
        def close(self) -> None: ...

    from h2corn._config import Config
    from h2corn._lib import _PreparedConfig
    from h2corn._lifespan import Factory
    from h2corn._server import ProcessIdentity
    from h2corn.types import Application

_WORKER_FAILURE_BACKOFF_INITIAL = 0.1
_WORKER_FAILURE_BACKOFF_MAX = 1.0
#: Consecutive worker failures, with no worker becoming ready in between,
#: after which a supervisor with nothing serving stops instead of respawning.
_UNREADY_FAILURE_LIMIT = 3
#: A worker's exit status when its application's startup did not
#: complete. Startup is deterministic far more often than not, so this is a
#: boot failure, not a crash (Gunicorn's WORKER_BOOT_ERROR is also 3).
_EXIT_STARTUP_FAILED = 3
_CONTROL_HEARTBEAT = b'H'
_CONTROL_RETIRE = b'R'
_CONTROL_READY = b'Y'
_CONTROL_FAILED = b'F'
_CONTROL_STARTUP_FAILED = b'B'
_CONTROL_LIFESPAN = b'L'
# Even an empty worker must receive its signal and report a native drain
# across the control pipe. This is not a minimum native request grace.
_MIN_DRAIN_HANDOFF = 1.0
_QUIESCE_RESTART = b'R'
_QUIESCE_STOP = b'S'
_RESTART_SIGNAL = getattr(signal, 'SIGUSR1', None)
# `epoll_wait` takes its timeout as a signed 32-bit count of milliseconds.
_MAX_SELECT_TIMEOUT = (2**31 - 1) / 1000


class _RetirementPhase(StrEnum):
    STARTUP_ROLLBACK = 'startup rollback'
    REQUEST_CLEANUP = 'request cleanup'
    LIFESPAN_SHUTDOWN = 'lifespan shutdown'


class _WorkerEvent(StrEnum):
    EXIT = 'worker-exit'
    CONTROL = 'worker-control'


@dataclass(slots=True)
class _ReloadCycle:
    target: int
    replacement: int


@dataclass(slots=True)
class _WorkerRetirement:
    """One worker's current supervisor-owned hard-stop phase."""

    phase: _RetirementPhase
    deadline: float | None


@dataclass(slots=True)
class _Worker:
    """Everything the supervisor owns for one child process.

    A worker exists in this map from the instant the child starts until every
    selector registration, owned pipe end, health deadline, and retirement
    phase has been released. No second registry can describe a different
    lifecycle for the same sentinel.
    """

    process: _WorkerProcess
    control_read_fd: int
    quiesce_write_fd: int | None
    ready: bool = False
    health_deadline: float | None = None
    expected_exit: bool = False
    retirement: _WorkerRetirement | None = None
    forced_retirement_reap: bool = False
    #: Spawned to satisfy a SIGTTIN increment rather than to replace capacity.
    scale_up: bool = False
    #: Present at the latest SIGHUP, even if still starting then.
    before_reload: bool = False


def _restart_worker(worker: _WorkerProcess) -> None:
    if not worker.is_alive() or worker.pid is None:
        return
    if _RESTART_SIGNAL is None:
        raise NotImplementedError('worker restart is not supported on this platform')
    try:
        os.kill(worker.pid, _RESTART_SIGNAL)
    except OSError:
        worker.terminate()


def _send_worker_quiesce(fd: int, *, restart: bool) -> OSError | None:
    """Ask a worker to quiesce; return only a genuinely unexpected failure.

    `EPIPE` means the worker already closed its read end — it is on its way out
    already, which is the state the signal was asking for. Reporting that as a
    failure sends an operator chasing a normal shutdown race.
    """
    try:
        os.write(fd, _QUIESCE_RESTART if restart else _QUIESCE_STOP)
    except BrokenPipeError:
        return None
    except OSError as exc:
        return exc
    finally:
        # EOF is the fail-closed fallback understood by the native receiver,
        # and ownership is transferred at most once by the caller's pop().
        os.close(fd)
    return None


def _terminate_and_close_process(process: _WorkerProcess) -> None:
    if process.pid is not None:
        if process.is_alive():
            process.terminate()
            process.join(timeout=5.0)
        if process.is_alive():
            process.kill()
            process.join()
        else:
            process.join(timeout=0)
    process.close()


def _install_parent_death_signal(expected_supervisor_pid: int) -> None:
    """Bind this worker's lifetime to the supervisor's (Linux only).

    Ask the kernel to `SIGKILL` the worker the moment its supervisor dies for
    any reason — graceful exit, crash, `SIGKILL`, or the OOM killer — so a
    hard-killed supervisor can never leave orphaned workers behind. Must run
    *after* any privilege drop: `setuid`/`setgid` clear `PDEATHSIG`.
    """
    if sys.platform != 'linux':
        return
    import ctypes

    pr_set_pdeathsig = 1
    libc = ctypes.CDLL(None, use_errno=True)
    installed = libc.prctl(pr_set_pdeathsig, signal.SIGKILL, 0, 0, 0) == 0
    # Close the fork→prctl race against the parent identity captured before
    # Process.start(). If the supervisor died before this child installed
    # PDEATHSIG, it has already been reparented and must exit explicitly. PID 1
    # remains valid when it was the expected supervisor from the outset.
    if os.getppid() != expected_supervisor_pid:
        os._exit(0)
    if not installed:
        error_number = ctypes.get_errno()
        raise OSError(error_number, 'failed to install parent-death signal')


def _worker_entry(
    app: Application | Factory | ImportSettings,
    *,
    config: Config,
    worker_max_requests: int | None = None,
    sockets: tuple[socket.socket, ...],
    identity: ProcessIdentity,
    prepared_config: _PreparedConfig,
    expected_supervisor_pid: int,
    inherited_supervisor_fds: tuple[int, ...] = (),
    control_write_fd: int | None = None,
    quiesce_read_fd: int | None = None,
) -> None:
    from h2corn._server import (
        drop_process_privileges,
        event_loop_runner,
        import_target,
        worker_server,
    )

    # Clear the parent's signal-wakeup routing before closing its pipe ends:
    # a signal after a bare close would write into a recycled descriptor.
    with suppress(ValueError):
        # Documented to raise off the main thread; workers are forked from
        # the main thread, but a non-main entry must not leave the rest of
        # the discard set behind.
        signal.set_wakeup_fd(-1)

    # Explicit discard only: every prior worker sentinel, parent control and
    # quiesce end, the opposite ends of *this* worker's pipes, the signal
    # wakeup pair, the pidfile, and any reload-parent liveness read end.
    # Unrelated application descriptors are left alone.
    for inherited_fd in inherited_supervisor_fds:
        with suppress(OSError):
            os.close(inherited_fd)

    # Readiness for a `Type=notify` unit is the supervisor's to report: it is
    # the main PID, and it is the only process that knows when *every* worker is
    # serving. Left in place, each worker would announce READY=1 as soon as it
    # personally came up, so the unit would be considered started while the rest
    # of the fleet was still forking.
    os.environ.pop('NOTIFY_SOCKET', None)

    set_format(config.log_format)
    with exit_on_error(
        Event.WORKER_FAILED,
        'Worker [{worker_pid}] failed: {detail}',
        worker_pid=os.getpid(),
    ):
        drop_process_privileges(identity)
        _install_parent_death_signal(expected_supervisor_pid)
        phase = _CONTROL_HEARTBEAT
        reported_failure: RuntimeError | None = None
        control_lock = threading.Lock()

        def _write_control(message: bytes) -> None:
            if control_write_fd is None:
                return
            with suppress(OSError):
                try:
                    os.write(control_write_fd, message)
                except BlockingIOError:
                    # No heartbeat can be relied on after failure or drain.
                    # The supervisor keeps reading until this worker exits.
                    if message in (
                        _CONTROL_STARTUP_FAILED,
                        _CONTROL_FAILED,
                        _CONTROL_LIFESPAN,
                    ):
                        os.set_blocking(control_write_fd, True)
                        try:
                            os.write(control_write_fd, message)
                        finally:
                            os.set_blocking(control_write_fd, False)

        if isinstance(app, ImportSettings):
            try:
                app = import_target(app)
            except (Exception, asyncio.CancelledError, SystemExit) as error:
                _write_control(_CONTROL_STARTUP_FAILED)
                _log_startup_failure('application import', error)
                raise SystemExit(_EXIT_STARTUP_FAILED) from None
        server = worker_server(app, config)

        def _send_control(message: bytes = b'') -> None:
            # Never write READY after a failure or into a reused fd.
            nonlocal phase
            with control_lock:
                if message == _CONTROL_LIFESPAN:
                    _write_control(message)
                    phase = message
                elif reported_failure is None and phase != _CONTROL_LIFESPAN:
                    if message == _CONTROL_READY:
                        phase = message
                    _write_control(message or phase)

        def _mark_failed(error: RuntimeError) -> None:
            # The first failing loop starts the supervisor's deadline before
            # exception formatting or application rollback can block.
            nonlocal reported_failure
            with control_lock:
                if reported_failure is not None:
                    return
                reported_failure = error
                _write_control(
                    _CONTROL_STARTUP_FAILED
                    if isinstance(
                        error, (ApplicationFactoryError, LifespanStartupError)
                    )
                    else _CONTROL_FAILED
                )
            if isinstance(error, ApplicationFactoryError):
                cause = error.__cause__
                _log_startup_failure(
                    'application factory', cause if cause is not None else error
                )
                return
            if isinstance(error, LifespanStartupError):
                _log_startup_failure('lifespan startup', error)
                return
            Event.WORKER_FAILED.log(
                'Worker [{worker_pid}] failed: {detail}',
                worker_pid=os.getpid(),
                detail=''.join(traceback.format_exception(error)).rstrip(),
            )

        def _already_reported(error: RuntimeError) -> bool:
            with control_lock:
                return error is reported_failure

        async def _heartbeat_loop(interval: float) -> None:
            while True:
                # Retry status if a full pipe dropped an earlier notification.
                _send_control()
                await asyncio.sleep(interval)

        async def _run_worker() -> None:
            nonlocal control_write_fd
            loop = asyncio.get_running_loop()
            handled = [signal.SIGINT, signal.SIGTERM]
            loop.add_signal_handler(signal.SIGINT, server.shutdown)
            loop.add_signal_handler(signal.SIGTERM, server.shutdown)
            if _RESTART_SIGNAL is not None and _RESTART_SIGNAL not in {
                signal.SIGINT,
                signal.SIGTERM,
            }:
                loop.add_signal_handler(
                    _RESTART_SIGNAL,
                    server._request_restart,  # pyright: ignore[reportPrivateUsage]
                )
                handled.append(_RESTART_SIGNAL)
            heartbeat_task = (
                asyncio.create_task(
                    _heartbeat_loop(config.timeout_worker_healthcheck / 3)
                )
                if config.timeout_worker_healthcheck is not None
                else None
            )
            try:
                await server._serve_worker_fds(  # pyright: ignore[reportPrivateUsage] - Supervisor-owned entrypoint.
                    [sock.detach() for sock in sockets],
                    retire_trigger=(
                        (lambda: _send_control(_CONTROL_RETIRE))
                        if config.max_requests is not None
                        else None
                    ),
                    ready_trigger=lambda: _send_control(_CONTROL_READY),
                    lifespan_failure_trigger=_mark_failed,
                    drain_complete_trigger=lambda: _send_control(_CONTROL_LIFESPAN),
                    quiesce_fd=quiesce_read_fd,
                    prepared_config=prepared_config,
                    worker_max_requests=worker_max_requests,
                )
            finally:
                # While the loop is still open: closing it first closes the
                # signal wakeup socket before asyncio clears the wakeup fd, and
                # a signal in that gap prints a raw EBADF report into the log
                # stream. From here the default disposition is the right one.
                for handled_signal in handled:
                    loop.remove_signal_handler(handled_signal)
                await cancel_task(heartbeat_task)
                with control_lock:
                    if control_write_fd is not None:
                        os.close(control_write_fd)
                        control_write_fd = None

        with event_loop_runner(config.loop) as runner:
            try:
                runner.run(_run_worker())
            except (ApplicationFactoryError, LifespanStartupError) as error:
                _mark_failed(error)
                raise SystemExit(_EXIT_STARTUP_FAILED) from None
            except RuntimeError as error:
                if _already_reported(error):
                    raise SystemExit(1) from None
                raise


def _log_startup_failure(phase: str, error: BaseException) -> None:
    """Log once in the worker; let the supervisor decide what to retry."""
    if isinstance(error, LifespanStartupError):
        # A failed event or timeout needs only its reason, not our own stack.
        detail = str(error)
        if error.__cause__ is not None:
            detail += (
                '\n' + ''.join(traceback.format_exception(error.__cause__)).rstrip()
            )
    elif isinstance(error, ImportTargetError):
        detail = error.diagnostic()
    else:
        detail = ''.join(traceback.format_exception(error)).rstrip()
    Event.WORKER_FAILED.log(
        'Worker [{worker_pid}]: {detail}'
        if isinstance(error, LifespanStartupError)
        else 'Worker [{worker_pid}] failed {phase}: {detail}',
        worker_pid=os.getpid(),
        phase=phase,
        detail=detail,
    )


def _posix_worker_selector() -> selectors.BaseSelector:
    if sys.platform == 'win32':
        raise NotImplementedError('worker supervisor requires POSIX')
    # poll(2) needs no persistent kernel object, so nothing extra is copied
    # into a forked worker. DefaultSelector on Linux is epoll, which would.
    return selectors.PollSelector()


def _worker_process_fds(worker: _WorkerProcess) -> tuple[int, ...]:
    """Parent-side process-management fds for one worker (sentinel pair).

    `Process.sentinel` is only the wait end. The fork Popen keeps a matching
    write end open in the parent; both must be discarded in later children or
    each successive worker inherits one more dead handle.
    """
    popen: object | None = getattr(worker, '_popen', None)
    finalizer: object | None = (
        getattr(popen, 'finalizer', None) if popen is not None else None
    )
    raw_args: object | None = (
        getattr(finalizer, '_args', None) if finalizer is not None else None
    )
    if isinstance(raw_args, tuple):
        return tuple(
            item for item in cast('tuple[object, ...]', raw_args) if type(item) is int
        )
    sentinel = worker.sentinel
    if type(sentinel) is int:
        return (sentinel,)
    return ()


@dataclass(slots=True)
class _Supervisor:
    """Single owner of the supervisor's mutable worker-lifecycle state.

    Each `workers[sentinel]` record owns the process, control/readiness state,
    deadline, retirement phase, and its one-shot quiesce writer. `reload_cycle`
    tracks at most one in-flight rolling replacement.
    """

    app: Application | Factory | ImportSettings
    config: Config
    sockets: tuple[socket.socket, ...]
    identity: ProcessIdentity
    prepared_config: _PreparedConfig
    pid_fd: int | None = None
    parent_liveness_fd: int | None = None
    supervisor_pid: int = field(default_factory=os.getpid)
    selector: selectors.BaseSelector = field(default_factory=_posix_worker_selector)
    signal_wakeup: SignalWakeupPipe | None = None
    workers: dict[int, _Worker] = field(default_factory=dict[int, _Worker])
    #: Ordered set of workers awaiting replacement. Being queued does not
    #: mean we have asked the worker to stop: only expected_exit does.
    reload_queue: OrderedDict[int, None] = field(default_factory=OrderedDict[int, None])
    reload_cycle: _ReloadCycle | None = None
    #: Worker failures since any worker last became ready. Counting by
    #: readiness rather than in a time window also stops a fleet whose
    #: workers each fail slowly, such as a lifespan startup that times out
    #: after a minute.
    unready_failures: int = 0
    failure_backoff: float = _WORKER_FAILURE_BACKOFF_INITIAL
    respawn_at: float | None = None
    stopping: bool = False
    reload_requested: bool = False
    reloading: bool = False
    fatal_error: str | None = None
    last_failure_exit_code: int | None = None
    target_workers: int = field(init=False)
    #: Apply signals and failed increments together, outside signal handlers.
    scale_requests: deque[int] = field(default_factory=deque[int])
    failed_scale_ups: list[int | None] = field(default_factory=list[int | None])
    #: SIGTTIN increments whose worker has not been spawned yet.
    scale_up_pending: int = 0
    #: The fleet has served at its full target at least once. Before that, a
    #: failed startup stops the server instead of being retried.
    fleet_ready: bool = False
    #: `READY=1` is sent once per process lifetime. Readiness is a fact about
    #: the fleet reaching a serving state, not about any individual worker, and
    #: a reload that replaces every worker does not make the service un-ready.
    notified_ready: bool = False

    def __post_init__(self) -> None:
        self.target_workers = self.config.workers

    def note_fleet_ready(self) -> None:
        """Tell `systemd` once the fleet is actually serving.

        `systemd` otherwise has to treat `exec` as readiness, which starts
        dependent units against a socket nothing is accepting on yet.

        Readiness is counted over *serving capacity*, not over registry
        entries. A worker already on its way out must not hold the unit in
        `activating` — otherwise a scale-down or a rolling replacement that
        happens before the first READY leaves an already-serving fleet stuck
        there forever, since the worker that never became ready is removed
        rather than reporting in. For the same reason this is re-evaluated on
        every reconciliation, not only when a READY byte arrives.
        """
        if self.stopping or (self.notified_ready and self.fleet_ready):
            return
        serving = sum(
            1
            for worker in self.workers.values()
            if worker.ready and not worker.expected_exit and worker.retirement is None
        )
        if serving < self.target_workers:
            return
        self.fleet_ready = True
        if self.notified_ready:
            return
        # Latch on a delivered notification, or on there being no endpoint to
        # deliver to. Latching on the attempt would let one transient failure
        # -- a full queue, a socket not yet drained -- permanently suppress the
        # retry that the next reconciliation would otherwise make.
        if notify_ready() or not notification_configured():
            self.notified_ready = True

    def _child_discard_fds(
        self,
        *,
        control_read_fd: int,
        quiesce_write_fd: int,
    ) -> tuple[int, ...]:
        """Descriptors a freshly forked worker must close and not retain."""
        discard: list[int] = [
            *(
                fd
                for worker in self.workers.values()
                for fd in _worker_process_fds(worker.process)
            ),
            *(worker.control_read_fd for worker in self.workers.values()),
            *(
                worker.quiesce_write_fd
                for worker in self.workers.values()
                if worker.quiesce_write_fd is not None
            ),
            control_read_fd,
            quiesce_write_fd,
        ]
        if self.signal_wakeup is not None:
            discard.extend((self.signal_wakeup.read_fd, self.signal_wakeup.write_fd))
        if self.pid_fd is not None:
            discard.append(self.pid_fd)
        if self.parent_liveness_fd is not None:
            discard.append(self.parent_liveness_fd)
        return tuple(discard)

    def active_workers(self) -> int:
        return sum(not worker.expected_exit for worker in self.workers.values())

    def active_worker_capacity(self) -> int:
        replacement = (
            None if self.reload_cycle is None else self.reload_cycle.replacement
        )
        replacement_is_starting = (
            replacement is not None
            and replacement in self.workers
            and not self.workers[replacement].expected_exit
        )
        return self.target_workers + int(replacement_is_starting)

    def can_spawn_worker(self) -> bool:
        # Keep one bounded retiring generation alongside one serving
        # generation. This replaces unhealthy capacity immediately without
        # allowing repeated replacement failures to grow the process set
        # without bound.
        return (
            self.active_workers() < self.target_workers
            and len(self.workers) < self.target_workers * 2
        )

    def scale_down_candidate(self) -> int | None:
        replacement = (
            None if self.reload_cycle is None else self.reload_cycle.replacement
        )
        for sentinel in reversed(self.workers):
            worker = self.workers[sentinel]
            if not worker.expected_exit and sentinel != replacement:
                return sentinel
        return None

    def is_viable_reload_replacement(self, sentinel: int) -> bool:
        return (
            self.reload_cycle is not None
            and sentinel == self.reload_cycle.replacement
            and not self.workers[sentinel].expected_exit
        )

    def spawn_worker(self) -> int:
        # Readiness is a core supervisor signal, not an optional healthcheck
        # feature: rolling replacement must never retire the serving worker
        # before its successor has completed lifespan and adopted listeners.
        if sys.platform == 'win32':
            raise NotImplementedError('worker supervisor requires POSIX')
        worker_max_requests = self.config.max_requests
        if worker_max_requests is not None and self.config.max_requests_jitter > 0:
            worker_max_requests += random.randint(0, self.config.max_requests_jitter)
        control_read_fd, control_write_fd = nonblocking_pipe()
        try:
            quiesce_read_fd, quiesce_write_fd = nonblocking_pipe()
        except BaseException:
            os.close(control_read_fd)
            os.close(control_write_fd)
            raise
        inherited_supervisor_fds = self._child_discard_fds(
            control_read_fd=control_read_fd,
            quiesce_write_fd=quiesce_write_fd,
        )
        process: _WorkerProcess | None = None
        try:
            process = multiprocessing.get_context('fork').Process(
                target=_worker_entry,
                args=(self.app,),
                kwargs={
                    'config': self.config,
                    'worker_max_requests': worker_max_requests,
                    'sockets': self.sockets,
                    'identity': self.identity,
                    'prepared_config': self.prepared_config,
                    'expected_supervisor_pid': self.supervisor_pid,
                    'inherited_supervisor_fds': inherited_supervisor_fds,
                    'control_write_fd': control_write_fd,
                    'quiesce_read_fd': quiesce_read_fd,
                },
            )
            process.start()
        except BaseException:
            for fd in (
                control_read_fd,
                control_write_fd,
                quiesce_read_fd,
                quiesce_write_fd,
            ):
                with suppress(OSError):
                    os.close(fd)
            if process is not None:
                _terminate_and_close_process(process)
            raise
        assert process.pid is not None
        sentinel = process.sentinel
        assert isinstance(sentinel, int)
        worker = _Worker(process, control_read_fd, quiesce_write_fd)
        self.workers[sentinel] = worker
        parent_fds = {
            control_read_fd,
            control_write_fd,
            quiesce_read_fd,
            quiesce_write_fd,
        }
        try:
            os.close(control_write_fd)
            parent_fds.remove(control_write_fd)
            os.close(quiesce_read_fd)
            parent_fds.remove(quiesce_read_fd)
            self.selector.register(
                sentinel,
                selectors.EVENT_READ,
                (_WorkerEvent.EXIT, sentinel),
            )
            self.selector.register(
                control_read_fd,
                selectors.EVENT_READ,
                (_WorkerEvent.CONTROL, sentinel),
            )
            Event.WORKER_STARTED.log(
                'Started worker [{worker_pid}]', worker_pid=process.pid
            )
        except BaseException:
            self.workers.pop(sentinel, None)
            for fd in (sentinel, control_read_fd):
                with suppress(KeyError):
                    self.selector.unregister(fd)
            for fd in parent_fds:
                with suppress(OSError):
                    os.close(fd)
            _terminate_and_close_process(process)
            raise
        if self.config.timeout_worker_healthcheck is not None:
            worker.health_deadline = (
                time.monotonic() + self.config.timeout_worker_healthcheck
            )
        return sentinel

    def record_worker_failure(self, exit_code: int | None = None) -> None:
        if self.stopping:
            return
        if exit_code is not None:
            self.last_failure_exit_code = exit_code
        now = time.monotonic()
        self.unready_failures += 1
        self.respawn_at = now + self.failure_backoff
        self.failure_backoff = min(
            self.failure_backoff * 2,
            _WORKER_FAILURE_BACKOFF_MAX,
        )
        # Gate on whether anything is serving *now*, not on whether anything
        # ever did. A lifetime latch meant one healthy worker at any point in
        # the past disabled this for good, so a deployment that came up and
        # later broke — a bad config push, a dependency outage — respawned
        # forever in silence. A fleet with one flapping worker still has
        # healthy ones here and is left alone.
        if self.unready_failures >= _UNREADY_FAILURE_LIMIT and not any(
            worker.ready for worker in self.workers.values()
        ):
            last_exit_code = (
                'unknown'
                if self.last_failure_exit_code is None
                else str(self.last_failure_exit_code)
            )
            self.fatal_error = (
                f'Stopped: {self.unready_failures} workers exited without ever becoming ready '
                f'(last exit code {last_exit_code}). The worker error is logged above.'
            )
            self.stopping = True

    def record_startup_failure(self, worker: _Worker, *, replacement: bool) -> None:
        """Decide what a worker whose startup failed means for the fleet.

        Before the fleet has ever served, the same application will fail the
        same way, so the server stops instead of repeating startup (and its
        side effects) forever. Afterwards, serving workers are kept: a failed
        rolling replacement is abandoned, a failed SIGTTIN increment is
        withdrawn, and a replacement for lost capacity is retried with
        backoff, since that capacity is still owed.
        """
        if self.stopping:
            return
        pid = worker.process.pid
        if not self.fleet_ready:
            self.fatal_error = (
                f'Stopped: worker [{pid}] failed startup before the server '
                'was ready. The reason is logged above.'
            )
            self.stopping = True
            return
        if replacement:
            # Include a SIGHUP received in this same selector turn.
            self.reload_requested = False
            self.reload_queue.clear()
            if self.reloading:
                self.reloading = False
                workers = self.active_workers()
                remaining = sum(
                    peer.before_reload and not peer.expected_exit
                    for peer in self.workers.values()
                )
                replaced = workers - remaining
                detail = (
                    ' Versions may be mixed: {previous} still running the previous code.'
                    if replaced and remaining
                    else ''
                )
                Event.REPLACEMENT_ABORTED.log(
                    'Replacement worker [{worker_pid}] failed startup. '
                    'Reload stopped: {replaced} of {workers} replaced.'
                    + detail
                    + ' Send SIGHUP to retry.',
                    worker_pid=pid,
                    workers=workers,
                    replaced=replaced,
                    previous=remaining,
                )
                return
            Event.REPLACEMENT_ABORTED.log(
                'Replacement worker [{worker_pid}] failed startup; keeping '
                '{workers} running workers and cancelling queued replacements. '
                'Send SIGHUP to retry.',
                worker_pid=pid,
                workers=self.active_workers(),
            )
            return
        if worker.scale_up:
            self.failed_scale_ups.append(pid)
            return
        self.record_worker_failure(_EXIT_STARTUP_FAILED)

    def retire_worker(
        self, sentinel: int, worker: _Worker, *, replacement: bool = False
    ) -> None:
        # A sentinel can be reused as soon as the process is closed. If the
        # target died first, its successor now fills missing capacity.
        self.reload_queue.pop(sentinel, None)
        if self.reload_cycle is not None and self.reload_cycle.target == sentinel:
            self.reload_cycle = None
        for fd in (sentinel, worker.control_read_fd):
            with suppress(KeyError):
                self.selector.unregister(fd)
        os.close(worker.control_read_fd)
        if worker.quiesce_write_fd is not None:
            os.close(worker.quiesce_write_fd)
            worker.quiesce_write_fd = None
        if worker.expected_exit:
            Event.WORKER_STOPPED.log(
                'Stopped worker [{worker_pid}]', worker_pid=worker.process.pid
            )
        elif worker.process.exitcode == _EXIT_STARTUP_FAILED:
            # The worker already logged why; this only decides what follows.
            self.record_startup_failure(worker, replacement=replacement)
        else:
            Event.WORKER_EXITED_UNEXPECTEDLY.log(
                'Worker [{worker_pid}] exited unexpectedly with code {exit_code}',
                worker_pid=worker.process.pid,
                exit_code=worker.process.exitcode,
            )
            self.record_worker_failure(worker.process.exitcode)
        worker.process.close()

    def schedule_worker_retire(self, sentinel: int) -> None:
        worker = self.workers.get(sentinel)
        if worker is not None and not worker.expected_exit:
            self.reload_queue[sentinel] = None

    def quiesce_worker(self, sentinel: int, *, restart: bool) -> None:
        worker = self.workers.get(sentinel)
        if worker is None:
            return
        quiesce_write_fd = worker.quiesce_write_fd
        worker.quiesce_write_fd = None
        if quiesce_write_fd is None:
            return
        if exc := _send_worker_quiesce(quiesce_write_fd, restart=restart):
            worker_pid = worker.process.pid
            # Closing the write end is itself a fail-closed stop request:
            # native retirement treats EOF as ordinary stop.
            Event.QUIESCE_SIGNAL_FAILED.log(
                'Worker [{worker_pid}] quiesce signal failed ({detail}); closing channel',
                worker_pid=worker_pid,
                detail=str(exc),
            )

    def lifespan_retirement(self, phase: _RetirementPhase) -> _WorkerRetirement:
        timeout = self.config.timeout_lifespan_shutdown
        return _WorkerRetirement(
            phase, None if timeout is None else time.monotonic() + timeout
        )

    def track_retirement(
        self, worker: _Worker, *, startup_failed: bool = False
    ) -> bool:
        if worker.expected_exit:
            return False
        worker.expected_exit = True
        worker.health_deadline = None
        if startup_failed:
            worker.retirement = self.lifespan_retirement(
                _RetirementPhase.STARTUP_ROLLBACK
            )
        elif worker.retirement is None:
            worker.retirement = _WorkerRetirement(
                _RetirementPhase.REQUEST_CLEANUP,
                time.monotonic()
                + max(_MIN_DRAIN_HANDOFF, 2 * self.config.timeout_graceful_shutdown),
            )
        return True

    def begin_worker_retirement(self, sentinel: int, *, restart: bool) -> bool:
        worker = self.workers.get(sentinel)
        if worker is None or not self.track_retirement(worker):
            return False
        self.quiesce_worker(sentinel, restart=restart)
        if restart:
            _restart_worker(worker.process)
        elif worker.process.is_alive():
            worker.process.terminate()
        return True

    def force_kill_retirement(self, sentinel: int, message: str) -> None:
        worker = self.workers.get(sentinel)
        if worker is None:
            return
        worker.forced_retirement_reap = True
        if worker.process.is_alive():
            Event.WORKER_KILLED.log(
                '{message}', message=message, worker_pid=worker.process.pid
            )
            worker.process.kill()

    def kill_expired_retirements(self) -> None:
        now = time.monotonic()
        for sentinel, worker in tuple(self.workers.items()):
            retirement = worker.retirement
            if (
                retirement is None
                or retirement.deadline is None
                or retirement.deadline > now
            ):
                continue
            if retirement.phase is _RetirementPhase.REQUEST_CLEANUP:
                # The drain acknowledgement can arrive after select() while
                # we're processing other workers in this batch.
                self.drain_control_messages(sentinel)
                if worker.retirement is not retirement:
                    continue
            worker.retirement = None
            self.force_kill_retirement(
                sentinel,
                f'Worker [{worker.process.pid}] exceeded {retirement.phase} timeout; killing',
            )

    def drain_control_messages(self, sentinel: int) -> None:
        worker = self.workers.get(sentinel)
        if worker is None:
            return
        while True:
            try:
                data = os.read(worker.control_read_fd, 1024)
            except BlockingIOError:
                return
            if not data:
                # EOF stays readable throughout process teardown. Keep the
                # descriptor owned until reap but wait on the sentinel only.
                with suppress(KeyError):
                    self.selector.unregister(worker.control_read_fd)
                return
            # Decide boot policy once, before a rollback timeout can turn the
            # exit status into SIGKILL. A failed boot has no requests to drain.
            if _CONTROL_STARTUP_FAILED[0] in data and self.track_retirement(
                worker, startup_failed=True
            ):
                replacement = self.detach_replacement(sentinel)
                self.record_startup_failure(worker, replacement=replacement)
            # A failed worker is already draining. Track its hard stop and
            # replace capacity without signalling it or resetting its budget.
            if _CONTROL_FAILED[0] in data and self.track_retirement(worker):
                self.record_worker_failure()
            if (
                (_CONTROL_HEARTBEAT[0] in data or _CONTROL_READY[0] in data)
                and not worker.expected_exit
                and self.config.timeout_worker_healthcheck is not None
            ):
                worker.health_deadline = (
                    time.monotonic() + self.config.timeout_worker_healthcheck
                )
            if _CONTROL_READY[0] in data and not worker.expected_exit:
                if not worker.ready:
                    self.unready_failures = 0
                    Event.WORKER_READY.log(
                        'Worker [{worker_pid}] ready', worker_pid=worker.process.pid
                    )
                worker.ready = True
                worker.scale_up = False
                reload_cycle = self.reload_cycle
                if reload_cycle is not None and self.is_viable_reload_replacement(
                    sentinel
                ):
                    target = reload_cycle.target
                    self.reload_cycle = None
                    self.begin_worker_retirement(target, restart=True)
            if _CONTROL_RETIRE[0] in data:
                self.schedule_worker_retire(sentinel)
            if _CONTROL_LIFESPAN[0] in data and not worker.forced_retirement_reap:
                retirement = worker.retirement
                # A process group signal can reach the worker first. Latch
                # that handoff even if there is no heartbeat to repeat it.
                if (
                    retirement is None
                    or retirement.phase is _RetirementPhase.REQUEST_CLEANUP
                ):
                    worker.health_deadline = None
                    worker.retirement = self.lifespan_retirement(
                        _RetirementPhase.LIFESPAN_SHUTDOWN
                    )

    def detach_replacement(self, sentinel: int) -> bool:
        if self.reload_cycle is None or sentinel != self.reload_cycle.replacement:
            return False
        self.reload_cycle = None
        return True

    def handle_worker_event(self, kind: _WorkerEvent, sentinel: int) -> None:
        """Consume a control or sentinel event for a worker we own."""
        if kind is _WorkerEvent.CONTROL:
            self.drain_control_messages(sentinel)
            return
        worker = self.workers.pop(sentinel, None)
        if worker is None:
            with suppress(KeyError):
                self.selector.unregister(sentinel)
            return
        replacement = self.detach_replacement(sentinel)
        worker.process.join()
        self.retire_worker(sentinel, worker, replacement=replacement)

    def wait_for_retired_workers(self, wakeup_fd: int) -> None:
        """Reap final retirements without giving their phase budgets to startup.

        This is the terminal SIGTERM/SIGINT path.  It still uses the same
        control pipe and acknowledgement as rolling retirements; closing the
        selector and joining each worker for one shared grace used to bypass
        that lifecycle entirely.
        """
        for sentinel in tuple(self.workers):
            self.begin_worker_retirement(sentinel, restart=False)
        while self.workers:
            for key, _ in self.selector.select(self.wait_timeout()):
                fileobj = key.fileobj
                if not isinstance(fileobj, int):
                    continue
                if fileobj == wakeup_fd:
                    drain_fd(wakeup_fd)
                elif key.data is not None:
                    kind, sentinel = cast('tuple[_WorkerEvent, int]', key.data)
                    self.handle_worker_event(kind, sentinel)
            self.kill_expired_retirements()

    def check_worker_healthchecks(self) -> None:
        if self.config.timeout_worker_healthcheck is None:
            return
        now = time.monotonic()
        for sentinel, worker in tuple(self.workers.items()):
            deadline = worker.health_deadline
            if deadline is None or deadline > now:
                continue
            # A queued startup diagnosis takes precedence over a stale
            # heartbeat deadline: treating it as a crash would retry it.
            self.drain_control_messages(sentinel)
            if worker.health_deadline != deadline:
                continue
            Event.WORKER_HEALTHCHECK_FAILED.log(
                'Worker [{worker_pid}] failed healthcheck and will be replaced',
                worker_pid=worker.process.pid,
            )
            worker.health_deadline = None
            if self.begin_worker_retirement(sentinel, restart=False):
                # A watchdog replacement is intentional teardown after an
                # actual worker failure. Count the failure here because
                # the later expected process exit must not count it twice.
                self.record_worker_failure()

    def request_scale_down(self) -> bool:
        sentinel = self.scale_down_candidate()
        if sentinel is None:
            return False
        return self.begin_worker_retirement(sentinel, restart=False)

    def reconcile_scaling(self) -> None:
        # Settle the requested size before assigning any slots. A down/up
        # pair in one turn keeps the same workers and creates no spare
        # increment to misclassify the next crash replacement.
        previous = self.target_workers
        while self.scale_requests:
            self.target_workers = max(
                1, self.target_workers + self.scale_requests.popleft()
            )
        if self.target_workers > previous:
            self.scale_up_pending += self.target_workers - previous

        # A scale-down can cancel an increment in the very selector turn
        # that reports its failed startup. Withdraw that slot only once.
        for _ in range(previous - self.target_workers):
            if self.scale_up_pending:
                self.scale_up_pending -= 1
            elif self.failed_scale_ups:
                self.failed_scale_ups.pop()
            else:
                for sentinel, worker in reversed(self.workers.items()):
                    if not worker.scale_up or worker.expected_exit:
                        continue
                    # Preserve a serving peer in preference to a starting
                    # increment. If a peer died, this slot is now owed.
                    worker.scale_up = False
                    if self.active_workers() > self.active_worker_capacity():
                        self.begin_worker_retirement(sentinel, restart=False)
                    break
        for pid in self.failed_scale_ups:
            self.target_workers -= 1
            Event.SCALE_UP_WITHDRAWN.log(
                'New worker [{worker_pid}] failed startup; staying at '
                '{workers} workers. Send SIGTTIN to retry.',
                worker_pid=pid,
                workers=self.target_workers,
            )
        self.failed_scale_ups.clear()

    def reconcile(self) -> None:
        self.reconcile_scaling()
        if self.reload_requested:
            self.reload_requested = False
            self.unready_failures = 0
            self.failure_backoff = _WORKER_FAILURE_BACKOFF_INITIAL
            self.respawn_at = None
            # A second SIGHUP supersedes the first: the worker currently
            # starting is queued too, so no intermediate success is reported.
            self.reloading = True
            for sentinel, worker in self.workers.items():
                worker.before_reload = True
                self.schedule_worker_retire(sentinel)
        while self.active_workers() > self.active_worker_capacity():
            if not self.request_scale_down():
                break
        if self.stopping:
            return
        # Apply the whole batch of readiness, exit and scale events before
        # publishing READY. Only then may a rolling replacement add a second
        # process for a slot already counted in the initial fleet.
        self.note_fleet_ready()
        # Readiness switches traffic, but old workers can still be draining.
        # Wait for their actual exits, not just the last replacement's READY.
        if (
            self.reloading
            and len(self.workers) == self.target_workers
            and all(
                not worker.before_reload
                and worker.ready
                and not worker.expected_exit
                and worker.retirement is None
                for worker in self.workers.values()
            )
        ):
            self.reloading = False
            Event.RELOAD_COMPLETE.log(
                'Reload complete: {replaced} worker replaced'
                if self.target_workers == 1
                else 'Reload complete: {replaced} workers replaced',
                replaced=self.target_workers,
            )
        if self.respawn_at is not None and time.monotonic() < self.respawn_at:
            return
        self.respawn_at = None
        target = next(iter(self.reload_queue), None)
        if (
            target is not None
            and self.fleet_ready
            and self.reload_cycle is None
            # A SIGHUP during startup queues the worker but must not
            # duplicate its startup before we know whether it succeeds.
            and self.workers[target].ready
            and not any(worker.expected_exit for worker in self.workers.values())
            and self.active_workers() <= self.target_workers
        ):
            replacement = self.spawn_worker()
            self.reload_cycle = _ReloadCycle(target, replacement)
            return
        if (
            self.active_workers() < self.target_workers
            and len(self.workers) >= self.target_workers * 2
        ):
            # Capacity is exhausted by retiring workers. Evict exactly one
            # oldest retirement, then wait for its selector event before
            # admitting another replacement attempt. This bounds overlap
            # without allowing a wedged old generation to block recovery.
            oldest = next(
                (
                    (sentinel, worker)
                    for sentinel, worker in self.workers.items()
                    if worker.retirement is not None
                    and not worker.forced_retirement_reap
                ),
                None,
            )
            if oldest is not None:
                sentinel, worker = oldest
                worker.retirement = None
                self.force_kill_retirement(
                    sentinel,
                    f'Worker [{worker.process.pid}] blocked replacement capacity; killing',
                )
            return
        while self.can_spawn_worker():
            sentinel = self.spawn_worker()
            if self.scale_up_pending:
                self.scale_up_pending -= 1
                self.workers[sentinel].scale_up = True

    def wait_timeout(self) -> float | None:
        deadlines = [
            deadline
            for worker in self.workers.values()
            for deadline in (
                worker.health_deadline,
                None if worker.retirement is None else worker.retirement.deadline,
            )
            if deadline is not None
        ]
        # reconcile() already started any eligible replacement. A queued
        # reload waits for readiness, retirement or the same backoff as a
        # capacity deficit, even with the whole old fleet still serving.
        if not self.stopping and self.respawn_at is not None:
            deadlines.append(self.respawn_at)
        if not deadlines:
            return None
        timeout = max(0.0, min(deadlines) - time.monotonic())
        # A deadline further out than the selector's wait can express is not an
        # error — waking early just re-runs this loop — but handing it over
        # raises `OverflowError` from inside the supervisor.
        return min(timeout, _MAX_SELECT_TIMEOUT)

    def handle_stop(self, *_: object) -> None:
        self.stopping = True

    def handle_reload(self, *_: object) -> None:
        self.reload_requested = True

    def handle_scale_up(self, *_: object) -> None:
        self.scale_requests.append(1)

    def handle_scale_down(self, *_: object) -> None:
        self.scale_requests.append(-1)

    def run(self) -> None:
        if sys.platform == 'win32':
            raise NotImplementedError(
                'worker supervisor mode is not supported on Windows'
            )
        with (
            signal_wakeup_pipe() as wakeup,
            swap_signal_handlers({
                signal.SIGINT: self.handle_stop,
                signal.SIGTERM: self.handle_stop,
                signal.SIGHUP: self.handle_reload,
                signal.SIGTTIN: self.handle_scale_up,
                signal.SIGTTOU: self.handle_scale_down,
            }),
        ):
            self.signal_wakeup = wakeup
            self.selector.register(wakeup.read_fd, selectors.EVENT_READ)
            if self.parent_liveness_fd is not None:
                self.selector.register(self.parent_liveness_fd, selectors.EVENT_READ)
            try:
                self.reconcile()
                while not self.stopping:
                    ready = self.selector.select(self.wait_timeout())
                    for key, _ in ready:
                        # A group stop can wake us alongside an already
                        # exited worker. Leave pending events to the shutdown
                        # loop, which marks all exits expected before reaping.
                        if self.stopping:
                            return
                        fileobj = key.fileobj
                        if not isinstance(fileobj, int):
                            continue
                        if fileobj == wakeup.read_fd:
                            drain_fd(wakeup.read_fd)
                            continue
                        if (
                            self.parent_liveness_fd is not None
                            and fileobj == self.parent_liveness_fd
                        ):
                            # Watcher SIGKILL (or any exit) closes the write
                            # end; EOF here is terminal for the whole family.
                            try:
                                data = os.read(self.parent_liveness_fd, 1)
                            except BlockingIOError:
                                continue
                            if not data:
                                self.stopping = True
                            continue
                        kind, sentinel = cast('tuple[_WorkerEvent, int]', key.data)
                        self.handle_worker_event(kind, sentinel)
                    self.check_worker_healthchecks()
                    self.kill_expired_retirements()
                    self.reconcile()
            finally:
                self.stopping = True
                # No more forks. Leave the last accept and close to workers;
                # shutdown() would also disable caller-owned fd:// sockets.
                for sock in self.sockets:
                    with suppress(OSError):
                        sock.close()
                # Before draining, not after, so the unit's published state
                # matches what the process is doing while it drains. This
                # reports state only -- it neither starts nor extends
                # `TimeoutStopSec`.
                notify_stopping()
                with suppress(OSError):
                    Event.SUPERVISOR_STOPPING.log('Shutting down supervisor')
                if self.parent_liveness_fd is not None:
                    with suppress(KeyError):
                        self.selector.unregister(self.parent_liveness_fd)
                self.wait_for_retired_workers(wakeup.read_fd)
                with suppress(KeyError):
                    self.selector.unregister(wakeup.read_fd)
                self.selector.close()

                self.signal_wakeup = None


def serve_with_supervisor(
    app: Application | Factory | ImportSettings,
    config: Config,
    *,
    pid_fd: int | None = None,
) -> None:
    set_format(config.log_format)
    if sys.platform == 'win32':
        raise NotImplementedError('worker supervisor mode is not supported on Windows')

    from h2corn._server import (
        load_env_file,
        load_tls_material,
        resolve_process_identity,
    )

    # Strip before any application import: workers inherit the cleaned env.
    parent_liveness_fd = take_reload_parent_liveness_fd()

    identity = resolve_process_identity(config)
    # An env file holds a deployment's secrets and is routinely readable only
    # by the starting user, so it is read here rather than in a worker that
    # has already dropped to an unprivileged identity. Applying it to this
    # process's environment is what every forked worker inherits, and
    # clearing the setting is what stops a worker reopening the file.
    if isinstance(app, ImportSettings) and app.env_file is not None:
        load_env_file(app.env_file)
        app = replace(app, env_file=None)
    # Read PEM and build the acceptor once, while the supervisor still holds
    # the starting user's privileges: every forked worker reuses the same
    # prepared state and none of them reopen a key they may no longer read.
    from h2corn._lib import emit_banner, prepare_config

    prepared_config = prepare_config(config, load_tls_material(config))
    with bound_sockets(config, socket_owner=(identity.uid, identity.gid)) as leases:
        sockets = tuple(sock for lease in leases if (sock := lease.socket) is not None)
        if len(sockets) != len(leases):
            raise RuntimeError('listener already transferred before serve')
        # Banner shows the RESOLVED addresses (meaningful when binding port 0).
        emit_banner(
            bound_addresses(sockets),
            prepared_config,
        )
        supervisor = _Supervisor(
            app=app,
            config=config,
            sockets=sockets,
            identity=identity,
            prepared_config=prepared_config,
            pid_fd=pid_fd,
            parent_liveness_fd=parent_liveness_fd,
        )
        try:
            supervisor.run()
        finally:
            if parent_liveness_fd is not None:
                with suppress(OSError):
                    os.close(parent_liveness_fd)

        if supervisor.fatal_error is not None:
            Event.SUPERVISOR_FAILED.log('{detail}', detail=supervisor.fatal_error)
            raise SystemExit(1)

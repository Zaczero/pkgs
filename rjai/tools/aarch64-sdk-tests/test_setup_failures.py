"""Exercise setup replay, failure preservation, deadlines, and child cleanup."""

from __future__ import annotations

import argparse
import ctypes
import fcntl
import hashlib
import importlib.util
import inspect
import os
import select
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SETUP = ROOT / 'tools/setup-aarch64.sh'
DEFAULT_DESTINATION = ROOT / 'target/aarch64-environment'
OUTSIDE_REPOSITORY = Path(tempfile.gettempdir())
TreeSnapshot = tuple[tuple[str, str, int], ...]
PublishedSnapshot = tuple[str, str, TreeSnapshot, TreeSnapshot]
LIBC = ctypes.CDLL(None, use_errno=True)
PIDFD_OPEN = getattr(LIBC, 'pidfd_open', None)
PIDFD_SEND_SIGNAL = getattr(LIBC, 'pidfd_send_signal', None)
if PIDFD_OPEN is not None:
    PIDFD_OPEN.argtypes = (ctypes.c_int, ctypes.c_uint)
    PIDFD_OPEN.restype = ctypes.c_int
if PIDFD_SEND_SIGNAL is not None:
    PIDFD_SEND_SIGNAL.argtypes = (
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint,
    )
    PIDFD_SEND_SIGNAL.restype = ctypes.c_int


def snapshot(generation: Path) -> TreeSnapshot:
    entries: list[tuple[str, str, int]] = []
    entries.append((
        '.',
        'directory',
        stat.S_IMODE(generation.lstat().st_mode),
    ))
    for directory, subdirectories, files in os.walk(generation, followlinks=False):
        base = Path(directory)
        for name in sorted(subdirectories + files):
            item = base / name
            metadata = item.lstat()
            mode = stat.S_IMODE(metadata.st_mode)
            if item.is_symlink():
                value = f'symlink:{os.readlink(item)}'
            elif item.is_file():
                value = f'file:{hashlib.sha256(item.read_bytes()).hexdigest()}'
            else:
                value = 'directory'
            entries.append((str(item.relative_to(generation)), value, mode))
    return tuple(entries)


def published_snapshot(
    destination: Path,
) -> PublishedSnapshot:
    if not destination.is_symlink():
        raise RuntimeError(
            f'{destination} is not a published SDK; run tools/setup-aarch64.sh first'
        )
    target_text = os.readlink(destination)
    generation = destination.resolve(strict=True)
    manifest = generation / 'sdk.json'
    if not manifest.is_file():
        raise RuntimeError(f'published SDK has no manifest: {manifest}')
    generations = destination.parent / f'.{destination.name}.generations'
    return target_text, str(generation), snapshot(generation), snapshot(generations)


def invoke(
    destination: Path,
    environment: dict[str, str],
    *arguments: str,
    timeout: float = 40,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(SETUP), '--destination', str(destination), *arguments],
        cwd=OUTSIDE_REPOSITORY,
        env=environment,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def require_failure(
    name: str,
    result: subprocess.CompletedProcess[str],
    expected_message: str,
    baseline: PublishedSnapshot,
    destination: Path,
) -> None:
    if result.returncode == 0:
        raise AssertionError(f'{name} unexpectedly succeeded')
    if result.stdout:
        raise AssertionError(f'{name} wrote to stdout: {result.stdout!r}')
    if expected_message not in result.stderr:
        raise AssertionError(
            f'{name} did not explain {expected_message!r}\n{result.stderr}'
        )
    if published_snapshot(destination) != baseline:
        raise AssertionError(f'{name} changed the previously published SDK')
    print(f'PASS {name}: status={result.returncode}; SDK unchanged')


def write_command(directory: Path, name: str, source: str) -> Path:
    command = directory / name
    command.write_text(source, encoding='utf-8')
    command.chmod(0o755)
    return command


def fixture_environment(base: dict[str, str], directory: Path) -> dict[str, str]:
    environment = base.copy()
    environment['PATH'] = f'{directory}{os.pathsep}{base.get("PATH", "")}'
    return environment


def open_pidfd(pid: int) -> int:
    if PIDFD_OPEN is None:
        raise RuntimeError(
            'the Linux libc pidfd_open API is required for child controls'
        )
    descriptor = PIDFD_OPEN(pid, 0)
    if descriptor < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return descriptor


def signal_pidfd(descriptor: int, signum: int) -> None:
    if PIDFD_SEND_SIGNAL is None:
        raise RuntimeError(
            'the Linux libc pidfd_send_signal API is required for child cleanup'
        )
    if PIDFD_SEND_SIGNAL(descriptor, signum, None, 0) < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def wait_for_pidfd_exit(descriptor: int, timeout: float = 3.0) -> None:
    ready, _, _ = select.select([descriptor], [], [], timeout)
    if not ready:
        raise AssertionError('setup left a child process running')


def collect_process_output(
    process: subprocess.Popen[str], pidfd: int, timeout: float
) -> tuple[str, str]:
    deadline = time.monotonic() + timeout
    outputs = [bytearray(), bytearray()]
    streams: dict[int, tuple[object, int]] = {}
    for index, stream in enumerate((process.stdout, process.stderr)):
        if stream is not None and not stream.closed:
            descriptor = stream.fileno()
            os.set_blocking(descriptor, False)
            streams[descriptor] = (stream, index)

    exited = pidfd_is_ready(pidfd)
    while streams or not exited:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(process.args, timeout)
        ready, _, _ = select.select([pidfd, *streams], [], [], remaining)
        if not ready:
            raise subprocess.TimeoutExpired(process.args, timeout)
        if pidfd in ready:
            exited = True
        for descriptor in ready:
            if descriptor == pidfd:
                continue
            try:
                data = os.read(descriptor, 65536)
            except BlockingIOError:
                continue
            stream, index = streams[descriptor]
            if data:
                outputs[index].extend(data)
            else:
                stream.close()
                del streams[descriptor]

    process.wait()
    decoded = []
    for index, stream in enumerate((process.stdout, process.stderr)):
        if stream is None:
            decoded.append('')
        else:
            decoded.append(
                outputs[index].decode(stream.encoding or 'utf-8', errors='replace')
            )
    return decoded[0], decoded[1]


def read_fifo_record(
    fifo_fd: int,
    pending: bytearray,
    setup_pidfd: int,
    setup: subprocess.Popen[str],
    timeout: float = 10.0,
) -> bytes:
    deadline = time.monotonic() + timeout
    while b'\n' not in pending:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                'Nix fixture did not report readiness before the deadline'
            )
        ready, _, _ = select.select([fifo_fd, setup_pidfd], [], [], remaining)
        if fifo_fd not in ready:
            if setup_pidfd in ready:
                raise RuntimeError('Nix fixture exited before its readiness record')
            raise RuntimeError(
                'Nix fixture did not report readiness before the deadline'
            )
        try:
            record = os.read(fifo_fd, 128)
        except BlockingIOError:
            continue
        if not record:
            if pidfd_is_ready(setup_pidfd):
                raise RuntimeError('Nix fixture exited before its readiness record')
            raise RuntimeError('Nix fixture closed its readiness pipe')
        pending.extend(record)
    line, _, rest = pending.partition(b'\n')
    pending[:] = rest
    return line


def pidfd_is_ready(descriptor: int) -> bool:
    return bool(select.select([descriptor], [], [], 0)[0])


def stop_fixture(
    setup: subprocess.Popen[str],
    fifo_fd: int,
    fifo_path: Path,
    pids: list[int],
    descriptors: list[int],
) -> None:
    try:
        try:
            setup.send_signal(signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            if descriptors:
                collect_process_output(setup, descriptors[0], timeout=5)
            else:
                setup.wait(timeout=5)
        except subprocess.TimeoutExpired:
            if len(pids) > 1:
                try:
                    os.killpg(pids[1], signal.SIGKILL)
                except ProcessLookupError:
                    pass
            for descriptor in descriptors:
                if not pidfd_is_ready(descriptor):
                    try:
                        signal_pidfd(descriptor, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            setup.kill()
            if descriptors:
                collect_process_output(setup, descriptors[0], timeout=5)
            else:
                setup.wait()

        if len(pids) > 1 and any(
            not pidfd_is_ready(descriptor) for descriptor in descriptors[1:]
        ):
            try:
                os.killpg(pids[1], signal.SIGKILL)
            except ProcessLookupError:
                pass
        for descriptor in descriptors:
            if not pidfd_is_ready(descriptor):
                try:
                    signal_pidfd(descriptor, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            wait_for_pidfd_exit(descriptor)
    finally:
        os.close(fifo_fd)
        for descriptor in descriptors:
            os.close(descriptor)
        fifo_path.unlink(missing_ok=True)


def launch_fixture_setup(
    destination: Path,
    environment: dict[str, str],
    fifo_path: Path,
    *arguments: str,
) -> tuple[subprocess.Popen[str], int, list[int], list[int]]:
    os.mkfifo(fifo_path, 0o600)
    try:
        fifo_fd = os.open(fifo_path, os.O_RDWR | os.O_NONBLOCK)
    except BaseException:
        fifo_path.unlink(missing_ok=True)
        raise
    process: subprocess.Popen[str] | None = None
    pids: list[int] = []
    descriptors: list[int] = []
    fixture_group: int | None = None
    try:
        process = subprocess.Popen(
            [str(SETUP), '--destination', str(destination), *arguments],
            cwd=OUTSIDE_REPOSITORY,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        pids.append(process.pid)
        descriptors.append(open_pidfd(process.pid))
        pending = bytearray()

        fixture_group = int(read_fifo_record(fifo_fd, pending, descriptors[0], process))
        fixture_group_pidfd = open_pidfd(fixture_group)
        pids.append(fixture_group)
        descriptors.append(fixture_group_pidfd)

        child = int(read_fifo_record(fifo_fd, pending, descriptors[0], process))
        pids.append(child)
        descriptors.append(open_pidfd(child))
    except BaseException:
        if fixture_group is not None:
            try:
                os.killpg(fixture_group, signal.SIGKILL)
            except ProcessLookupError:
                pass
        if process is not None:
            stop_fixture(process, fifo_fd, fifo_path, pids, descriptors)
        else:
            os.close(fifo_fd)
            fifo_path.unlink(missing_ok=True)
        raise
    return process, fifo_fd, pids, descriptors


def hanging_nix(fifo_path: Path) -> str:
    return f"""#!{sys.executable}
import os
import subprocess
import sys
if len(sys.argv) > 1 and sys.argv[1] == "eval":
    ready = os.open({str(fifo_path)!r}, os.O_WRONLY)
    os.write(ready, f"{{os.getpid()}}\\n".encode())
    child = subprocess.Popen([sys.executable, "-c", "import signal; signal.pause()"])
    os.write(ready, f"{{child.pid}}\\n".encode())
    os.close(ready)
    child.wait()
else:
    raise SystemExit("unexpected Nix fixture invocation")
"""


def read_process_blocked_mask(pid: int) -> int:
    status = Path(f'/proc/{pid}/status').read_text(encoding='ascii')
    return int(
        next(
            line.split()[1]
            for line in status.splitlines()
            if line.startswith('SigBlk:')
        ),
        16,
    )


def load_setup_helper():
    spec = importlib.util.spec_from_file_location(
        'setup_aarch64', ROOT / 'tools/setup-aarch64.py'
    )
    if spec is None or spec.loader is None:
        raise RuntimeError(
            'cannot load the SDK setup helper for its spawn-boundary control'
        )
    setup = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(setup)
    return setup


def spawn_boundary_control() -> None:
    setup = load_setup_helper()
    previous_handlers = {
        signum: signal.getsignal(signum) for signum in setup.HANDLED_SIGNALS
    }
    previous_timer = signal.getitimer(signal.ITIMER_REAL)
    original_popen = subprocess.Popen
    original_fork_exec = subprocess._fork_exec
    original_stop = setup.stop_process_group
    old_trace = sys.gettrace()
    original_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    expected_mask = sum(1 << (int(signum) - 1) for signum in original_mask)
    run_source, run_start = inspect.getsourcelines(setup.run)
    clear_spawning_line = next(
        run_start + index
        for index, line in enumerate(run_source)
        if line.strip() == 'SPAWNING = False'
    )
    drain_signal_line = next(
        run_start + index
        for index, line in enumerate(run_source)
        if line.strip() == 'raise_deferred_signal()'
    )

    def reset_setup_state() -> None:
        setup.ABORTING = False
        setup.COMMITTED = False
        setup.SPAWNING = False
        setup.DEFERRED_SIGNAL = None

    def execute_case(
        name: str,
        *,
        injection: str,
        expected_signum: int = signal.SIGTERM,
        first_signal: int | None = None,
        repeated_cleanup_signals: bool = False,
    ) -> None:
        reset_setup_state()
        setup.install_deadline(10)
        spawned: dict[str, object] = {}
        fired_trace_lines: set[int] = set()
        trace_observations: dict[int, tuple[bool, int | None, bool]] = {}

        def tracked_popen(*args: object, **kwargs: object) -> subprocess.Popen[str]:
            if injection == 'before_popen':
                setup.handle_signal_number(signal.SIGTERM)
            if first_signal is not None:
                setup.handle_signal_number(first_signal)
            child = original_popen(*args, **kwargs)
            spawned['process'] = child
            spawned['pidfd'] = open_pidfd(child.pid)
            spawned['blocked_signals'] = read_process_blocked_mask(child.pid)
            if injection == 'popen_return':
                os.kill(os.getpid(), signal.SIGTERM)
            return child

        def trace_spawn_boundaries(frame, event, _argument):
            if frame.f_code is setup.run.__code__ and event == 'line':
                signum = None
                if (
                    injection == 'after_assignment'
                    and frame.f_lineno == clear_spawning_line
                ):
                    signum = signal.SIGTERM
                elif (
                    injection in ('after_clear', 'first_pending_after_clear')
                    and frame.f_lineno == drain_signal_line
                ):
                    signum = (
                        signal.SIGHUP
                        if injection == 'first_pending_after_clear'
                        else signal.SIGTERM
                    )
                if signum is not None and frame.f_lineno not in fired_trace_lines:
                    fired_trace_lines.add(frame.f_lineno)
                    trace_observations[frame.f_lineno] = (
                        setup.SPAWNING,
                        setup.DEFERRED_SIGNAL,
                        'process' in spawned,
                    )
                    setup.handle_signal_number(signum)
            return trace_spawn_boundaries

        setup.stop_process_group = original_stop
        if repeated_cleanup_signals:

            def stop_after_repeated_signals(child):
                setup.handle_signal_number(signal.SIGINT)
                setup.handle_signal_number(signal.SIGALRM)
                original_stop(child)

            setup.stop_process_group = stop_after_repeated_signals

        subprocess.Popen = tracked_popen
        sys.settrace(trace_spawn_boundaries)
        caught: BaseException | None = None
        try:
            setup.run(
                [
                    sys.executable,
                    '-c',
                    'import signal; signal.pause()',
                ],
                label=f'checking deferred cancellation: {name}',
                capture=True,
            )
        # Capture unexpected failures so the child can be checked and reaped.
        except BaseException as error:
            caught = error
        finally:
            sys.settrace(old_trace)
            subprocess.Popen = original_popen
            setup.stop_process_group = original_stop

        child = spawned.get('process')
        child_pidfd = spawned.get('pidfd')
        failure: BaseException | None = None
        try:
            assert isinstance(caught, setup.SetupInterruptedError), (
                f'{name} returned the wrong result: {caught!r}'
            )
            if signal.Signals(expected_signum).name not in str(caught):
                raise AssertionError(
                    f'{name} reported the wrong first signal: {caught}'
                ) from caught
            if injection == 'after_assignment' and trace_observations.get(
                clear_spawning_line
            ) != (True, None, True):
                raise AssertionError(
                    'the after-assignment signal did not arrive with a stored Popen handle'
                )
            if injection == 'after_clear' and trace_observations.get(
                drain_signal_line
            ) != (False, None, True):
                raise AssertionError(
                    'the post-clear signal did not arrive with the Popen handle owned'
                )
            if injection == 'first_pending_after_clear' and trace_observations.get(
                drain_signal_line
            ) != (False, signal.SIGTERM, True):
                raise AssertionError(
                    'a later post-clear signal displaced the first deferred signal'
                )
            assert isinstance(child, subprocess.Popen), (
                f'{name} did not retain the spawned child'
            )
            assert isinstance(child_pidfd, int), (
                f'{name} did not retain the spawned child pidfd'
            )
            if spawned.get('blocked_signals') != expected_mask:
                raise AssertionError(
                    f'{name} changed the child signal mask inherited from its parent'
                )
            if setup.DEFERRED_SIGNAL is not None:
                raise AssertionError(f'{name} left a deferred signal pending')
            if child.returncode is None or not pidfd_is_ready(child_pidfd):
                raise AssertionError(
                    f'{name} returned without killing and reaping its child'
                )
        except BaseException as error:
            failure = error
        finally:
            try:
                if isinstance(child, subprocess.Popen) and child.returncode is None:
                    original_stop(child)
            finally:
                try:
                    if isinstance(child_pidfd, int):
                        if not pidfd_is_ready(child_pidfd):
                            try:
                                signal_pidfd(child_pidfd, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                            wait_for_pidfd_exit(child_pidfd)
                        os.close(child_pidfd)
                finally:
                    if isinstance(child, subprocess.Popen):
                        for stream in (child.stdout, child.stderr):
                            if stream is not None:
                                stream.close()
        if failure is not None:
            raise failure
        try:
            print(f'PASS spawn ownership: {name}; child was killed and reaped')
        except BrokenPipeError:
            pass

    try:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        setup.install_deadline(10)

        reset_setup_state()
        old_child: subprocess.Popen[str] | None = None
        old_child_pidfd: int | None = None

        def raising_handler(signum: int, _frame: object) -> None:
            raise setup.SetupInterruptedError(
                f'cancelled by {signal.Signals(signum).name}'
            )

        def old_immediate_raise(
            *args: object, **kwargs: object
        ) -> subprocess.Popen[str]:
            nonlocal old_child, old_child_pidfd
            old_child = original_popen(*args, **kwargs)
            old_child_pidfd = open_pidfd(old_child.pid)
            os.kill(os.getpid(), signal.SIGTERM)
            return old_child

        signal.signal(signal.SIGTERM, raising_handler)
        subprocess.Popen = old_immediate_raise
        leaked = False
        try:
            child_before_assignment = None
            try:
                child_before_assignment = subprocess.Popen(
                    [
                        sys.executable,
                        '-c',
                        'import signal; signal.pause()',
                    ],
                    start_new_session=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
            except setup.SetupInterruptedError:
                pass
            if child_before_assignment is not None:
                raise AssertionError(
                    'old negative control unexpectedly acquired ownership'
                )
            if old_child_pidfd is None or old_child is None:
                raise AssertionError('old negative control did not create its child')
            leaked = not pidfd_is_ready(old_child_pidfd)
            if not leaked:
                raise AssertionError(
                    'old immediate-raise control did not reproduce the leak'
                )
            print(
                'PASS old-control red: immediate handler leaves the returned child unowned'
            )
        finally:
            subprocess.Popen = original_popen
            if old_child is not None and old_child_pidfd is not None:
                if not pidfd_is_ready(old_child_pidfd):
                    try:
                        signal_pidfd(old_child_pidfd, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    wait_for_pidfd_exit(old_child_pidfd)
                old_child.wait()
                if old_child.stdout is not None:
                    old_child.stdout.close()
                if old_child.stderr is not None:
                    old_child.stderr.close()
                os.close(old_child_pidfd)

        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)

        execute_case('signal before Popen', injection='before_popen')
        execute_case(
            'signal at Popen return before assignment', injection='popen_return'
        )
        execute_case(
            'signal after assignment before SPAWNING clears',
            injection='after_assignment',
        )
        execute_case(
            'signal after SPAWNING clears before drain',
            injection='after_clear',
        )
        execute_case(
            'first deferred signal survives a later signal after clear',
            injection='first_pending_after_clear',
            first_signal=signal.SIGTERM,
            expected_signum=signal.SIGTERM,
        )
        execute_case(
            'repeated signals during cleanup',
            injection='popen_return',
            repeated_cleanup_signals=True,
        )

        startup_pids: list[int] = []
        startup_pidfds: list[int] = []

        def track_startup_error_child(*args: object, **kwargs: object) -> int:
            pid = original_fork_exec(*args, **kwargs)
            startup_pids.append(pid)
            startup_pidfds.append(open_pidfd(pid))
            return pid

        def check_startup_failure(*, cancel_first: bool) -> None:
            reset_setup_state()
            setup.install_deadline(10)
            startup_pids.clear()
            startup_pidfds.clear()

            def missing_executable(
                *_args: object, **_kwargs: object
            ) -> subprocess.Popen[str]:
                if cancel_first:
                    setup.handle_signal_number(signal.SIGTERM)
                return original_popen(
                    ['/no/such/aarch64-setup-child'],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    start_new_session=True,
                )

            subprocess._fork_exec = track_startup_error_child
            subprocess.Popen = missing_executable
            failure: BaseException | None = None
            try:
                try:
                    setup.run(
                        [sys.executable, '-c', 'pass'],
                        label='checking Popen startup failure',
                        capture=True,
                    )
                except BaseException as error:
                    failure = error
            finally:
                subprocess.Popen = original_popen
                subprocess._fork_exec = original_fork_exec

            try:
                if not startup_pids or len(startup_pids) != len(startup_pidfds):
                    raise AssertionError(
                        'startup-error control did not observe its forked child'
                    )
                for pid, descriptor in zip(startup_pids, startup_pidfds, strict=True):
                    wait_for_pidfd_exit(descriptor)
                    try:
                        os.waitpid(pid, os.WNOHANG)
                    except ChildProcessError:
                        pass
                    else:
                        raise AssertionError(
                            f'Popen did not reap startup-error child {pid}'
                        )

                if cancel_first:
                    if not isinstance(
                        failure, setup.SetupInterruptedError
                    ) or not isinstance(failure.__cause__, FileNotFoundError):
                        raise AssertionError(
                            f'cancellation lost its startup error cause: {failure!r}'
                        )
                    print('PASS pending cancellation plus spawn error: child reaped')
                elif not isinstance(failure, setup.SetupError) or not isinstance(
                    failure.__cause__, FileNotFoundError
                ):
                    raise AssertionError(f'ordinary spawn error changed: {failure!r}')
                else:
                    print(
                        'PASS ordinary Popen startup failure: child reaped by CPython'
                    )
            finally:
                for descriptor in startup_pidfds:
                    if not pidfd_is_ready(descriptor):
                        try:
                            signal_pidfd(descriptor, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        wait_for_pidfd_exit(descriptor)
                    os.close(descriptor)

        check_startup_failure(cancel_first=False)
        check_startup_failure(cancel_first=True)

        reset_setup_state()
        deadline_pipe_read, deadline_pipe_write = os.pipe()
        deadline_wakeup_fd = -1
        wakeup_fd_installed = False
        delayed: dict[str, object] = {}

        def delay_return_after_deadline(
            *args: object, **kwargs: object
        ) -> subprocess.Popen[str]:
            child = original_popen(*args, **kwargs)
            delayed['process'] = child
            delayed['pidfd'] = open_pidfd(child.pid)
            delayed['blocked_signals'] = read_process_blocked_mask(child.pid)
            ready, _, _ = select.select([deadline_pipe_read], [], [], 5)
            if not ready:
                raise AssertionError(
                    'deadline signal did not wake blocked Popen return'
                )
            os.read(deadline_pipe_read, 64)
            if setup.DEFERRED_SIGNAL != signal.SIGALRM:
                raise AssertionError(
                    f'deadline was not deferred in Popen: {setup.DEFERRED_SIGNAL}'
                )
            if pidfd_is_ready(int(delayed['pidfd'])):
                raise AssertionError('controlled child exited before Popen returned')
            delayed['still_owned_by_fixture'] = True
            return child

        late_failure: BaseException | None = None
        try:
            os.set_blocking(deadline_pipe_write, False)
            deadline_wakeup_fd = signal.set_wakeup_fd(
                deadline_pipe_write, warn_on_full_buffer=False
            )
            wakeup_fd_installed = True
            setup.install_deadline(0.2)
            subprocess.Popen = delay_return_after_deadline
            try:
                setup.run(
                    [
                        sys.executable,
                        '-c',
                        'import signal; signal.pause()',
                    ],
                    label='checking a deadline delivered while Popen owns creation',
                    capture=True,
                )
            except BaseException as error:
                late_failure = error
        finally:
            subprocess.Popen = original_popen
            if wakeup_fd_installed:
                signal.set_wakeup_fd(deadline_wakeup_fd)

        delayed_process = delayed.get('process')
        delayed_pidfd = delayed.get('pidfd')
        try:
            assert isinstance(late_failure, setup.DeadlineExceededError), (
                f'late Popen return did not enforce the total deadline: '
                f'{late_failure!r}'
            )
            if 'exceeded the total setup deadline' not in str(late_failure):
                raise AssertionError(f'unclear deadline diagnostic: {late_failure}')
            assert isinstance(delayed_process, subprocess.Popen), (
                'deadline control did not retain its child process'
            )
            assert isinstance(delayed_pidfd, int), (
                'deadline control did not open its child pidfd'
            )
            if delayed.get('blocked_signals') != expected_mask:
                raise AssertionError('deadline control changed the child signal mask')
            if delayed_process.returncode is None or not pidfd_is_ready(delayed_pidfd):
                raise AssertionError('deadline control did not reap its owned child')
            print(
                'PASS delayed deadline: deferred during Popen, enforced on return, child reaped'
            )
        finally:
            try:
                if (
                    isinstance(delayed_process, subprocess.Popen)
                    and delayed_process.returncode is None
                ):
                    original_stop(delayed_process)
            finally:
                try:
                    if isinstance(delayed_pidfd, int):
                        if not pidfd_is_ready(delayed_pidfd):
                            try:
                                signal_pidfd(delayed_pidfd, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                            wait_for_pidfd_exit(delayed_pidfd)
                        os.close(delayed_pidfd)
                    if isinstance(delayed_process, subprocess.Popen):
                        for stream in (delayed_process.stdout, delayed_process.stderr):
                            if stream is not None:
                                stream.close()
                finally:
                    os.close(deadline_pipe_read)
                    os.close(deadline_pipe_write)
    finally:
        sys.settrace(old_trace)
        subprocess.Popen = original_popen
        subprocess._fork_exec = original_fork_exec
        setup.stop_process_group = original_stop
        setup.clear_deadline()
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        signal.setitimer(signal.ITIMER_REAL, *previous_timer)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--destination',
        type=Path,
        default=DEFAULT_DESTINATION,
        help='published SDK to protect during failure controls',
    )
    arguments = parser.parse_args()
    destination = arguments.destination.expanduser().absolute()
    baseline = published_snapshot(destination)
    base_environment = os.environ.copy()

    replay = invoke(
        destination,
        base_environment,
        '--timeout',
        '600',
        timeout=610,
    )
    if replay.returncode != 0:
        raise RuntimeError(f'SDK replay failed\n{replay.stderr}')
    if replay.stdout != f'{destination}\n':
        raise RuntimeError(
            f'setup stdout was not the single SDK path: {replay.stdout!r}'
        )
    if published_snapshot(destination) != baseline:
        raise RuntimeError('same-identity replay changed the SDK generation')
    print('PASS replay: current compiler controls ran; published generation unchanged')

    with tempfile.TemporaryDirectory(
        prefix='aarch64-unowned-destination-'
    ) as unowned_parent:
        unowned_file = Path(unowned_parent) / 'existing sdk'
        unowned_contents = b'owned by the caller\n'
        unowned_file.write_bytes(unowned_contents)
        result = invoke(unowned_file, base_environment)
        if result.returncode == 0 or result.stdout:
            raise AssertionError('setup accepted an existing unowned file destination')
        if 'refusing to replace existing non-symlink destination' not in result.stderr:
            raise AssertionError(
                f'unowned destination diagnostic missing:\n{result.stderr}'
            )
        if unowned_file.read_bytes() != unowned_contents:
            raise AssertionError('setup changed an existing unowned destination')
    print('PASS unowned destination: existing file bytes unchanged')

    lock_path = destination.parent / f'.{destination.name}.setup.lock'
    with lock_path.open('r+') as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            result = invoke(
                destination,
                base_environment,
                '--timeout',
                '1',
                timeout=10,
            )
            if result.returncode == 0 or result.stdout:
                raise AssertionError('setup ignored the destination lock deadline')
            if 'setup deadline expired' not in result.stderr:
                raise AssertionError(
                    f'lock deadline diagnostic missing:\n{result.stderr}'
                )
            if published_snapshot(destination) != baseline:
                raise AssertionError('lock timeout changed the published SDK')
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)
    print('PASS destination lock deadline: published SDK unchanged')

    missing_compiler = base_environment.copy()
    missing_compiler['JAI_CLANG'] = '/no/such/aarch64-clang'
    result = invoke(destination, missing_compiler)
    require_failure(
        'missing compiler',
        result,
        'JAI_CLANG',
        baseline,
        destination,
    )

    with tempfile.TemporaryDirectory(prefix='aarch64-setup-controls-') as temporary:
        scratch = Path(temporary)
        incompatible_compiler = write_command(
            scratch,
            'clang-incompatible',
            f"""#!{sys.executable}
import sys
if sys.argv[1:] == ["--version"]:
    print("clang version controlled-incompatible-fixture")
else:
    print("controlled compiler rejects the AArch64 probe", file=sys.stderr)
    raise SystemExit(1)
""",
        )
        incompatible_environment = base_environment.copy()
        incompatible_environment['JAI_CLANG'] = str(incompatible_compiler)
        result = invoke(destination, incompatible_environment)
        require_failure(
            'incompatible compiler',
            result,
            'set JAI_CLANG to an unwrapped Clang',
            baseline,
            destination,
        )

        real_nix = shutil.which('nix')
        if real_nix is None:
            raise RuntimeError('nix is required for the cache-failure fixture')
        write_command(
            scratch,
            'nix',
            f"""#!{sys.executable}
import json
import os
import subprocess
import sys
real_nix = {real_nix!r}
if len(sys.argv) > 1 and sys.argv[1] == "eval":
    result = subprocess.run([real_nix, *sys.argv[1:]], capture_output=True, text=True)
    if result.returncode:
        sys.stderr.write(result.stderr)
        raise SystemExit(result.returncode)
    identity = json.loads(result.stdout)
    identity["source"] = "/nix/store/00000000000000000000000000000000-cache-fixture"
    print(json.dumps(identity))
elif len(sys.argv) > 1 and sys.argv[1] == "build":
    print("controlled cache-miss fixture; no real cache outage", file=sys.stderr)
    raise SystemExit(1)
else:
    os.execv(real_nix, [real_nix, *sys.argv[1:]])
""",
        )
        cache_environment = fixture_environment(base_environment, scratch)
        result = invoke(destination, cache_environment)
        require_failure(
            'controlled cache-miss fixture (not a real cache outage)',
            result,
            'controlled cache-miss fixture; no real cache outage',
            baseline,
            destination,
        )
        if 'component nixpkgs from cache.nixos.org' not in result.stderr:
            raise AssertionError('cache failure did not name the missing component')
        timeout_fifo = scratch / 'timeout-readiness'
        write_command(scratch, 'nix', hanging_nix(timeout_fifo))
        timeout_environment = fixture_environment(base_environment, scratch)
        timeout_process, fifo_fd, pids, descriptors = launch_fixture_setup(
            destination,
            timeout_environment,
            timeout_fifo,
            '--timeout',
            '2',
        )
        try:
            stdout, stderr = collect_process_output(
                timeout_process, descriptors[0], timeout=10
            )
            if timeout_process.returncode == 0 or stdout:
                raise AssertionError(
                    'subprocess deadline did not preserve failure-only output'
                )
            if 'exceeded the total setup deadline' not in stderr:
                raise AssertionError(f'deadline diagnostic missing:\n{stderr}')
            if published_snapshot(destination) != baseline:
                raise AssertionError('subprocess deadline changed the published SDK')
            for descriptor in descriptors:
                wait_for_pidfd_exit(descriptor)
            print('PASS subprocess deadline: published SDK unchanged; children exited')
        finally:
            stop_fixture(timeout_process, fifo_fd, timeout_fifo, pids, descriptors)

        spawn_boundary_control()

        signal_fifo = scratch / 'signal-readiness'
        write_command(scratch, 'nix', hanging_nix(signal_fifo))
        signal_environment = fixture_environment(base_environment, scratch)
        process, fifo_fd, pids, descriptors = launch_fixture_setup(
            destination, signal_environment, signal_fifo, '--timeout', '600'
        )
        try:
            signal_pidfd(descriptors[0], signal.SIGTERM)
            stdout, stderr = collect_process_output(process, descriptors[0], timeout=10)
            if process.returncode == 0 or stdout:
                raise AssertionError(
                    f'SIGTERM did not produce a clean setup failure: '
                    f'status={process.returncode}, stdout={stdout!r}'
                )
            if 'cancelled by SIGTERM' not in stderr:
                raise AssertionError(f'SIGTERM diagnostic missing:\n{stderr}')
            if published_snapshot(destination) != baseline:
                raise AssertionError('SIGTERM changed the previously published SDK')
            for descriptor in descriptors:
                wait_for_pidfd_exit(descriptor)
            print(
                'PASS SIGTERM: published SDK unchanged; child process group has no live children'
            )
        finally:
            stop_fixture(process, fifo_fd, signal_fifo, pids, descriptors)

    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (AssertionError, OSError, RuntimeError, subprocess.TimeoutExpired) as error:
        print(f'setup failure controls: {error}', file=sys.stderr)
        raise SystemExit(1) from error

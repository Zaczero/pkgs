"""Process-group lifecycle controls for the staged LLD command owner."""

from __future__ import annotations

import ctypes
import hashlib
import importlib.util
import os
import pathlib
import select
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from unittest import mock

HARNESS_PATH = pathlib.Path(__file__).with_name('test-staged-lld.py')
SPEC = importlib.util.spec_from_file_location('staged_lld_harness', HARNESS_PATH)
HARNESS = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = HARNESS
SPEC.loader.exec_module(HARNESS)

LIBC = ctypes.CDLL(None, use_errno=True)
LIBC.pidfd_open.argtypes = (ctypes.c_int, ctypes.c_uint)
LIBC.pidfd_open.restype = ctypes.c_int
LIBC.pidfd_send_signal.argtypes = (
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_void_p,
    ctypes.c_uint,
)
LIBC.pidfd_send_signal.restype = ctypes.c_int


def pidfd_open(pid: int) -> int:
    if hasattr(os, 'pidfd_open'):
        return os.pidfd_open(pid)
    descriptor = LIBC.pidfd_open(pid, 0)
    if descriptor < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return descriptor


def pidfd_send_signal(descriptor: int, number: int) -> None:
    if LIBC.pidfd_send_signal(descriptor, number, None, 0) < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def pidfd_exited(descriptor: int, timeout_ms: int) -> bool:
    poller = select.poll()
    poller.register(descriptor, select.POLLIN | select.POLLHUP)
    return bool(poller.poll(timeout_ms))


class ProcessExitWitness:
    def __init__(self, socket_path: pathlib.Path, *, release_parent: bool = False):
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.socket.bind(str(socket_path))
        self.wake_read, self.wake_write = socket.socketpair()
        self.release_parent = release_parent
        self.ready = threading.Event()
        self.error: BaseException | None = None
        self.pid: int | None = None
        self.pidfd: int | None = None
        self.thread = threading.Thread(target=self._receive, daemon=True)
        self.thread.start()

    def _receive(self) -> None:
        try:
            readable, _, _ = select.select([self.socket, self.wake_read], [], [])
            if self.socket not in readable:
                self.wake_read.recv(1)
                return
            message_bytes = self.socket.recv(128)
            message = message_bytes.decode('ascii')
            child_pid, parent_pid = (int(value) for value in message.split())
            self.pidfd = pidfd_open(child_pid)
            self.pid = child_pid
            self.ready.set()
            if self.release_parent:
                os.kill(parent_pid, signal.SIGUSR1)
        except BaseException as error:  # report receiver failures to the test
            self.error = error
        finally:
            self.ready.set()

    def wait_until_ready(self, test: unittest.TestCase) -> None:
        test.assertTrue(
            self.ready.wait(timeout=3), 'descendant did not announce itself'
        )
        if self.error is not None:
            raise self.error

    def assert_exited(self, test: unittest.TestCase) -> None:
        self.wait_until_ready(test)
        assert self.pidfd is not None
        test.assertTrue(
            pidfd_exited(self.pidfd, 3000),
            f'descendant {self.pid} did not report process exit',
        )

    def close(self) -> None:
        cleanup_errors: list[BaseException] = []
        self.ready.wait(timeout=3)
        if self.thread.is_alive():
            try:
                self.wake_write.send(b'\x00')
            except OSError as error:
                cleanup_errors.append(error)
            try:
                self.thread.join(timeout=3)
            except BaseException as error:  # continue cleaning owned process
                cleanup_errors.append(error)
            if self.thread.is_alive():
                cleanup_errors.append(
                    AssertionError('process-exit witness did not stop')
                )

        try:
            if self.pidfd is not None and not pidfd_exited(self.pidfd, 0):
                signal_error = None
                try:
                    pidfd_send_signal(self.pidfd, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                except OSError as error:
                    signal_error = error
                if not pidfd_exited(self.pidfd, 3000):
                    cleanup_errors.append(
                        signal_error
                        or AssertionError(
                            f'owned process {self.pid} did not exit during cleanup'
                        )
                    )
        except BaseException as error:  # finish releasing owned witness resources
            cleanup_errors.append(error)
        try:
            if self.pidfd is not None:
                os.close(self.pidfd)
                self.pidfd = None
            self.socket.close()
            self.wake_read.close()
            self.wake_write.close()
        except BaseException as error:  # report witness release failures
            cleanup_errors.append(error)
        if cleanup_errors:
            raise AssertionError(
                'process-exit witness cleanup failed: '
                + '; '.join(str(error) for error in cleanup_errors)
            )


def announcing_process_source(
    socket_path: pathlib.Path,
    *,
    ignore_sigterm: bool,
    before_announce: str = '',
) -> str:
    signal_handler = (
        'signal.signal(signal.SIGTERM, signal.SIG_IGN); ' if ignore_sigterm else ''
    )
    return (
        'import os,signal,socket; '
        + signal_handler
        + before_announce
        + 'reporter=socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM); '
        + f"reporter.sendto(f'{{os.getpid()}} {{os.getppid()}}'.encode(), {str(socket_path)!r}); "
        + 'reporter.close(); '
        + 'signal.pause()'
    )


def descendant_source(socket_path: pathlib.Path) -> str:
    return announcing_process_source(socket_path, ignore_sigterm=True)


def tree_command(
    socket_path: pathlib.Path,
    *,
    inherit_output: bool,
    wait_for_release: bool = False,
) -> list[str]:
    stream = 'None' if inherit_output else 'subprocess.DEVNULL'
    parent_signal = (
        'signal.signal(signal.SIGUSR1, lambda *_: sys.exit(0)); '
        if wait_for_release
        else ''
    )
    parent_source = (
        'import signal,subprocess,sys; '
        + parent_signal
        + "sys.stdout.write('captured stdout\\n'); sys.stdout.flush(); "
        "sys.stderr.write('captured stderr\\n'); sys.stderr.flush(); "
        f"subprocess.Popen([sys.executable, '-c', {descendant_source(socket_path)!r}], "
        f'stdin=subprocess.DEVNULL, stdout={stream}, stderr={stream}); '
        'signal.pause()'
    )
    return [sys.executable, '-c', parent_source]


def communicate_after_ready(process, original_communicate, witness, test):
    def communicate(*arguments, **options):
        process.communicate = original_communicate
        witness.wait_until_ready(test)
        return original_communicate(*arguments, **options)

    return communicate


class StagedLldOrchestrationTests(unittest.TestCase):
    def test_shared_archive_runs_both_workflows_and_preserves_failures(self):
        outcomes = ((False, False), (True, False), (False, True), (True, True))
        for gnu_fails, coff_fails in outcomes:
            with self.subTest(gnu_fails=gnu_fails, coff_fails=coff_fails):
                self.check_shared_archive(gnu_fails, coff_fails)

    def check_shared_archive(self, gnu_fails, coff_fails):
        stages = []
        homes = []
        scratch = []
        coff = HARNESS.runpy.run_path(
            str(HARNESS_PATH.with_name('test-staged-lld-coff.py'))
        )
        accept_coff = coff['acceptance']

        def run(label, command, cwd, environment, timeout):
            if command[0] != str(HARNESS.STAGE_DIST):
                return subprocess.CompletedProcess(command, 0, '', '')
            _, destination, profile, archive_flag, archive = command
            self.assertEqual((profile, archive_flag), ('gate', '--archive'))
            home = pathlib.Path(destination)
            stages.append(home)
            (home / 'bin').mkdir(parents=True)
            lld = home / 'bin' / 'lld-linux'
            lld.write_bytes(HARNESS_PATH.read_bytes())
            lld.chmod(0o755)
            license_file = home / 'lib/jai/licenses/LLVM.txt'
            license_file.parent.mkdir(parents=True)
            license_file.write_bytes(b'license')
            with tarfile.open(archive, 'w:xz') as output:
                output.add(home, arcname=home.name)
            (home / 'not-in-archive').touch()
            return subprocess.CompletedProcess(command, 0, f'{home}\n', '')

        def gnu(root, home):
            homes.append(home)
            scratch.append(root)
            self.assertFalse(stages[0].exists())
            self.assertEqual(home.name, 'compiler-home-relocated')
            self.assertFalse((home / 'not-in-archive').exists())
            self.assertEqual(
                (home / 'bin/lld-linux').read_bytes(), HARNESS_PATH.read_bytes()
            )
            if gnu_fails:
                raise AssertionError('GNU failure')

        def coff_witness(root, home, cwd, environment):
            homes.append(home)
            self.assertNotEqual(root, scratch[0])
            self.assertFalse(root.is_relative_to(scratch[0]))
            self.assertTrue(cwd.is_relative_to(root))
            self.assertTrue(pathlib.Path(environment['TMPDIR']).is_relative_to(root))
            if coff_fails:
                raise AssertionError('COFF failure')

        with (
            mock.patch.object(sys, 'argv', [str(HARNESS_PATH), '--with-coff']),
            mock.patch.object(HARNESS, 'run', side_effect=run),
            mock.patch.object(HARNESS, 'stage_failure_controls'),
            mock.patch.object(HARNESS.shutil, 'which', return_value=str(HARNESS_PATH)),
            mock.patch.object(
                HARNESS, 'LLVM_LICENSE_SHA256', hashlib.sha256(b'license').hexdigest()
            ),
            mock.patch.object(HARNESS, 'run_public_workflows', side_effect=gnu),
            mock.patch.object(HARNESS.runpy, 'run_path', return_value=coff),
            mock.patch.dict(
                accept_coff.__globals__,
                {
                    'stage_compiler_home': mock.Mock(
                        side_effect=AssertionError('second stage')
                    ),
                    'check_c_oracle_controls': mock.Mock(),
                    'run_jai_witness': coff_witness,
                },
            ),
        ):
            self.assertEqual(HARNESS.main(), int(gnu_fails or coff_fails))
        self.assertEqual(len(stages), 1)
        self.assertEqual(len(homes), 2)
        self.assertEqual(homes[0], homes[1])


class StagedLldRunnerTests(unittest.TestCase):
    def test_timeout_terminates_closed_output_descendant_and_keeps_streams(self):
        temporary = tempfile.TemporaryDirectory(prefix='staged-lld-closed-')
        self.addCleanup(temporary.cleanup)
        root = pathlib.Path(temporary.name)
        witness = ProcessExitWitness(root / 'descendant.sock')
        self.addCleanup(witness.close)
        original_popen = subprocess.Popen

        def start(*arguments, **options):
            process = original_popen(*arguments, **options)
            process.communicate = communicate_after_ready(
                process,
                process.communicate,
                witness,
                self,
            )
            return process

        with (
            mock.patch.object(HARNESS.subprocess, 'Popen', side_effect=start),
            self.assertRaises(AssertionError) as raised,
        ):
            HARNESS.run(
                'closed-output descendant',
                tree_command(root / 'descendant.sock', inherit_output=False),
                root,
                os.environ.copy(),
                timeout=1,
            )
        error = raised.exception
        self.assertIsInstance(error.__cause__, subprocess.TimeoutExpired)
        self.assertIn('closed-output descendant', str(error))
        self.assertEqual(error.stdout, 'captured stdout\n')
        self.assertEqual(error.stderr, 'captured stderr\n')
        witness.assert_exited(self)

    def test_timeout_drains_inherited_output_descendant(self):
        temporary = tempfile.TemporaryDirectory(prefix='staged-lld-inherited-')
        self.addCleanup(temporary.cleanup)
        root = pathlib.Path(temporary.name)
        witness = ProcessExitWitness(root / 'descendant.sock')
        self.addCleanup(witness.close)
        original_popen = subprocess.Popen

        def start(*arguments, **options):
            process = original_popen(*arguments, **options)
            process.communicate = communicate_after_ready(
                process,
                process.communicate,
                witness,
                self,
            )
            return process

        with (
            mock.patch.object(HARNESS.subprocess, 'Popen', side_effect=start),
            self.assertRaises(AssertionError) as raised,
        ):
            HARNESS.run(
                'inherited-output descendant',
                tree_command(root / 'descendant.sock', inherit_output=True),
                root,
                os.environ.copy(),
                timeout=1,
            )
        error = raised.exception
        self.assertIsInstance(error.__cause__, subprocess.TimeoutExpired)
        self.assertEqual(error.stdout, 'captured stdout\n')
        self.assertEqual(error.stderr, 'captured stderr\n')
        witness.assert_exited(self)

    def test_success_terminates_closed_output_descendant(self):
        temporary = tempfile.TemporaryDirectory(prefix='staged-lld-success-')
        self.addCleanup(temporary.cleanup)
        root = pathlib.Path(temporary.name)
        witness = ProcessExitWitness(
            root / 'descendant.sock',
            release_parent=True,
        )
        self.addCleanup(witness.close)
        result = HARNESS.run(
            'successful parent with a background descendant',
            tree_command(
                root / 'descendant.sock',
                inherit_output=False,
                wait_for_release=True,
            ),
            root,
            os.environ.copy(),
            timeout=5,
        )
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout, 'captured stdout\n')
        self.assertEqual(result.stderr, 'captured stderr\n')
        witness.assert_exited(self)

    def test_nonzero_command_result_and_streams_are_unchanged(self):
        with tempfile.TemporaryDirectory(prefix='staged-lld-exit-') as directory:
            root = pathlib.Path(directory)
            result = HARNESS.run(
                'ordinary nonzero command',
                [
                    sys.executable,
                    '-c',
                    "import sys; print('stdout'); print('stderr', file=sys.stderr); sys.exit(17)",
                ],
                root,
                os.environ.copy(),
                timeout=5,
            )
            self.assertEqual(result.returncode, 17)
            self.assertEqual(result.stdout, 'stdout\n')
            self.assertEqual(result.stderr, 'stderr\n')

    def test_cleanup_failure_retains_nonzero_command_result(self):
        with tempfile.TemporaryDirectory(prefix='staged-lld-result-') as directory:
            root = pathlib.Path(directory)

            def reject_cleanup(_process_group: int, _number: int) -> None:
                raise PermissionError('injected cleanup failure')

            with (
                mock.patch('os.killpg', side_effect=reject_cleanup),
                self.assertRaises(AssertionError) as raised,
            ):
                HARNESS.run(
                    'nonzero command with cleanup failure',
                    [
                        sys.executable,
                        '-c',
                        (
                            "import sys; print('command stdout'); "
                            "print('command stderr', file=sys.stderr); sys.exit(17)"
                        ),
                    ],
                    root,
                    os.environ.copy(),
                    timeout=5,
                )
            error = raised.exception
            self.assertEqual(error.result.returncode, 17)
            self.assertEqual(error.result.stdout, 'command stdout\n')
            self.assertEqual(error.result.stderr, 'command stderr\n')
            self.assertIsInstance(error.__cause__, PermissionError)
            self.assertIn('injected cleanup failure', str(error.__cause__))

    def test_post_acquisition_exception_terminates_and_reaps_child(self):
        temporary = tempfile.TemporaryDirectory(prefix='staged-lld-failure-')
        self.addCleanup(temporary.cleanup)
        root = pathlib.Path(temporary.name)
        witness = ProcessExitWitness(root / 'child.sock')
        self.addCleanup(witness.close)
        child_source = announcing_process_source(
            root / 'child.sock',
            ignore_sigterm=False,
            before_announce="print('before failure', flush=True); ",
        )

        def fail_after_ready(process, original_communicate):
            def fail(*_arguments, **_options):
                process.communicate = original_communicate
                witness.wait_until_ready(self)
                raise RuntimeError('injected post-acquisition failure')

            return fail

        original_popen = subprocess.Popen
        process_holder: list[subprocess.Popen[str]] = []

        def start(*arguments, **options):
            process = original_popen(*arguments, **options)
            process_holder.append(process)
            process.communicate = fail_after_ready(process, process.communicate)
            return process

        with (
            mock.patch.object(HARNESS.subprocess, 'Popen', side_effect=start),
            self.assertRaisesRegex(
                RuntimeError, 'injected post-acquisition failure'
            ) as raised,
        ):
            HARNESS.run(
                'post-acquisition exception',
                [sys.executable, '-c', child_source],
                root,
                os.environ.copy(),
                timeout=5,
            )
        self.assertEqual(raised.exception.stdout, 'before failure\n')
        self.assertEqual(process_holder[0].returncode, -signal.SIGTERM)
        witness.assert_exited(self)

    def test_post_acquisition_interrupt_terminates_and_reaps_child(self):
        temporary = tempfile.TemporaryDirectory(prefix='staged-lld-interrupt-')
        self.addCleanup(temporary.cleanup)
        root = pathlib.Path(temporary.name)
        witness = ProcessExitWitness(root / 'child.sock')
        self.addCleanup(witness.close)
        child_source = announcing_process_source(
            root / 'child.sock',
            ignore_sigterm=False,
        )
        process_holder: list[subprocess.Popen[str]] = []
        original_popen = subprocess.Popen

        def start(*arguments, **options):
            process = original_popen(*arguments, **options)
            process_holder.append(process)
            original_communicate = process.communicate

            def interrupt(*_arguments, **_options):
                process.communicate = original_communicate
                witness.wait_until_ready(self)
                # Background shells can start the test runner with SIGINT ignored.
                previous = signal.signal(signal.SIGINT, signal.default_int_handler)
                try:
                    signal.raise_signal(signal.SIGINT)
                finally:
                    signal.signal(signal.SIGINT, previous)

            process.communicate = interrupt
            return process

        with (
            mock.patch.object(HARNESS.subprocess, 'Popen', side_effect=start),
            self.assertRaises(KeyboardInterrupt),
        ):
            HARNESS.run(
                'post-acquisition interruption',
                [sys.executable, '-c', child_source],
                root,
                os.environ.copy(),
                timeout=5,
            )
        self.assertEqual(process_holder[0].returncode, -signal.SIGTERM)
        witness.assert_exited(self)

    def test_timeout_preserves_primary_and_cleanup_failures(self):
        temporary = tempfile.TemporaryDirectory(prefix='staged-lld-cleanup-')
        self.addCleanup(temporary.cleanup)
        root = pathlib.Path(temporary.name)
        witness = ProcessExitWitness(root / 'child.sock')
        self.addCleanup(witness.close)
        child_source = announcing_process_source(
            root / 'child.sock',
            ignore_sigterm=False,
            before_announce=(
                "import sys; print('primary stdout', flush=True); "
                "print('primary stderr', file=sys.stderr, flush=True); "
            ),
        )
        original_popen = subprocess.Popen
        original_killpg = os.killpg

        def start(*arguments, **options):
            process = original_popen(*arguments, **options)
            process.communicate = communicate_after_ready(
                process,
                process.communicate,
                witness,
                self,
            )
            return process

        def kill_then_report_failure(process_group: int, number: int) -> None:
            try:
                original_killpg(process_group, number)
            except ProcessLookupError:
                pass
            if number == signal.SIGKILL:
                raise PermissionError('injected cleanup failure')

        with (
            mock.patch.object(HARNESS.subprocess, 'Popen', side_effect=start),
            mock.patch('os.killpg', side_effect=kill_then_report_failure),
            self.assertRaises(AssertionError) as raised,
        ):
            HARNESS.run(
                'primary timeout with cleanup failure',
                [sys.executable, '-c', child_source],
                root,
                os.environ.copy(),
                timeout=1,
            )
        error = raised.exception
        self.assertIsInstance(error.__cause__, subprocess.TimeoutExpired)
        self.assertEqual(error.command[0], sys.executable)
        self.assertEqual(error.stdout, 'primary stdout\n')
        self.assertEqual(error.stderr, 'primary stderr\n')
        self.assertEqual(len(error.cleanup_errors), 1)
        self.assertIsInstance(error.cleanup_errors[0], PermissionError)
        self.assertIn('injected cleanup failure', str(error.cleanup_errors[0]))
        witness.assert_exited(self)


if __name__ == '__main__':
    unittest.main()

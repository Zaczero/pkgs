"""Exercise the POSIX supervisor's shutdown paths with a real, idle worker."""

import os
import signal
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from tests._support import HANG_BOUND, gil_is_disabled

pytestmark = pytest.mark.skipif(sys.platform == 'win32', reason='POSIX supervisor')


def _run(script: str, *args: str) -> tuple[str, str]:
    with subprocess.Popen(
        [sys.executable, '-c', textwrap.dedent(script), *args],
        start_new_session=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=HANG_BOUND)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            raise
        assert process.returncode == 0, stderr
        return stdout, stderr


@pytest.mark.parametrize(
    ('loops', 'failure'),
    [
        (1, 'timeout'),
        (1, 'explicit'),
        pytest.param(
            2,
            'explicit',
            marks=pytest.mark.skipif(
                not gil_is_disabled(), reason='requires a private secondary loop'
            ),
        ),
    ],
)
def test_failed_startup_has_a_hard_rollback_deadline(loops: int, failure: str) -> None:
    stdout, stderr = _run(
        """
        import asyncio, sys, threading
        from h2corn import Config, run

        loops = int(sys.argv[1])
        explicit = sys.argv[2] == 'explicit'
        async def app(scope, receive, send):
            await receive()
            if loops == 2 and threading.current_thread() is threading.main_thread():
                await send({'type': 'lifespan.startup.complete'})
                await receive()
                await send({'type': 'lifespan.shutdown.complete'})
                return
            print('starting', flush=True)
            try:
                if explicit:
                    await send({'type': 'lifespan.startup.failed', 'message': 'no pool'})
                await asyncio.Future()
            finally:
                print('rollback', flush=True)
                await asyncio.Future()

        try:
            run(app, Config(bind='127.0.0.1:0', loop_threads=loops, lifespan='on',
                            timeout_lifespan_startup=None if explicit else .2,
                            timeout_lifespan_shutdown=.3,
                            timeout_worker_healthcheck=None if explicit else 1))
        except RuntimeError as error:
            assert 'failed startup before the server was ready' in str(error), error
        else:
            raise AssertionError('startup succeeded')
        """,
        str(loops),
        failure,
    )
    assert stdout.splitlines() == ['starting', 'rollback']
    reason = 'no pool' if failure == 'explicit' else 'lifespan startup timed out'
    assert stderr.count(reason) == 1
    assert 'exceeded startup rollback timeout' in stderr


def test_failed_import_is_not_retried_while_a_thread_keeps_the_worker_alive(
    tmp_path: Path,
) -> None:
    (tmp_path / 'broken.py').write_text("""
import threading
threading.Thread(target=threading.Event().wait).start()
raise RuntimeError('pool unavailable')
""")
    _, stderr = _run(
        """
        import sys
        from h2corn import Config, run

        sys.path.insert(0, sys.argv[1])
        try:
            run('broken:app', Config(bind='127.0.0.1:0', timeout_lifespan_shutdown=.3,
                                     timeout_worker_healthcheck=1))
        except RuntimeError as error:
            assert 'failed startup before the server was ready' in str(error), error
        else:
            raise AssertionError('import succeeded')
        """,
        str(tmp_path),
    )
    assert stderr.count('failed application import') == 1
    assert 'exceeded startup rollback timeout' in stderr


def test_group_stop_and_worker_exit_in_one_selector_batch() -> None:
    _, stderr = _run(
        """
        import os, signal
        from h2corn import Config, run, _supervisor

        # Hold the supervisor at the start of its next wait until both
        # the signal wakeup and the worker sentinel are readable.
        wait_timeout = _supervisor._Supervisor.wait_timeout
        def stop_group(state):
            if state.fleet_ready and not state.stopping:
                worker, = state.workers.values()
                os.killpg(os.getpid(), signal.SIGTERM)
                worker.process.join(5)
                assert worker.process.exitcode == 0
            return wait_timeout(state)

        _supervisor._Supervisor.wait_timeout = stop_group
        async def app(scope, receive, send):
            pass

        run(app, Config(bind='127.0.0.1:0', lifespan='off', workers=1))
        """
    )
    assert 'exited unexpectedly' not in stderr
    assert 'Stopped worker' in stderr


@pytest.mark.parametrize('grace', ['0', '0.000001'])
def test_short_request_grace_still_runs_lifespan_shutdown(grace: str) -> None:
    stdout, stderr = _run(
        """
        import asyncio, os, signal, sys
        from h2corn import Config, run, _supervisor

        def stop_when_ready():
            os.kill(os.getpid(), signal.SIGTERM)
            return True

        _supervisor.notify_ready = stop_when_ready
        async def app(scope, receive, send):
            await receive()
            await send({'type': 'lifespan.startup.complete'})
            assert (await receive())['type'] == 'lifespan.shutdown'
            await asyncio.sleep(.05)
            print('stopped', flush=True)
            await send({'type': 'lifespan.shutdown.complete'})

        run(app, Config(bind='127.0.0.1:0', lifespan='on',
                        timeout_graceful_shutdown=float(sys.argv[1])))
        """,
        grace,
    )
    assert stdout.splitlines() == ['stopped'], stderr
    assert 'killing' not in stderr

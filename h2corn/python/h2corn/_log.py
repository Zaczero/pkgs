"""Diagnostic output for the Python half of the server.

The Rust side owns the same two encodings (`src/log/`); this is the mirror for
the supervisor, the reloader and the CLI, which run in processes that never
enter Rust. Both halves write to the same stderr, so a consumer that asked for
JSON must not receive prose from one of them.
"""

from __future__ import annotations

import json
import os
import sys
import traceback
from contextlib import contextmanager
from enum import Enum
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Generator

    from h2corn.types import LogFormat


class Event(Enum):
    """Every diagnostic the Python half writes.

    The JSON `event` field is a contract with whatever consumes the stream, so
    the vocabulary is a closed type rather than a string spelled at each call
    site. Severity travels with the event: the same event can never be logged
    at two different levels.
    """

    WORKER_STARTED = ('worker_started', 'info')
    WORKER_READY = ('worker_ready', 'info')
    RELOAD_COMPLETE = ('reload_complete', 'info')
    WORKER_FAILED = ('worker_failed', 'error')
    WORKER_STOPPED = ('worker_stopped', 'info')
    WORKER_EXITED_UNEXPECTEDLY = ('worker_exited_unexpectedly', 'error')
    WORKER_KILLED = ('worker_killed', 'error')
    WORKER_HEALTHCHECK_FAILED = ('worker_healthcheck_failed', 'error')
    QUIESCE_SIGNAL_FAILED = ('quiesce_signal_failed', 'error')
    SUPERVISOR_STOPPING = ('supervisor_stopping', 'info')
    SUPERVISOR_FAILED = ('supervisor_failed', 'error')
    REPLACEMENT_ABORTED = ('replacement_aborted', 'error')
    SCALE_UP_WITHDRAWN = ('scale_up_withdrawn', 'error')
    RELOAD_ENABLED = ('reload_enabled', 'info')
    RELOAD_TRIGGERED = ('reload_triggered', 'info')
    CLI_ERROR = ('cli_error', 'error')

    def __init__(self, name: str, level: Literal['info', 'error', 'warning']) -> None:
        self.event = name
        self.level = level

    def log(
        self, template: str, log_format: LogFormat | None = None, /, **fields: object
    ) -> None:
        """Write this event in the configured encoding.

        `template` is the human sentence, written as a format string over
        `fields` — so a value appears exactly once and the two renderings
        cannot drift apart::

            Event.WORKER_STARTED.log('Started worker [{worker_pid}]', worker_pid=process.pid)

        A sentence built elsewhere is passed as a field rather than as the
        template, so a brace inside it stays data::

            Event.WORKER_KILLED.log('{message}', message=message, worker_pid=pid)
        """
        if (_format if log_format is None else log_format) == 'json':
            record: dict[str, object] = {
                'level': self.level,
                'event': self.event,
                'pid': os.getpid(),
            }
            record.update(fields)
            # `separators` keeps one record on one line; `default=str` means a
            # Path or an exception logs as its text rather than raising here.
            line = json.dumps(record, separators=(',', ':'), default=str)
        else:
            line = template.format(**fields)
        try:
            sys.stderr.write(f'{line}\n')
            sys.stderr.flush()
        except OSError:
            # A failed collector must not terminate the supervisor or worker.
            pass


#: Process-wide, published once at startup. The supervisor logs from signal
#: handlers and reaper callbacks that hold no configuration.
_format: LogFormat = 'text'


def set_format(value: LogFormat) -> None:
    global _format
    _format = value


class BindError(OSError):
    """The listener address and OS reason already describe the failure."""


class ImportTargetError(RuntimeError):
    """An application import failed. Show the caller's frames, not the loader."""

    def __init__(self, target: str, message: str) -> None:
        super().__init__(f'{message} from target {target!r}')
        self.target = target

    def diagnostic(self) -> str:
        cause = self.__cause__
        if cause is None:
            return str(self)
        # Skip import_target and the import machinery leading into the app.
        tb = cause.__traceback__
        if tb is not None:
            tb = tb.tb_next
        while tb and tb.tb_frame.f_globals.get('__name__') in {
            'importlib',
            'importlib._bootstrap',
            'importlib._bootstrap_external',
        }:
            tb = tb.tb_next
        if tb is None and isinstance(cause, (ModuleNotFoundError, AttributeError)):
            return f'{self.target!r}: {cause}'
        trace = ''.join(traceback.format_exception(type(cause), cause, tb)).rstrip()
        return f'{self.target!r}\n{trace}'


@contextmanager
def exit_on_error(
    event: Event, template: str, /, **fields: object
) -> Generator[None, None, None]:
    """Report an uncaught process-entrypoint failure without a second traceback."""
    try:
        yield
    except Exception as error:
        if isinstance(error, BindError):
            detail = str(error)
        elif isinstance(error, ImportTargetError):
            detail = error.diagnostic()
        else:
            detail = ''.join(traceback.format_exception(error)).rstrip()
        event.log(template, detail=detail, **fields)
        raise SystemExit(1) from None

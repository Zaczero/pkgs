"""Optional operation observations. Providers belong to the application; Gres never exports or flushes."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager, nullcontext, suppress
from time import perf_counter
from typing import TYPE_CHECKING, Literal

from opentelemetry.trace import SpanKind, StatusCode

from gres._lib import SessionHandle, sql_summary
from gres._query import Query, source_shape

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from contextlib import AbstractContextManager

    from opentelemetry.metrics import Counter, Histogram, MeterProvider
    from opentelemetry.trace import Span, Tracer, TracerProvider

    from gres._query import SQLSource


PoolPhase = Literal['wait', 'create', 'reset', 'close']

# The OpenTelemetry database conventions' boundaries for db.client.operation.duration, in seconds.
_DURATION_BUCKETS = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0)


# Bound both summary input and emitted query text. Captured interpolation markers
# become `?` without rendering identifiers, inline literals, or child fragments.
_QUERY_TEXT_CHARS = 4096
_NO_OPERATION = nullcontext()


class Observation:
    """One recording span and/or measured first result on the caller's operation."""

    __slots__ = ('_raw_shape', '_span', 'first_result')

    def __init__(self, span: Span | None) -> None:
        self._span = span
        self._raw_shape: str | None = None
        self.first_result: Callable[[], None] | None = None

    def query(self, name: str, sql: SQLSource | Query, text: bool) -> None:
        span = self._span
        if span is None:
            return
        source, runtime = source_shape(sql, _QUERY_TEXT_CHARS)
        operation, target = sql_summary(source, not runtime)
        if operation is not None:
            summary = operation if target is None else f'{operation} {target}'
            if name == 'execute_many':
                summary = f'BATCH {summary}'
            span.set_attribute('db.operation.name', operation)
            span.set_attribute('db.query.summary', summary)
            span.update_name(summary)
        if text and name not in ('copy_from_rows', 'copy_from_arrow'):
            if runtime:
                self._raw_shape = source
            elif source:
                span.set_attribute(
                    'db.query.text', source[:_QUERY_TEXT_CHARS].replace('\0', '?')
                )

    def parameterized(self) -> None:
        """Publish trusted runtime SQL only after the binder confirms a server parameter."""
        if (source := self._raw_shape) is not None and self._span is not None:
            self._raw_shape = None
            with suppress(Exception):
                self._span.set_attribute('db.query.text', source[:_QUERY_TEXT_CHARS])


class Telemetry:
    """Prepare borrowed instruments only on opening, never during resource construction."""

    def __init__(
        self,
        traces: TracerProvider | None,
        metrics: MeterProvider | None,
        query_text: bool,
    ) -> None:
        self.query_text = query_text
        self.traces = traces
        self.metrics = metrics
        self.tracer: Tracer | None = None
        self.duration: Histogram | None = None
        self.first_result: Histogram | None = None
        self.pool_duration: Histogram | None = None
        self._pending_cleanup: Counter | None = None
        self._native: dict[str, tuple[Counter, str]] = {}
        self._connection: dict[str, str | int] = {'db.system.name': 'postgresql'}

    def describe(
        self, database: str, targets: tuple[tuple[str, str | None, int], ...]
    ) -> None:
        """Record the resolved database and, for a single-host route, the server it names."""
        attrs: dict[str, str | int] = {
            'db.system.name': 'postgresql',
            'db.namespace': database,
        }
        if len(targets) == 1:
            host, address, port = targets[0]
            attrs['server.address'] = host or address or ''
            attrs['server.port'] = port
        self._connection = attrs

    def open(self) -> None:
        if self.traces is not None and self.tracer is None:
            with suppress(Exception):
                self.tracer = self.traces.get_tracer('gres')
        if self.metrics is not None and self.duration is None:
            with suppress(Exception):
                self.duration = self.metrics.get_meter('gres').create_histogram(
                    'db.client.operation.duration',
                    unit='s',
                    description='Duration of database client operations.',
                    explicit_bucket_boundaries_advisory=_DURATION_BUCKETS,
                )

        if self.metrics is not None and self.first_result is None:
            with suppress(Exception):
                self.first_result = self.metrics.get_meter('gres').create_histogram(
                    'gres.stream.first_result.duration',
                    unit='s',
                    description='Time from stream admission to the first converted row or batch delivered.',
                )

        if self.metrics is not None and self._pending_cleanup is None:
            with suppress(Exception):
                self._pending_cleanup = self.metrics.get_meter('gres').create_counter(
                    'gres.cleanup.wait_timeouts',
                    unit='{timeout}',
                    description='Cleanup waits that expired before their resource finished closing.',
                )

        if self.metrics is not None:
            for name, unit, key, description in SessionHandle.metric_instruments():
                if name not in self._native:
                    with suppress(Exception):
                        instrument = self.metrics.get_meter('gres').create_counter(
                            name, unit=unit, description=description
                        )
                        self._native[name] = (instrument, key)

    @property
    def metered(self) -> bool:
        """Whether to collect session metrics for at least one successfully opened instrument."""
        return bool(self._native)

    def report_counters(self, backend: SessionHandle) -> None:
        """Drain increments once, including work completed after its waiter was cancelled."""
        for name, label, delta in backend.take_counters():
            if (selected := self._native.get(name)) is not None:
                instrument, key = selected
                with suppress(Exception):
                    instrument.add(delta, {key: label} if key else None)

    def cleanup_wait_expired(self, action: str) -> None:
        """Count the expired wait, not an abandoned connection or a failed cleanup."""
        if self._pending_cleanup is not None:
            with suppress(Exception):
                self._pending_cleanup.add(1, {'gres.cleanup.action': action})

    def open_pool(self) -> None:
        if self.metrics is not None and self.pool_duration is None:
            with suppress(Exception):
                self.pool_duration = self.metrics.get_meter('gres').create_histogram(
                    'gres.pool.phase.duration',
                    unit='s',
                    description='Elapsed time in one physical pool phase, excluding time the session is checked out.',
                )

    @contextmanager
    def pool_phase(self, phase: PoolPhase) -> Generator[None, None, None]:
        start = perf_counter()
        outcome = 'success'
        try:
            yield
        except asyncio.CancelledError:
            outcome = 'cancelled'
            raise
        except BaseException:
            outcome = 'error'
            raise
        finally:
            if self.pool_duration is not None:
                with suppress(Exception):
                    self.pool_duration.record(
                        perf_counter() - start,
                        {
                            'gres.pool.phase': phase,
                            'gres.operation.outcome': outcome,
                        },
                    )

    def operation(
        self,
        name: str,
        sql: SQLSource | Query | None = None,
        *,
        parameterized: bool = False,
    ) -> AbstractContextManager[Observation | None]:
        """Allocate no Gres observation, attributes or context for a dropped span."""
        span = None
        if self.tracer is not None:
            try:
                candidate = self.tracer.start_span(name, kind=SpanKind.CLIENT)
                if candidate.is_recording():
                    span = candidate
            except Exception:
                pass
        stream = name in ('stream', 'stream_arrow')
        if (
            span is None
            and self.duration is None
            and not (stream and self.first_result is not None)
        ):
            return _NO_OPERATION
        return self._record(name, sql, span, stream, parameterized)

    @contextmanager
    def _record(
        self,
        name: str,
        sql: SQLSource | Query | None,
        span: Span | None,
        stream: bool,
        parameterized: bool,
    ) -> Generator[Observation | None, None, None]:
        start = perf_counter()
        attrs = {**self._connection, 'gres.operation.name': name}
        observation = None
        if span is not None:
            observation = Observation(span)
            with suppress(Exception):
                span.set_attributes(attrs)
                if sql is not None:
                    observation.query(name, sql, self.query_text)
                    if parameterized:
                        observation.parameterized()
        if stream and (span is not None or self.first_result is not None):
            if observation is None:
                observation = Observation(None)

            def delivered() -> None:
                if self.first_result is not None:
                    with suppress(Exception):
                        self.first_result.record(perf_counter() - start, attrs)
                if span is not None:
                    with suppress(Exception):
                        span.add_event('gres.stream.first_result')

            observation.first_result = delivered

        outcome = 'success'
        try:
            yield observation
        except asyncio.CancelledError:
            outcome = 'cancelled'
            raise
        except BaseException as error:
            outcome = 'error'
            kind = type(error)
            attrs['error.type'] = (
                kind.__qualname__
                if kind.__module__ == 'builtins'
                else f'{kind.__module__}.{kind.__qualname__}'
            )
            sqlstate = getattr(error, 'sqlstate', None)
            if isinstance(sqlstate, str):
                attrs['db.response.status_code'] = sqlstate
            raise
        finally:
            attrs['gres.operation.outcome'] = outcome
            if span is not None:
                with suppress(Exception):
                    span.set_attributes(attrs)
                    if outcome == 'error':
                        span.set_status(StatusCode.ERROR)
                with suppress(Exception):
                    span.end()
            if self.duration is not None:
                with suppress(Exception):
                    self.duration.record(perf_counter() - start, attrs)

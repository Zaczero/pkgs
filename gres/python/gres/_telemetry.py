"""Optional operation observations. Providers belong to the application; Gres never exports or flushes."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager, suppress
from time import perf_counter
from typing import TYPE_CHECKING, Literal

from gres._lib import SessionHandle

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from opentelemetry.metrics import Counter, Histogram, MeterProvider
    from opentelemetry.trace import Tracer, TracerProvider


PoolPhase = Literal['wait', 'create', 'reset', 'close']

# The OpenTelemetry database conventions' boundaries for db.client.operation.duration, in seconds.
_DURATION_BUCKETS = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0)


class Telemetry:
    """Prepare borrowed instruments only on opening, never during resource construction."""

    def __init__(
        self, traces: TracerProvider | None, metrics: MeterProvider | None
    ) -> None:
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

    @contextmanager
    def operation(self, name: str) -> Generator[Callable[[], None] | None, None, None]:
        """Time the entire public operation. A failure reports its exception class and SQLSTATE; no statement, value or message crosses this boundary."""
        from opentelemetry.trace import SpanKind, StatusCode

        attrs = {**self._connection, 'gres.operation.name': name}
        start = perf_counter()
        span = None
        if self.tracer is not None:
            with suppress(Exception):
                span = self.tracer.start_span(
                    f'gres.{name}', kind=SpanKind.CLIENT, attributes=attrs
                )

        def delivered() -> None:
            elapsed = perf_counter() - start
            if self.first_result is not None:
                with suppress(Exception):
                    self.first_result.record(elapsed, attrs)
            if span is not None:
                with suppress(Exception):
                    span.add_event('gres.stream.first_result')

        outcome = 'success'
        try:
            yield delivered if name in ('stream', 'stream_arrow') else None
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
            elapsed = perf_counter() - start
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
                    self.duration.record(elapsed, attrs)

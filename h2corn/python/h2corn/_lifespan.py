from __future__ import annotations

import asyncio
import inspect
import weakref
from dataclasses import dataclass
from typing import cast

TYPE_CHECKING = False

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, MutableMapping
    from typing import Any

    from h2corn._lib import _FastHttpHandler, _StaticResponses
    from h2corn.types import (
        Application,
        ApplicationFactory,
        FrameworkASGIApp,
        LifespanMode,
        State,
    )

    FrameworkMessage = MutableMapping[str, Any]
    _Reply = tuple[str | None, str]


class ApplicationFactoryError(RuntimeError):
    """A supervised worker failed to construct its loop-local application."""


class StartupStopped(BaseException):
    """Shutdown interrupted a primary startup that had not replied yet."""


def _close_rejected_coroutine(application: Awaitable[None]) -> None:
    """Release an unstarted request or lifespan coroutine on scheduling failure."""
    if (
        inspect.iscoroutine(application)
        and inspect.getcoroutinestate(application) == inspect.CORO_CREATED
    ):
        application.close()


class LifespanStartupError(RuntimeError):
    """The application's lifespan failed before the worker became ready.

    It failed (`lifespan.startup.failed`), timed out, was cancelled, sent an
    unexpected event, crashed after startup completion, or is required
    (`lifespan='on'`) but unsupported. A supervisor treats it as a
    deterministic boot failure rather than a crash.
    """


def startup_timeout_message(seconds: float) -> str:
    """Name the limit that expired and the three spellings that change it."""
    return (
        f'lifespan startup timed out after {seconds:g} s; raise '
        'timeout_lifespan_startup (--timeout-lifespan-startup, '
        'H2CORN_TIMEOUT_LIFESPAN_STARTUP) or set it to "none"'
    )


async def cancel_task(
    task: asyncio.Future[Any] | None,
    *,
    timeout: float | None = None,
) -> None:
    """Cancel `task` and wait for it to settle.

    `timeout` bounds that wait. Without one this waits as long as the task
    takes, which is right when the task is known to be cooperative — but an
    application that catches `CancelledError` and never returns is not, and
    a configured lifespan timeout that then waited forever was no timeout at
    all. On expiry the caller must retain the task and observe its eventual
    result: it still owns whatever the application opened.
    """
    if task is None:
        return
    if not task.done():
        _cancel(task)
    deferred_cancellation = await _wait_until_settled(task, timeout=timeout)
    error = task.exception() if task.done() and not task.cancelled() else None
    if deferred_cancellation is not None:
        raise deferred_cancellation from error
    if error is not None:
        raise error


def _cancel(task: asyncio.Future[Any]) -> None:
    if not isinstance(task, asyncio.Task) or not task.cancelling():
        task.cancel()


async def _wait_until_settled(
    task: asyncio.Future[Any], *, timeout: float | None = None
) -> asyncio.CancelledError | None:
    """Defer caller cancellation; leave the child's result to its owner."""
    # A cancelled shield can report the child's eventual exception to the
    # loop even when its owner retrieves it. Observe completion only.
    deferred_cancellation: asyncio.CancelledError | None = None
    loop = asyncio.get_running_loop()
    expires_at = loop.time() + timeout if timeout is not None and timeout > 0 else None
    while not task.done():
        remaining = None if expires_at is None else expires_at - loop.time()
        if remaining is not None and remaining <= 0:
            break
        try:
            await asyncio.wait((task,), timeout=remaining)
        except asyncio.CancelledError as exc:
            if deferred_cancellation is None:
                deferred_cancellation = exc
    return deferred_cancellation


async def await_with_timeout(
    awaitable: Awaitable[None],
    timeout_seconds: float | None,
    message: str,
    error: type[RuntimeError] = RuntimeError,
) -> None:
    if timeout_seconds is None or timeout_seconds <= 0:
        await awaitable
        return
    timeout = asyncio.timeout(timeout_seconds)
    try:
        async with timeout:
            await awaitable
    except TimeoutError:
        if timeout.expired():
            # The chained CancelledError/TimeoutError only show asyncio's own
            # frames; the application ran in another task.
            raise error(message) from None
        raise


def _drain_signal() -> tuple[Callable[[], None], Callable[[], Awaitable[None]]]:
    # Only the serving generation owns the Event. Once a waiter has bound it
    # to the loop, retaining even an unused wait callback must not pin that
    # loop after shutdown or startup rollback.
    loop = weakref.ref(asyncio.get_running_loop())
    event = asyncio.Event()
    pending: weakref.ReferenceType[asyncio.Event] | None = weakref.ref(event)

    def notify() -> None:
        nonlocal pending
        pending = None
        event.set()

    async def wait() -> None:
        if asyncio.get_running_loop() is not loop():
            raise RuntimeError('wait for drain on the lifespan loop')
        if pending is None:
            return
        signal = pending()
        if signal is None:
            raise RuntimeError('lifespan ended without a drain notification')
        await signal.wait()

    return notify, wait


def _failure_message(phase: str, message: FrameworkMessage) -> str:
    detail = message.get('message', '')
    summary = f'lifespan {phase} failed'
    return f'{summary}: {detail}' if detail else summary


def _future_base(task: object) -> type[asyncio.Future[None]] | None:
    # ensure_future can also accept a third-party Future protocol object.
    return asyncio.Future if issubclass(type(task), asyncio.Future) else None


class LifespanRunner:
    """Own one application task from the first exchange through final cleanup."""

    def __init__(self, app: Application):
        self._app = cast('FrameworkASGIApp', app)
        self.state: State = {}
        self.static_responses: _StaticResponses | None = None
        self.fast_handler: _FastHttpHandler | None = None
        self.notify_drain: Callable[[], None] | None = None
        self._recv: asyncio.Queue[FrameworkMessage] = asyncio.Queue()
        self._reply: asyncio.Future[_Reply] | None = None
        self._task: asyncio.Future[None] | None = None
        self._settled: asyncio.Future[None]
        self._cancel_requested = False
        # None until startup commits, then True until shutdown or discard.
        # An out-of-order startup message must never rearm the watcher.
        self._active: bool | None = None
        self._failure: str | None = None
        self._watcher: Callable[[RuntimeError], None] | None = None

    def _observe(self, task: asyncio.Future[None]) -> None:
        # Subscribe once. Startup, service and rollback can change waiters
        # without touching the application task or cancelling its notification.
        self._task = task
        try:
            task.add_done_callback(self._finished)
        except BaseException as error:
            if (base := _future_base(task)) is None:
                # No base bookkeeping on a foreign awaitable. Leave rollback
                # the original handle, not a notification that may never fire.
                self._settled = task
                raise
            # A tracer may have registered a forwarding closure then raised.
            # Keep ownership even when a process interrupt must propagate.
            base.add_done_callback(task, self._finished)
            if not isinstance(error, (Exception, asyncio.CancelledError)):
                raise
            self._report_hook_error(error)

    def _finished(self, _completed: asyncio.Future[None]) -> None:
        if self._settled.done():
            return
        self._settled.set_result(None)
        # A wrapper can forward the underlying task as the callback argument.
        # One runner owns one handle; consult that handle and its current watcher.
        self._check_service()

    def _done(self, task: asyncio.Future[None]) -> bool:
        # A reply or stop can wake us before the completion callback runs.
        # Only these races need an early status check. If a wrapper cannot
        # supply one we still have the original completion subscription.
        if self._settled.done():
            return True
        try:
            return task.done()
        except (Exception, asyncio.CancelledError) as error:
            base = _future_base(task)
            done = base is not None and base.done(task)
            self._report_hook_error(error)
            return done

    def _request_cancel(self, task: asyncio.Future[None]) -> None:
        # A wrapper can forward cancel() and then raise. Even after a timeout,
        # wait on the original subscription instead of interrupting cleanup.
        if self._cancel_requested or self._settled.done():
            return
        self._cancel_requested = True
        try:
            _cancel(task)
        except (Exception, asyncio.CancelledError) as error:
            self._report_hook_error(error, 'cancellation')

    def _report_hook_error(
        self, error: BaseException, operation: str = 'observation'
    ) -> None:
        asyncio.get_running_loop().call_exception_handler({
            'message': f'lifespan task {operation} failed',
            'exception': error,
            'future': self._task,
        })

    async def discard_task(self, timeout: float | None = None) -> bool:
        """Abandon the lifespan task, waiting at most `timeout` for it.

        Returns `True` when the task has settled (or there was none). Returns
        `False` and retains `_task` when the bound expires while the task is
        still running: the task still owns whatever the application opened, so
        callers that guard reuse must keep waiting until it actually finishes.
        """
        task = self._task
        if task is None:
            return True
        self._active = False
        self._watcher = None
        self._failure = None
        # Discard and retained cleanup use the same receipt. A timeout only
        # transfers the wait; it never consults the application's task again.
        self._request_cancel(task)
        await _wait_until_settled(self._settled, timeout=timeout)
        if not self._settled.done():
            return False
        self._release_discarded_task(task)
        return True

    async def wait_retained_task(self) -> None:
        """Wait for a task still held after `discard_task` returned `False`."""
        task = self._task
        if task is None:
            return
        await _wait_until_settled(self._settled)
        self._release_discarded_task(task)

    def _release_discarded_task(self, task: asyncio.Future[None]) -> None:
        # The primary failure or cancellation has already won. Report a
        # separate cleanup failure exactly once, even if another waiter joined.
        if self._task is not task:
            return
        self._task = None
        if not task.cancelled() and (error := task.exception()) is not None:
            asyncio.get_running_loop().call_exception_handler({
                'message': 'lifespan cleanup failed',
                'exception': error,
                'future': task,
            })

    async def wait_failed_startup(self) -> None:
        # A reported service failure can still own a suspended task. Its
        # cancellation belongs to stop(), after all startups have settled.
        if not self._active and self._failure is None:
            await self.wait_retained_task()

    async def _exchange(
        self, message: FrameworkMessage, stop: asyncio.Future[Any] | None = None
    ) -> _Reply | None:
        """Observe the reply itself, not a task waiting to collect it."""
        assert self._task is not None
        reply = self._reply
        assert reply is not None
        self._recv.put_nowait(message)
        waiters: set[asyncio.Future[Any]] = {self._settled, reply}
        if stop is not None:
            waiters.add(stop)
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            # A published reply wins even when shutdown woke us first. In
            # particular, startup.complete commits the app to a real shutdown.
            if reply.done():
                return reply.result()
            if self._done(self._task):
                return None
            raise StartupStopped
        finally:
            self._reply = None

    async def startup(
        self, *, required: bool, stop: asyncio.Future[Any] | None = None
    ) -> None:
        state: State = {}
        scope: dict[str, Any] = {
            'type': 'lifespan',
            'asgi': {'version': '3.0', 'spec_version': '2.0'},
            'state': state,
        }
        from h2corn._lib import _FastHttpHandler, _StaticResponses

        dispatch_key = _FastHttpHandler.dispatch_key
        notify_drain, wait = _drain_signal()
        extensions = {
            'h2corn.drain': {'wait': wait},
            'h2corn.http.static': {
                'version': 1,
                'app_id': id(self._app),
                'accept_encoding': _StaticResponses.accept_encoding,
                'accept_encoding_absent': _StaticResponses.accept_encoding_absent,
            },
            dispatch_key: {'app_id': id(self._app)},
        }
        if required:
            scope['extensions'] = extensions
        startup_seen = False
        static_responses = None
        fast_handler = None

        async def receive() -> FrameworkMessage:
            nonlocal startup_seen
            message = await self._recv.get()
            if not startup_seen:
                # Preserve the initial auto probe for apps that validate its
                # keys. Advertise on the original scope as startup arrives.
                if not required:
                    scope['extensions'] = {**scope.get('extensions', {}), **extensions}
                startup_seen = True
            return message

        def check_registration(
            message: FrameworkMessage, installed: object, name: str
        ) -> None:
            if not startup_seen or self._active is not None or installed is not None:
                raise RuntimeError(f'register {name} once during startup')
            if message.get('app') is not self._app:
                raise ValueError(f'only the top-level application can register {name}')

        async def send(message: FrameworkMessage) -> None:
            nonlocal fast_handler, static_responses
            kind = message.get('type')
            if kind == 'h2corn.http.static':
                check_registration(message, static_responses, 'static responses')
                if 'entries' not in message:
                    raise ValueError('h2corn.http.static requires entries')
                static_responses = _StaticResponses(message['entries'])
                return
            if kind == 'lifespan.startup.complete' and dispatch_key in message:
                # Bind native dispatch as part of the one successful handshake,
                # not via another event with an independent activation point.
                binding = message[dispatch_key]
                check_registration(binding, fast_handler, 'native HTTP dispatch')
                fast_handler = _FastHttpHandler(
                    binding['handler'],
                    binding['context'],
                    binding['task'],
                    binding['asgi_task'],
                    state,
                )
            if self._active is None and kind == 'lifespan.startup.complete':
                self._active = True
            elif self._active and kind == 'lifespan.shutdown.failed':
                # No exchange is waiting during service. Wake the watcher on
                # the next turn so a same-turn raise is available as the cause.
                if self._failure is None:
                    self._failure = _failure_message('shutdown', message)
                    if self._watcher is not None:
                        asyncio.get_running_loop().call_soon(self._check_service)
                return
            if self._reply is not None and not self._reply.done():
                # The app can reuse its mapping as soon as send returns.
                failure = ''
                if kind == 'lifespan.startup.failed' and self._active is None:
                    failure = _failure_message('startup', message)
                elif kind == 'lifespan.shutdown.failed' and self._active is False:
                    failure = _failure_message('shutdown', message)
                self._reply.set_result((kind, failure))

        # A wrapper can return an eager task that replies before the call
        # itself returns, so install the reply before invoking it.
        loop = asyncio.get_running_loop()
        self._reply = loop.create_future()
        self._settled = loop.create_future()
        # A wrapper can reject the scope before it returns an awaitable.
        # Use the same fallback as an asynchronous rejection in auto mode.
        try:
            application = self._app(scope, receive, send)
        except (Exception, asyncio.CancelledError) as call_error:
            if not required:
                if isinstance(call_error, asyncio.CancelledError):
                    raise
                return
            raise LifespanStartupError(
                'lifespan application call failed'
            ) from call_error
        # Keep the application visible to the loop's task factory. Rejection
        # is a scheduling failure, not an unsupported lifespan in auto mode.
        try:
            task = asyncio.ensure_future(application)
        except BaseException:
            _close_rejected_coroutine(application)
            raise
        self._observe(task)
        reply = await self._exchange({'type': 'lifespan.startup'}, stop)
        if reply is not None:
            kind, failure = reply
            match kind:
                case 'lifespan.startup.complete':
                    # An auto probe can abandon both registrations and state.
                    # Publish the same namespace captured by asgi_task.
                    self.state = state
                    self.static_responses = static_responses
                    self.fast_handler = fast_handler
                    self.notify_drain = notify_drain
                    return
                case 'lifespan.startup.failed':
                    raise LifespanStartupError(failure)
                case _ if not startup_seen:
                    if required:
                        raise LifespanStartupError(
                            f'lifespan startup is required; unexpected event before receive: {kind}'
                        )
                    # The app doesn't support lifespan. Don't let resistant
                    # cancellation here swallow shutdown or the startup timer.
                    self._request_cancel(task)
                    await asyncio.wait(
                        (self._settled,) if stop is None else (self._settled, stop),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if not self._done(task):
                        raise StartupStopped
                    await self.discard_task()
                    return
                case message_type:
                    raise LifespanStartupError(
                        f'unexpected lifespan startup event: {message_type}'
                    )

        assert self._task is not None
        if self._task.cancelled():
            self._task = None
            if startup_seen or required:
                raise LifespanStartupError('lifespan startup was cancelled')
            return
        exc = self._task.exception()
        self._task = None
        # An HTTP-only app may read the first message before rejecting the
        # scope. Only an explicit startup.failed (above) is unambiguous in
        # auto mode. With required lifespan, report what actually happened.
        if required:
            action = 'raised' if exc is not None else 'returned'
            raise LifespanStartupError(
                f'lifespan startup is required; application {action} before startup completed'
            ) from exc

    def watch(self, stop: Callable[[RuntimeError], None]) -> None:
        """Stop the worker if a started lifespan fails before shutdown."""
        task = self._task
        if task is None:
            return  # Unsupported in auto mode.

        # A task can send startup.complete and raise in the same loop turn.
        # Reject it before publishing this application to native serving.
        if (error := self._take_service_result(task, LifespanStartupError)) is not None:
            raise error
        if self._active:
            self._watcher = stop

    def _check_service(self) -> None:
        # Shutdown and rollback take over observation before they yield.
        stop, self._watcher = self._watcher, None
        if (
            stop is not None
            and self._task is not None
            and (error := self._take_service_result(self._task)) is not None
        ):
            stop(error)

    def _take_service_result(
        self, task: asyncio.Future[None], error_type: type[RuntimeError] = RuntimeError
    ) -> RuntimeError | None:
        message = self._failure
        done = self._done(task)
        if not done and message is None:
            return None
        self._active = False
        if done:
            self._task = None
            try:
                task.result()
            except BaseException as cause:
                diagnosis = (
                    'lifespan was cancelled after startup'
                    if task.cancelled()
                    else 'lifespan crashed after startup'
                )
                error = error_type(message or diagnosis)
                error.__cause__ = cause
                return error
        return error_type(message) if message is not None else None

    async def shutdown(self) -> None:
        if self._task is None:
            return
        self._watcher = None
        if not self._active:
            if self._failure is not None:
                # The watcher already reported the failure. Keep ownership
                # until cancellation settles under the normal shutdown bound.
                self._request_cancel(self._task)
                await asyncio.wait((self._settled,))
                await self.discard_task()
            return
        if (error := self._take_service_result(self._task)) is not None:
            raise error
        if not self._active:
            return
        self._active = False
        self._reply = asyncio.get_running_loop().create_future()
        reply = await self._exchange({'type': 'lifespan.shutdown'})
        if reply is None:
            if self._task.cancelled():
                self._task = None
                raise RuntimeError('lifespan shutdown was cancelled')
            exc = self._task.exception()
            self._task = None
            if exc is not None:
                raise RuntimeError('lifespan shutdown crashed') from exc
            return
        kind, failure = reply
        match kind:
            case 'lifespan.shutdown.complete':
                pass
            case 'lifespan.shutdown.failed':
                raise RuntimeError(failure)
            case message_type:
                raise RuntimeError(
                    f'unexpected lifespan shutdown event: {message_type}'
                )

        task = self._task
        assert task is not None
        # On interruption leave even a concurrently finished task for discard
        # to observe. A direct await could stall the timeout in app cleanup.
        if not self._done(task):
            await asyncio.wait((self._settled,))
        self._task = None
        task.result()


@dataclass(frozen=True, slots=True)
class Factory:
    """Keep the constructor role with its callable through fork and loop startup."""

    create: ApplicationFactory


def _create_application(factory: Factory) -> Application:
    app = factory.create()
    # A callable may also implement __await__. It was supplied as an app;
    # neither await nor close it.
    if callable(app):
        return app
    if inspect.isawaitable(app):
        if inspect.iscoroutine(app):
            app.close()
        raise TypeError(
            'application factory must return an ASGI callable, not an awaitable'
        )
    raise TypeError('application factory returned a non-callable')


class PreparedApplication:
    """Own one application's construction and lifespan on its request loop."""

    def __init__(
        self,
        source: Application | Factory,
        mode: LifespanMode,
        publish_shutdown_error: Callable[[BaseException], None] | None = None,
        stop_on_failure: Callable[[RuntimeError, Callable[[], None] | None], None]
        | None = None,
        wake_native: Callable[[], None] | None = None,
        *,
        supervised: bool = False,
        startup_failure: Callable[[RuntimeError], None] | None = None,
    ) -> None:
        self._supervised = supervised
        self._startup_failure = startup_failure
        self._publish_shutdown_error = publish_shutdown_error
        self._stop_on_failure = stop_on_failure
        self._wake_native = wake_native
        self.source = source
        self.mode: LifespanMode = mode
        self.app: Application | None = None
        self._runner: LifespanRunner | None = None
        self._startup_task: asyncio.Task[Any] | None = None

    def secondary(self, wake_native: Callable[[], None]) -> PreparedApplication:
        """Publish the failure cause before waking the independent accept loop."""
        return PreparedApplication(
            self.source,
            self.mode,
            self._publish_shutdown_error,
            self._stop_on_failure,
            wake_native,
            supervised=self._supervised,
            startup_failure=self._startup_failure,
        )

    @property
    def state(self) -> State | None:
        return None if self._runner is None else self._runner.state

    @property
    def static_responses(self) -> _StaticResponses | None:
        """The table for this request loop only, installed after startup."""
        return None if self._runner is None else self._runner.static_responses

    @property
    def fast_handler(self) -> _FastHttpHandler | None:
        """The loop-local C-ABI fast HTTP handler, installed after startup."""
        return None if self._runner is None else self._runner.fast_handler

    @property
    def notify_drain(self) -> Callable[[], None] | None:
        """One loop-local notification, independent of final lifespan shutdown."""
        return None if self._runner is None else self._runner.notify_drain

    async def startup(
        self,
        *,
        required: bool,
        timeout: float | None = None,
        stop: asyncio.Future[Any] | None = None,
    ) -> None:
        """Report a known boot failure before even the first rollback await."""
        try:
            await await_with_timeout(
                self._start(required=required, stop=stop),
                timeout,
                startup_timeout_message(timeout or 0),
                LifespanStartupError,
            )
        except (ApplicationFactoryError, LifespanStartupError) as error:
            # A peer's failure can cancel this startup too; cancellation alone
            # is not evidence that this loop failed to start.
            if self._startup_failure is not None:
                self._startup_failure(error)
            raise

    async def _start(self, *, required: bool, stop: asyncio.Future[Any] | None) -> None:
        if isinstance(self.source, Factory):
            try:
                self.app = _create_application(self.source)
            except (Exception, asyncio.CancelledError, SystemExit) as error:
                if not self._supervised:
                    raise
                # Translate sys.exit() here: asyncio would otherwise unwind
                # the worker loop before startup rollback could run.
                raise ApplicationFactoryError from error
        else:
            self.app = self.source
        if self.mode != 'off':
            # Only a suspended lifespan can require cancellation. Retrieving
            # a failed constructor's task result again loses its traceback.
            self._startup_task = asyncio.current_task()
            self._runner = LifespanRunner(self.app)
            await self._runner.startup(required=required, stop=stop)
            on_failure = self._stop_on_failure
            if on_failure is not None:
                wake_native = self._wake_native
                self._runner.watch(lambda error: on_failure(error, wake_native))
        self._startup_task = None

    async def discard_task(self, timeout: float | None = None) -> bool:
        startup_pending = self._startup_task is not None
        if not await self._cancel_startup(timeout):
            return False
        if self._runner is None:
            return True
        # Publishing startup completion commits resources even when the
        # startup waiter is cancelled before it can observe the message.
        if startup_pending:
            try:
                await await_with_timeout(
                    self._runner.shutdown(),
                    timeout,
                    'lifespan startup rollback timed out',
                )
            except asyncio.CancelledError:
                pass
            except Exception as error:
                # The startup outcome wins, but a committed app can still
                # fail its shutdown before discard takes over observation.
                asyncio.get_running_loop().call_exception_handler({
                    'message': 'lifespan startup rollback failed',
                    'exception': error,
                })
        return await self._runner.discard_task(timeout)

    async def _cancel_startup(self, timeout: float | None = None) -> bool:
        startup = self._startup_task
        if startup is not None and startup is not asyncio.current_task():
            try:
                await cancel_task(startup, timeout=timeout)
            except (Exception, asyncio.CancelledError):
                pass
            if not startup.done():
                return False
            self._startup_task = None
        return True

    async def settle_startup(self) -> PreparedApplication:
        await self._cancel_startup()
        if self._runner is not None:
            await self._runner.wait_failed_startup()
        return self

    async def wait_retained_task(self) -> None:
        startup = self._startup_task
        if startup is not None and startup is not asyncio.current_task():
            await _wait_until_settled(startup)
            if not startup.cancelled():
                startup.exception()
            self._startup_task = None
        if self._runner is not None:
            await self._runner.wait_retained_task()

    async def stop(self, shutdown_timeout: float | None) -> None:
        """Publish shutdown failure at its deadline; retain ownership until release."""
        try:
            await self._cancel_startup()
            if self._runner is not None:
                await await_with_timeout(
                    self._runner.shutdown(),
                    shutdown_timeout,
                    'lifespan shutdown timed out',
                )
        except BaseException as error:
            if self._publish_shutdown_error is not None:
                self._publish_shutdown_error(error)
            if not await self.discard_task(shutdown_timeout):
                await self.wait_retained_task()
            raise


async def start_prepared_application(
    runner: PreparedApplication,
    *,
    required: bool,
    startup_timeout: float | None,
) -> PreparedApplication:
    """Start one secondary-loop runner and return its owning object."""
    try:
        await runner.startup(required=required, timeout=startup_timeout)
    except BaseException:
        # Bound discard by the same startup budget: an app that ignores
        # cancellation must not turn a timed-out startup into an unbounded wait.
        await runner.discard_task(startup_timeout)
        raise
    return runner

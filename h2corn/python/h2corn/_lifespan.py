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

    from h2corn._lib import _StaticResponses
    from h2corn.types import (
        Application,
        ApplicationFactory,
        FrameworkASGIApp,
        LifespanMode,
        State,
    )

    FrameworkMessage = MutableMapping[str, Any]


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
    all. On expiry the task is left running and detached: it still owns
    whatever the application opened, and taking that away underneath it
    would be worse than the process ending with it open.
    """
    if task is None:
        return
    if not task.done() and (
        not isinstance(task, asyncio.Task) or not task.cancelling()
    ):
        task.cancel()

    # Cancellation of this cleanup's caller is distinct from cancellation of
    # the child. Keep the exact child ownership until it has settled; otherwise
    # a repeated cancellation can make a Server reusable while its previous
    # lifespan task is still running.
    deferred_cancellation: asyncio.CancelledError | None = None
    expires_at = (
        None
        if timeout is None or timeout <= 0
        else asyncio.get_running_loop().time() + timeout
    )
    while not task.done():
        if expires_at is not None and asyncio.get_running_loop().time() >= expires_at:
            if deferred_cancellation is not None:
                raise deferred_cancellation
            return
        try:
            if expires_at is None:
                await asyncio.shield(task)
            else:
                await asyncio.wait(
                    [task],
                    timeout=expires_at - asyncio.get_running_loop().time(),
                )
        except asyncio.CancelledError as exc:
            if task.done():
                break
            if deferred_cancellation is None:
                deferred_cancellation = exc

    try:
        task.result()
    except asyncio.CancelledError:
        pass
    if deferred_cancellation is not None:
        raise deferred_cancellation


async def _wait_until_settled(task: asyncio.Future[Any]) -> None:
    """Keep the owner alive through caller cancellation; never cancel the child."""
    while True:
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if not task.done():
                continue
        except Exception:
            pass
        return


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


def _shutdown_failure(message: FrameworkMessage) -> str:
    detail = message.get('message', '')
    return (
        f'lifespan shutdown failed: {detail}' if detail else 'lifespan shutdown failed'
    )


class LifespanRunner:
    def __init__(self, app: Application):
        self._app = cast('FrameworkASGIApp', app)
        self.state: State = {}
        self.static_responses: _StaticResponses | None = None
        self.notify_drain: Callable[[], None] | None = None
        self._recv: asyncio.Queue[FrameworkMessage] = asyncio.Queue()
        self._reply: asyncio.Future[FrameworkMessage] | None = None
        self._task: asyncio.Future[None] | None = None
        # None until startup commits, then True until shutdown or discard.
        # An out-of-order startup message must never rearm the watcher.
        self._active: bool | None = None
        self._failure: str | None = None
        self._watcher: Callable[[asyncio.Future[None]], None] | None = None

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
        self._failure = None
        try:
            await cancel_task(task, timeout=timeout)
        except (Exception, asyncio.CancelledError):
            pass
        if not task.done():
            return False
        self._task = None
        return True

    async def wait_retained_task(self) -> None:
        """Wait for a task still held after `discard_task` returned `False`."""
        task = self._task
        if task is None:
            return
        await _wait_until_settled(task)
        self._task = None

    async def wait_failed_startup(self) -> None:
        # A reported service failure can still own a suspended task. Its
        # cancellation belongs to stop(), after all startups have settled.
        if not self._active and self._failure is None:
            await self.wait_retained_task()

    async def _exchange(
        self, message: FrameworkMessage, stop: asyncio.Future[Any] | None = None
    ) -> FrameworkMessage | None:
        """Observe the reply itself, not a task waiting to collect it."""
        assert self._task is not None
        reply = self._reply
        assert reply is not None
        self._recv.put_nowait(message)
        waiters: set[asyncio.Future[Any]] = {self._task, reply}
        if stop is not None:
            waiters.add(stop)
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            # A published reply wins even when shutdown woke us first. In
            # particular, startup.complete commits the app to a real shutdown.
            if reply.done():
                return reply.result()
            if self._task.done():
                return None
            raise StartupStopped
        finally:
            self._reply = None

    async def startup(
        self, *, required: bool, stop: asyncio.Future[Any] | None = None
    ) -> None:
        scope: dict[str, Any] = {
            'type': 'lifespan',
            'asgi': {'version': '3.0', 'spec_version': '2.0'},
            'state': self.state,
        }
        static_table = None
        if required:
            from h2corn._lib import _StaticResponses

            # Keep auto detection on the original scope. Rejecting a new key
            # there could silently turn a failed startup into no lifespan.
            static_table = _StaticResponses
            self.notify_drain, wait = _drain_signal()
            scope['extensions'] = {
                'h2corn.drain': {'wait': wait},
                'h2corn.http.static': {
                    'version': 1,
                    'app_id': id(self._app),
                    'accept_encoding': static_table.accept_encoding,
                    'accept_encoding_absent': static_table.accept_encoding_absent,
                },
            }
        startup_seen = False

        async def receive() -> FrameworkMessage:
            nonlocal startup_seen
            startup_seen = True
            return await self._recv.get()

        async def send(message: FrameworkMessage) -> None:
            if message.get('type') == 'h2corn.http.static':
                if (
                    static_table is None
                    or not startup_seen
                    or self._active is not None
                    or self.static_responses is not None
                ):
                    raise RuntimeError(
                        'register static responses once during required startup'
                    )
                if message.get('app') is not self._app:
                    raise ValueError(
                        'only the top-level application can register static responses'
                    )
                if 'entries' not in message:
                    raise ValueError('h2corn.http.static requires entries')
                self.static_responses = static_table(message['entries'])
                return
            if (
                self._active is None
                and message.get('type') == 'lifespan.startup.complete'
            ):
                self._active = True
            elif self._active and message.get('type') == 'lifespan.shutdown.failed':
                # No exchange is waiting during service. Wake the watcher on
                # the next turn so a same-turn raise is available as the cause.
                if self._failure is None:
                    self._failure = _shutdown_failure(message)
                    if self._watcher is not None:
                        assert self._task is not None
                        asyncio.get_running_loop().call_soon(self._watcher, self._task)
                return
            if self._reply is not None and not self._reply.done():
                self._reply.set_result(message)

        # A wrapper can return an eager task that replies before the call
        # itself returns, so install the reply before invoking it.
        self._reply = asyncio.get_running_loop().create_future()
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
            self._task = asyncio.ensure_future(application)
        except BaseException:
            _close_rejected_coroutine(application)
            raise
        message = await self._exchange({'type': 'lifespan.startup'}, stop)
        if message is not None:
            match message.get('type'):
                case 'lifespan.startup.complete':
                    return
                case 'lifespan.startup.failed':
                    detail = message.get('message', '')
                    raise LifespanStartupError(
                        'lifespan startup failed'
                        if not detail
                        else f'lifespan startup failed: {detail}'
                    )
                case _ if not startup_seen:
                    if required:
                        raise LifespanStartupError(
                            f'lifespan startup is required; unexpected event before receive: {message.get("type")}'
                        )
                    # The app doesn't support lifespan. Don't let resistant
                    # cancellation here swallow shutdown or the startup timer.
                    task = self._task
                    task.cancel()
                    await asyncio.wait(
                        (task,) if stop is None else (task, stop),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if not task.done():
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

        def finished(done: asyncio.Future[None]) -> None:
            self._watcher = None
            # Shutdown and rollback take over observation before they yield.
            if self._active and (error := self._take_service_result(done)) is not None:
                stop(error)

        # A task can send startup.complete and raise in the same loop turn.
        # Reject it before publishing this application to native serving.
        if task.done() or self._failure is not None:
            error = self._take_service_result(task, LifespanStartupError)
            if error is not None:
                raise error
        else:
            self._watcher = finished
            task.add_done_callback(finished)

    def _take_service_result(
        self, task: asyncio.Future[None], error_type: type[RuntimeError] = RuntimeError
    ) -> RuntimeError | None:
        self._active = False
        message = self._failure
        if task.done():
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
        if not self._active:
            if self._failure is not None:
                # The watcher already reported the failure. Keep ownership
                # until cancellation settles under the normal shutdown bound.
                self._task.cancel()
                await asyncio.wait([self._task])
                await self.discard_task()
            return
        self._active = False
        if self._task.done() or self._failure is not None:
            if (error := self._take_service_result(self._task)) is not None:
                raise error
            return
        self._reply = asyncio.get_running_loop().create_future()
        message = await self._exchange({'type': 'lifespan.shutdown'})
        if message is None:
            if self._task.cancelled():
                self._task = None
                raise RuntimeError('lifespan shutdown was cancelled')
            exc = self._task.exception()
            self._task = None
            if exc is not None:
                raise RuntimeError('lifespan shutdown crashed') from exc
            return
        match message.get('type'):
            case 'lifespan.shutdown.complete':
                pass
            case 'lifespan.shutdown.failed':
                raise RuntimeError(_shutdown_failure(message))
            case message_type:
                raise RuntimeError(
                    f'unexpected lifespan shutdown event: {message_type}'
                )

        task = self._task
        assert task is not None
        try:
            # The exchange owns the timeout, not the application. Cancelling
            # a direct await can park it forever in user cancellation cleanup.
            await asyncio.shield(task)
        finally:
            if task.done():
                self._task = None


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
            except (Exception, asyncio.CancelledError):
                pass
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

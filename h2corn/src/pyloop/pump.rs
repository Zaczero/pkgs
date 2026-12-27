//! The pump callable: a plain loop callback that performs all Python work
//! batched under one GIL hold — app task starts, duck-future resolutions,
//! and lifecycle operations.

use std::mem;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use pyo3::exceptions::asyncio::CancelledError;
use pyo3::prelude::*;

use crate::app_call::{AppCallArgs, DisableCancellation, HttpAppCall};
use crate::error::H2CornError;
use crate::http::app::HttpRequestBody;
use crate::http::fast::{self, DeferredResponse, FastBody, FastDispatchOutcome};
use crate::pyapi::errors::{SendAfterCloseError, into_pyerr};
use crate::pyloop::slot::SlotValue as _;
use crate::pyloop::{
    LoopAction, PumpEvent, RequestApplication, RequestSlot, RustFuture, Shard, ShardHandle,
    TaskSlot, UnraisableError, runtime,
};

enum DoneSlot {
    App(Arc<RequestSlot>),
    Value(Arc<TaskSlot<PyResult<Py<PyAny>>>>),
}

#[pyclass(frozen, immutable_type, name = "_Pump")]
pub(super) struct Pump {
    shard: Weak<ShardHandle>,
    /// Reused drain buffer; the pump runs on one thread, the mutex is
    /// uncontended and only satisfies `frozen`'s `Sync` requirement.
    batch: Mutex<Vec<PumpEvent>>,
}

/// Done-callback delivering a finished task's outcome to its slot.
///
/// The slot owner is taken on the call so the guard — and the scoped
/// runtime owner it holds — releases at callback time, even if this
/// callback object itself stays reachable afterwards (e.g. retained by a
/// cancelled Task's reference cycle until a GC pass).
#[pyclass(frozen, immutable_type, name = "_TaskDone", freelist = 64)]
struct TaskDone {
    slot: Mutex<Option<DoneSlot>>,
}

impl TaskDone {
    /// Never drop a slot or enter Python under the lock.
    fn claim(&self) -> Option<DoneSlot> {
        self.slot.lock().take()
    }

    fn attach(task: &Bound<'_, PyAny>, slot: DoneSlot) -> PyResult<()> {
        let callback = Bound::new(task.py(), Self {
            slot: Mutex::new(Some(slot)),
        })?;
        let Err(error) = on_done(task, callback.as_any()) else {
            return Ok(());
        };
        // Even a refused callback can be retained in a traceback. If
        // it already ran inline, its result is the only one to publish.
        if callback.get().claim().is_some() {
            return Err(error);
        }
        drop(callback);
        error.write_unraisable(task.py(), Some(task));
        Ok(())
    }
}

impl Pump {
    pub(super) fn into_callable(py: Python<'_>, shard: &Shard) -> PyResult<Py<PyAny>> {
        let pump = Py::new(py, Self {
            shard: Arc::downgrade(shard),
            batch: Mutex::new(Vec::new()),
        })?;
        Ok(pump.bind(py).getattr(pyo3::intern!(py, "run"))?.unbind())
    }
}

#[pymethods]
impl TaskDone {
    fn __call__(&self, py: Python<'_>, task: &Bound<'_, PyAny>) {
        let Some(slot) = self.claim() else {
            return;
        };
        match slot {
            DoneSlot::App(slot) => {
                fill_app_slot(py, &slot, task_outcome(py, task), Some(task));
            },
            DoneSlot::Value(slot) => {
                fill_value_slot(
                    py,
                    &slot,
                    task.call_method0(pyo3::intern!(py, "result"))
                        .map(Bound::unbind),
                    Some(task),
                );
            },
        }
    }
}

#[pymethods]
impl Pump {
    fn run(&self, py: Python<'_>) {
        let Some(shard) = self.shard.upgrade() else {
            return;
        };
        shard.drain_doorbell();
        shard.disarm();
        // Never hold the buffer's synchronization guard while calling into
        // Python. The mutex exists only to make this loop-affine cache `Sync`;
        // event processing can schedule arbitrary callbacks and does not need
        // access to the cache itself.
        let mut batch = mem::take(&mut *self.batch.lock());
        let more = shard.drain_batch(&mut batch);
        if more {
            // Re-arm before processing so the remainder runs next iteration
            // and producers do not pay a redundant threadsafe wakeup.
            shard.reschedule_local(py);
        }
        while let Some(event) = batch.pop() {
            process_event(py, &shard, event);
        }
        *self.batch.lock() = batch;
    }
}

fn process_event(py: Python<'_>, shard: &Shard, event: PumpEvent) {
    match event {
        PumpEvent::StartTask { args, slot } => {
            if let Err(err) = start_task(py, shard, args, &slot) {
                fill_app_slot(py, &slot, Err(H2CornError::from(err)), None);
            }
        },
        PumpEvent::Resolve { fut, payload } => {
            if let Some(fut) = fut
                .bind(py)
                .upgrade_as::<RustFuture>()
                .expect("the weak reference points to a RustFuture")
            {
                RustFuture::resolve(&fut.unbind(), py, payload);
            } else {
                payload.requeue();
            }
        },
        PumpEvent::Call { call, slot } => {
            let result =
                call(py, Arc::clone(shard)).and_then(|action| run_action(py, shard, action, &slot));
            if let Err(error) = result {
                fill_value_slot(py, &slot, Err(error), None);
            }
        },
        PumpEvent::ReleaseApp { app, done } => {
            drop(app);
            let _send_result = done.send(());
        },
        PumpEvent::CancelTask { task } => cancel_task(py, task.bind(py)),
        PumpEvent::DisconnectRequest { slot, finish } => {
            // The pump owns construction and the completion callback owns
            // settlement. Neither can leave us a task that needs a new observer.
            if let Some(slot) = slot.upgrade()
                && let Some(task) = slot.take_disconnected_task(shard.request_cleanup.get())
            {
                shard.disconnect_request(py, task, finish);
            }
        },
        PumpEvent::EndRequestGrace { pending } => shard.end_request_grace(py, pending),
        PumpEvent::ReportUnraisable { error } => {
            let error = match *error {
                UnraisableError::Python(error) => error,
                UnraisableError::H2Corn(error) => into_pyerr(error),
            };
            report_unaccepted_error(py, error, None);
        },
        PumpEvent::CallTrigger { trigger } => {
            // Nothing is waiting on an embedder's readiness or retirement
            // callback, so a failure has nowhere to propagate — which is what
            // `sys.unraisablehook` exists for. Dropping it left a server
            // accepting traffic while its readiness publication had failed.
            if let Err(err) = trigger.call0(py) {
                err.write_unraisable(py, Some(trigger.bind(py)));
            }
        },
        PumpEvent::Detach { fut, payload } => {
            shard.detach(py);
            RustFuture::resolve(&fut, py, payload);
        },
        PumpEvent::StopLoop => shard.stop_loop(py),
    }
}

/// A loop reader reuses its Context across requests. Neither a direct handler
/// nor the synchronous part of calling an ASGI app runs inside an asyncio Task.
/// Give each start its own copy, including a fresh one after a body probe.
fn start_task(
    py: Python<'_>,
    shard: &Shard,
    args: Box<AppCallArgs>,
    slot: &Arc<RequestSlot>,
) -> PyResult<()> {
    if !slot.start_request() {
        return Ok(());
    }
    if let AppCallArgs::Http(HttpAppCall {
        body: HttpRequestBody::Stream { disconnect, .. },
        ..
    }) = &*args
    {
        // Body failure orders cancellation behind pump ownership, even if
        // dispatch fails before constructing a Python task.
        disconnect.mark_app_started();
    }
    let context = pyo3_extra::types::copy_current_context(py)?.into_bound(py);
    std::cfg_select! {
        Py_LIMITED_API => {
            // The Stable ABI exposes neither PyContext_Enter nor PyContext_Exit.
            let call = Bound::new(py, RequestStart {
                request: Some((Arc::clone(shard), Arc::clone(slot), args)),
            })?;
            context.call_method1(pyo3::intern!(py, "run"), (call,))?;
            Ok(())
        },
        _ => {
            // SAFETY: this is a fresh, owned context on the attached loop thread.
            if unsafe { pyo3::ffi::PyContext_Enter(context.as_ptr()) } < 0 {
                return Err(PyErr::fetch(py));
            }
            let entered = EnteredContext(context);
            let result = start_request(py, shard, args, slot);
            drop(entered);
            result
        },
    }
}

#[cfg(not(Py_LIMITED_API))]
struct EnteredContext<'py>(Bound<'py, PyAny>);

#[cfg(not(Py_LIMITED_API))]
impl Drop for EnteredContext<'_> {
    fn drop(&mut self) {
        // SAFETY: paired with a successful enter on this thread. The bound
        // reference keeps the context alive and cannot cross threads.
        if unsafe { pyo3::ffi::PyContext_Exit(self.0.as_ptr()) } < 0 {
            let py = self.0.py();
            PyErr::fetch(py).write_unraisable(py, Some(&self.0));
        }
    }
}

/// Context.run needs a Python callable. Take the owned request once, so a
/// retained callable cannot redispatch the same request or keep its slot alive.
#[cfg(Py_LIMITED_API)]
#[pyclass(immutable_type, name = "_RequestStart", freelist = 64)]
struct RequestStart {
    request: Option<(Shard, Arc<RequestSlot>, Box<AppCallArgs>)>,
}

#[cfg(Py_LIMITED_API)]
#[pymethods]
impl RequestStart {
    fn __call__(&mut self, py: Python<'_>) -> PyResult<()> {
        let Some((shard, slot, args)) = self.request.take() else {
            return Ok(());
        };
        start_request(py, &shard, args, &slot)
    }
}

/// Keep the synchronous call and task construction in one context: the task
/// inherits the application's bindings, but the next pump event must not.
fn start_request(
    py: Python<'_>,
    shard: &Shard,
    args: Box<AppCallArgs>,
    slot: &Arc<RequestSlot>,
) -> PyResult<()> {
    let body = match &*args {
        AppCallArgs::Http(call) => FastBody::for_request(&call.ctx, &call.body),
        AppCallArgs::WebSocket(_) => None,
    };
    let application = shard.application_for_request(py, body)?;
    let coroutine = match application {
        RequestApplication::Asgi { app, state } => {
            let args = args.build(py, shard, state, slot)?;
            app.bind(py).call1((args.scope, args.receive, args.send))?
        },
        RequestApplication::Fast(fast, body) => {
            let AppCallArgs::Http(http_call) = &*args else {
                unreachable!("only HTTP requests allow fast dispatch")
            };
            let outcome =
                fast::dispatch(py, fast.get(), &http_call.ctx, body, &http_call.send_state)?;
            match outcome {
                FastDispatchOutcome::Wait(size) => {
                    if slot.defer_request() {
                        wait_for_body(Arc::clone(shard), Arc::clone(slot), args, size);
                    }
                    return Ok(());
                },
                FastDispatchOutcome::Task { start, data } => {
                    let AppCallArgs::Http(http_call) = *args else {
                        unreachable!()
                    };
                    http_call.start_provider_task(py, shard, slot, start, data)?
                },
                FastDispatchOutcome::AsgiTask {
                    start,
                    state,
                    data,
                    scope,
                } => {
                    let scope = scope.build_http(
                        py,
                        Some(state.bind(py).copy()?),
                        DisableCancellation(Arc::downgrade(slot)),
                    )?;
                    let AppCallArgs::Http(http_call) = *args else {
                        unreachable!()
                    };
                    let args = http_call.build(py, shard, scope, slot)?;
                    start
                        .bind(py)
                        .call1((data, args.scope, args.receive, args.send))?
                },
                FastDispatchOutcome::Handled => {
                    fill_app_slot(py, slot, Ok(()), None);
                    return Ok(());
                },
                FastDispatchOutcome::Deferred(response) => {
                    finish_after_delivery(Arc::clone(shard), Arc::clone(slot), response);
                    return Ok(());
                },
            }
        },
    };

    let task = shard.construct_task(py, &coroutine).inspect_err(|_| {
        // A refusing task factory leaves a fresh coroutine with us. Do not
        // close an arbitrary awaitable or replace the scheduling error.
        if let Err(error) = py
            .import("h2corn._lifespan")
            .and_then(|module| module.call_method1("_close_rejected_coroutine", (&coroutine,)))
        {
            error.write_unraisable(py, Some(&coroutine));
        }
    })?;

    // Eager tasks for fully-buffered requests complete inside the
    // constructor: deliver the outcome now — zero callbacks, zero Handles.
    match task_is_done(py, &task) {
        Ok(true) => {
            fill_app_slot(py, slot, task_outcome(py, &task), Some(&task));
            return Ok(());
        },
        Ok(false) => {},
        // Even a task-like proxy without a usable done() can still notify.
        Err(error) => error.write_unraisable(py, Some(&task)),
    }

    // Admission transfers to the completion callback *before* publication.
    // Only a task we cannot observe at all needs an emergency stop. Queue it
    // behind any disconnect the request already issued during construction.
    if let Err(error) = TaskDone::attach(&task, DoneSlot::App(Arc::clone(slot))) {
        shard.push(PumpEvent::CancelTask {
            task: task.unbind(),
        });
        return Err(error);
    }
    if let Some(task) = slot.set_task(task.unbind()) {
        cancel_task(py, task.bind(py));
    }
    Ok(())
}

/// Never ask an application task factory to acknowledge readiness or
/// authorize cleanup of resources held by an already running application.
fn run_action(
    py: Python<'_>,
    shard: &Shard,
    action: LoopAction,
    slot: &Arc<TaskSlot<PyResult<Py<PyAny>>>>,
) -> PyResult<()> {
    let task = match action {
        LoopAction::Complete => {
            fill_value_slot(py, slot, Ok(py.None()), None);
            return Ok(());
        },
        LoopAction::Future(future) => future.into_bound(py),
        LoopAction::Coroutine(coro) => shard.task_type.bind(py).call1((coro,))?,
    };
    // Abandonment may race task construction. Attach before publishing so
    // loop-side cleanup and guard release are never skipped.
    TaskDone::attach(&task, DoneSlot::Value(Arc::clone(slot)))?;
    if let Some(task) = slot.set_task(task.unbind()) {
        cancel_task(py, task.bind(py));
    }
    Ok(())
}

fn task_is_done(py: Python<'_>, task: &Bound<'_, PyAny>) -> PyResult<bool> {
    task_status(task, |error| error.write_unraisable(py, Some(task)))
}

pub(super) fn task_status(task: &Bound<'_, PyAny>, report: impl FnOnce(PyErr)) -> PyResult<bool> {
    let py = task.py();
    let done = pyo3::intern!(py, "done");
    task.call_method0(done)
        .and_then(|value| value.is_truthy())
        .or_else(|error| {
            recover_observation(task, error, report, |base| {
                base.call_method1(done, (task,))?.is_truthy()
            })
        })
}

/// A tracer can wrap and register the callback *then* raise. TaskDone takes
/// ownership once, even on a second delivery.
fn on_done(task: &Bound<'_, PyAny>, callback: &Bound<'_, PyAny>) -> PyResult<()> {
    let add = pyo3::intern!(task.py(), "add_done_callback");
    if let Err(error) = task.call_method1(add, (callback,)) {
        recover_observation(
            task,
            error,
            |err| err.write_unraisable(task.py(), Some(task)),
            |base| base.call_method1(add, (task, callback)).map(drop),
        )?;
    }
    Ok(())
}

/// Scheduling already succeeded. An observer failure isn't the application's
/// result: recover the concrete Future's bookkeeping, not the work or result().
fn recover_observation<T>(
    task: &Bound<'_, PyAny>,
    error: PyErr,
    report: impl FnOnce(PyErr),
    recover: impl FnOnce(&Bound<'_, PyAny>) -> PyResult<T>,
) -> PyResult<T> {
    let py = task.py();
    let base = py.import("asyncio")?.getattr("Future")?;
    if !task.get_type().is_subclass(&base)? {
        return Err(error);
    }
    let result = recover(&base);
    report(error);
    result
}

fn task_outcome(py: Python<'_>, task: &Bound<'_, PyAny>) -> Result<(), H2CornError> {
    match task.call_method0(pyo3::intern!(py, "result")) {
        Ok(_) => Ok(()),
        // An application that let our own closed-stream error escape did not
        // fail: the ASGI spec has the server raise that error, and says the
        // server should not then log the exception it raised itself. Reporting
        // it blamed the application for h2corn's own signal -- and whether the
        // application ever saw it depended on a race the response driver won on
        // some interpreters and lost on others.
        Err(err) if err.is_instance_of::<SendAfterCloseError>(py) => Ok(()),
        Err(err) => Err(H2CornError::from(err)),
    }
}

pub(super) fn cancel_task(py: Python<'_>, task: &Bound<'_, PyAny>) {
    if let Err(err) = task.call_method0(pyo3::intern!(py, "cancel")) {
        err.write_unraisable(py, Some(task));
    }
}

fn fill_app_slot(
    py: Python<'_>,
    slot: &Arc<RequestSlot>,
    outcome: Result<(), H2CornError>,
    object: Option<&Bound<'_, PyAny>>,
) {
    if let Err(outcome) = slot.fill_request(outcome) {
        slot.finish_disconnect();
        if let Err(error) = outcome {
            report_unaccepted_error(py, into_pyerr(error), object);
        }
    }
}

/// Re-enter the same loop in a fresh context. Keep the original admission
/// in the slot; a read failure or disconnect cancels its request driver,
/// which closes the input and prevents the queued start from running.
fn wait_for_body(shard: Shard, slot: Arc<RequestSlot>, mut args: Box<AppCallArgs>, size: usize) {
    runtime().spawn(async move {
        let AppCallArgs::Http(call) = &mut *args else {
            unreachable!()
        };
        let HttpRequestBody::Stream { rx, disconnect } =
            mem::replace(&mut call.body, HttpRequestBody::NoBody)
        else {
            unreachable!("only streaming requests can wait for a body")
        };
        if let Some(body) = crate::bridge::collect_request_body(rx, disconnect, size).await
            && call.send_state.promote_buffered_input()
        {
            call.body = HttpRequestBody::Single(body);
            shard.push(PumpEvent::StartTask { args, slot });
        }
    });
}

/// Finish a fast request once its response is admitted. The slot keeps the
/// request's admission until then, and the response driver keeps waiting.
fn finish_after_delivery(shard: Shard, slot: Arc<RequestSlot>, response: DeferredResponse) {
    runtime().spawn(async move {
        let outcome = response.deliver().await.map_err(H2CornError::from);
        if let Err(unaccepted) = slot.fill_request(outcome) {
            unaccepted.report_unaccepted(&shard);
        }
    });
}

fn fill_value_slot(
    py: Python<'_>,
    slot: &Arc<TaskSlot<PyResult<Py<PyAny>>>>,
    outcome: PyResult<Py<PyAny>>,
    object: Option<&Bound<'_, PyAny>>,
) {
    if let Err(Err(error)) = slot.fill(outcome) {
        report_unaccepted_error(py, error, object);
    }
}

fn report_unaccepted_error(py: Python<'_>, error: PyErr, object: Option<&Bound<'_, PyAny>>) {
    if !error.is_instance_of::<CancelledError>(py) {
        error.write_unraisable(py, object);
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use parking_lot::Mutex;
    use pyo3::prelude::*;
    use pyo3::types::{PyDict, PyList, PyWeakrefReference};

    use super::{DoneSlot, TaskDone, fill_app_slot, fill_value_slot, process_event};
    use crate::error::H2CornError;
    use crate::pyloop::{
        PumpEvent, ResolveOp, ResolvePayload, ShardHandle, TaskSlot, new_rust_future,
    };
    use crate::runtime::{
        ApplicationFailure, RequestTaskGuard, test_fixtures, try_acquire_request_admission,
    };

    /// `sys.unraisablehook` is process-wide. Take this before attaching, so a
    /// waiting test does not hold the interpreter.
    static UNRAISABLE_HOOK: Mutex<()> = Mutex::new(());

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn abandoned_receive_requeues_an_in_flight_event() {
        struct Event(Arc<AtomicBool>);
        impl ResolveOp for Event {
            fn convert(&self, _py: Python<'_>) -> PyResult<Py<PyAny>> {
                Err(pyo3::exceptions::PyRuntimeError::new_err(
                    "an abandoned future cannot consume the event",
                ))
            }
            fn requeue(self: Box<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        Python::initialize();
        Python::attach(|py| {
            let shard = ShardHandle::test_stub(py);
            let future = new_rust_future(py, &shard).unwrap();
            let weak = PyWeakrefReference::new(future.bind(py).as_any())
                .unwrap()
                .unbind();
            drop(future);
            let requeued = Arc::new(AtomicBool::new(false));
            process_event(py, &shard, PumpEvent::Resolve {
                fut: weak,
                payload: ResolvePayload::Op(Box::new(Event(Arc::clone(&requeued)))),
            });
            drop(shard);
            assert!(requeued.load(Ordering::SeqCst));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn application_failure_is_published_before_waking_the_response_driver() {
        struct Failure(AtomicBool);
        impl ApplicationFailure for Failure {
            fn application_failed(&self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        struct DriverWake {
            failure: Arc<Failure>,
            observed: AtomicBool,
        }
        impl Wake for DriverWake {
            fn wake(self: Arc<Self>) {
                self.observed
                    .store(self.failure.0.load(Ordering::Relaxed), Ordering::Relaxed);
            }
        }

        Python::initialize();
        Python::attach(|py| {
            let app = test_fixtures::app_runtime(py);
            let failure = Arc::new(Failure(AtomicBool::new(false)));
            let slot = TaskSlot::with_guard(RequestTaskGuard::new(
                try_acquire_request_admission(&app).unwrap(),
                test_fixtures::connection_context_for(Arc::clone(&app)),
                Some(Arc::clone(&failure) as Arc<dyn ApplicationFailure>),
            ));
            let wake = Arc::new(DriverWake {
                failure,
                observed: AtomicBool::new(false),
            });
            let waker = Waker::from(Arc::clone(&wake));
            let mut context = Context::from_waker(&waker);
            let mut waiter = pin!(Arc::clone(&slot).wait(app.main_shard()));
            assert!(waiter.as_mut().poll(&mut context).is_pending());

            fill_app_slot(
                py,
                &slot,
                Err(H2CornError::from(pyo3::exceptions::PyValueError::new_err(
                    "application failed before sending a response",
                ))),
                None,
            );

            assert!(wake.observed.load(Ordering::Relaxed));
            assert!(matches!(
                waiter.as_mut().poll(&mut context),
                Poll::Ready(Err(_))
            ));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn abandoned_task_cancel_failure_reaches_unraisable_hook() {
        let _hook = UNRAISABLE_HOOK.lock();
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            let reported = PyList::empty(py);
            let sys = PyModule::import(py, "sys").unwrap();
            let original_hook = sys.getattr("unraisablehook").unwrap();
            sys.setattr("unraisablehook", reported.getattr("append").unwrap())
                .unwrap();
            py.run(
                pyo3::ffi::c_str!(
                    "class Task:\n\
                     \x20   def cancel(self):\n\
                     \x20       raise RuntimeError('planned cancel failure')\n\
                     task = Task()"
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let task = locals.get_item("task").unwrap().unwrap().unbind();
            let shard = ShardHandle::test_stub(py);

            process_event(py, &shard, PumpEvent::CancelTask { task });

            assert_eq!(reported.len(), 1);
            let unraisable = reported.get_item(0).unwrap();
            assert_eq!(
                unraisable
                    .getattr("exc_value")
                    .unwrap()
                    .str()
                    .unwrap()
                    .to_string_lossy(),
                "planned cancel failure"
            );
            assert!(
                unraisable
                    .getattr("object")
                    .unwrap()
                    .is(locals.get_item("task").unwrap().unwrap())
            );
            sys.setattr("unraisablehook", original_hook).unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn abandoned_task_cancel_success_does_not_call_unraisable_hook() {
        let _hook = UNRAISABLE_HOOK.lock();
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            let reported = PyList::empty(py);
            let sys = PyModule::import(py, "sys").unwrap();
            let original_hook = sys.getattr("unraisablehook").unwrap();
            sys.setattr("unraisablehook", reported.getattr("append").unwrap())
                .unwrap();
            py.run(
                pyo3::ffi::c_str!(
                    "class Task:\n\
                     \x20   def cancel(self):\n\
                     \x20       return True\n\
                     task = Task()"
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let task = locals.get_item("task").unwrap().unwrap().unbind();
            let shard = ShardHandle::test_stub(py);

            process_event(py, &shard, PumpEvent::CancelTask { task });

            assert!(reported.is_empty());
            sys.setattr("unraisablehook", original_hook).unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn failed_task_outcome_without_a_waiter_reaches_unraisable_hook() {
        let _hook = UNRAISABLE_HOOK.lock();
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            let reported = PyList::empty(py);
            let sys = PyModule::import(py, "sys").unwrap();
            let original_hook = sys.getattr("unraisablehook").unwrap();
            sys.setattr("unraisablehook", reported.getattr("append").unwrap())
                .unwrap();
            py.run(
                pyo3::ffi::c_str!(
                    "class Task:\n\
                     \x20   def result(self):\n\
                     \x20       raise RuntimeError('planned abandoned task failure')\n\
                     task = Task()"
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let shard = ShardHandle::test_stub(py);
            let slot = TaskSlot::<PyResult<Py<PyAny>>>::new();
            let waiter = Arc::clone(&slot).wait(Arc::clone(&shard));
            drop(waiter);
            let callback = Py::new(py, TaskDone {
                slot: Mutex::new(Some(DoneSlot::Value(Arc::clone(&slot)))),
            })
            .unwrap();
            callback
                .bind(py)
                .call1((locals.get_item("task").unwrap().unwrap(),))
                .unwrap();

            assert_eq!(reported.len(), 1);
            assert_eq!(
                reported
                    .get_item(0)
                    .unwrap()
                    .getattr("exc_value")
                    .unwrap()
                    .str()
                    .unwrap()
                    .to_string_lossy(),
                "planned abandoned task failure"
            );
            sys.setattr("unraisablehook", original_hook).unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn failed_application_task_without_a_waiter_reaches_unraisable_hook() {
        let _hook = UNRAISABLE_HOOK.lock();
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            let reported = PyList::empty(py);
            let sys = PyModule::import(py, "sys").unwrap();
            let original_hook = sys.getattr("unraisablehook").unwrap();
            sys.setattr("unraisablehook", reported.getattr("append").unwrap())
                .unwrap();
            py.run(
                pyo3::ffi::c_str!(
                    "class Task:\n\
                     \x20   def result(self):\n\
                     \x20       raise RuntimeError('planned abandoned application failure')\n\
                     task = Task()"
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let app = test_fixtures::app_runtime(py);
            let slot = TaskSlot::with_guard(test_fixtures::request_task_guard(&app));
            let waiter = Arc::clone(&slot).wait(app.main_shard());
            drop(waiter);
            let callback = Py::new(py, TaskDone {
                slot: Mutex::new(Some(DoneSlot::App(Arc::clone(&slot)))),
            })
            .unwrap();
            callback
                .bind(py)
                .call1((locals.get_item("task").unwrap().unwrap(),))
                .unwrap();

            assert_eq!(reported.len(), 1);
            assert_eq!(
                reported
                    .get_item(0)
                    .unwrap()
                    .getattr("exc_value")
                    .unwrap()
                    .str()
                    .unwrap()
                    .to_string_lossy(),
                "planned abandoned application failure"
            );
            sys.setattr("unraisablehook", original_hook).unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn cancelled_task_outcome_without_a_waiter_stays_silent() {
        let _hook = UNRAISABLE_HOOK.lock();
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            let reported = PyList::empty(py);
            let sys = PyModule::import(py, "sys").unwrap();
            let original_hook = sys.getattr("unraisablehook").unwrap();
            sys.setattr("unraisablehook", reported.getattr("append").unwrap())
                .unwrap();
            py.run(
                pyo3::ffi::c_str!(
                    "import asyncio\n\
                     class Task:\n\
                     \x20   def result(self):\n\
                     \x20       raise asyncio.CancelledError('expected cancellation')\n\
                     task = Task()"
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let shard = ShardHandle::test_stub(py);
            let slot = TaskSlot::<PyResult<Py<PyAny>>>::new();
            let waiter = Arc::clone(&slot).wait(Arc::clone(&shard));
            drop(waiter);
            let callback = Py::new(py, TaskDone {
                slot: Mutex::new(Some(DoneSlot::Value(Arc::clone(&slot)))),
            })
            .unwrap();
            callback
                .bind(py)
                .call1((locals.get_item("task").unwrap().unwrap(),))
                .unwrap();

            assert!(
                reported.is_empty(),
                "unexpected unraisable: {}",
                reported
                    .get_item(0)
                    .unwrap()
                    .getattr("exc_type")
                    .unwrap()
                    .getattr("__name__")
                    .unwrap()
                    .extract::<String>()
                    .unwrap()
            );
            sys.setattr("unraisablehook", original_hook).unwrap();
        });
    }

    #[test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "process_event consumes and reports the owned Python exception on its loop thread"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn completed_failure_abandoned_before_poll_reaches_unraisable_hook() {
        let _hook = UNRAISABLE_HOOK.lock();
        Python::initialize();
        Python::attach(|py| {
            let reported = PyList::empty(py);
            let sys = PyModule::import(py, "sys").unwrap();
            let original_hook = sys.getattr("unraisablehook").unwrap();
            sys.setattr("unraisablehook", reported.getattr("append").unwrap())
                .unwrap();
            let shard = ShardHandle::test_stub(py);
            let slot = TaskSlot::<PyResult<Py<PyAny>>>::new();
            let waiter = Arc::clone(&slot).wait(Arc::clone(&shard));

            fill_value_slot(
                py,
                &slot,
                Err(pyo3::exceptions::PyRuntimeError::new_err(
                    "planned completed failure",
                )),
                None,
            );
            drop(waiter);
            let event = shard
                .queue
                .lock()
                .pop_front()
                .expect("abandoning a completed error queues its report");
            process_event(py, &shard, event);

            assert_eq!(reported.len(), 1);
            assert_eq!(
                reported
                    .get_item(0)
                    .unwrap()
                    .getattr("exc_value")
                    .unwrap()
                    .str()
                    .unwrap()
                    .to_string_lossy(),
                "planned completed failure"
            );
            sys.setattr("unraisablehook", original_hook).unwrap();
        });
    }

    #[test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "process_event converts the native error under Python attachment on the owning loop"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn completed_application_failure_abandoned_before_poll_reaches_unraisable_hook() {
        let _hook = UNRAISABLE_HOOK.lock();
        Python::initialize();
        Python::attach(|py| {
            let reported = PyList::empty(py);
            let sys = PyModule::import(py, "sys").unwrap();
            let original_hook = sys.getattr("unraisablehook").unwrap();
            sys.setattr("unraisablehook", reported.getattr("append").unwrap())
                .unwrap();
            let app = test_fixtures::app_runtime(py);
            let slot = TaskSlot::with_guard(test_fixtures::request_task_guard(&app));
            let waiter = Arc::clone(&slot).wait(app.main_shard());
            slot.fill_request(Err(H2CornError::from(
                pyo3::exceptions::PyRuntimeError::new_err("planned completed app failure"),
            )))
            .expect("waiter accepts the first task outcome");

            drop(waiter);
            let event = app
                .main_shard()
                .queue
                .lock()
                .pop_front()
                .expect("abandoning a completed app error queues its report");
            process_event(py, &app.main_shard(), event);

            assert_eq!(reported.len(), 1);
            assert_eq!(
                reported
                    .get_item(0)
                    .unwrap()
                    .getattr("exc_value")
                    .unwrap()
                    .str()
                    .unwrap()
                    .to_string_lossy(),
                "planned completed app failure"
            );
            sys.setattr("unraisablehook", original_hook).unwrap();
        });
    }
}

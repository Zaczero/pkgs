use std::ffi::CStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pyo3::ffi::c_str;
use pyo3::prelude::*;
#[cfg(not(PyPy))]
use pyo3::types::iterator::PySendResult;
use pyo3::types::{PyDict, PyWeakrefReference};

use super::{ResolveOp, ResolvePayload, RustFuture, new_rust_future};
use crate::pyapi::collect_cycles;
use crate::pyloop::ShardHandle;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn a_late_ticket_cancels_only_if_cancellation_won() {
    #[derive(Default)]
    struct Tickets(AtomicUsize);
    impl super::CancelTicket for Tickets {
        fn cancel(&self, ticket: u64) {
            assert_eq!(ticket, 42);
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let shard = ShardHandle::test_stub(py);
        let tickets = Arc::new(Tickets::default());
        for early in [true, false] {
            let future = new_rust_future(py, &shard)?;
            let install = || {
                future
                    .get()
                    .set_cancel_ticket(Arc::clone(&tickets) as Arc<dyn super::CancelTicket>, 42);
            };
            if early {
                install();
            }
            assert!(RustFuture::cancel(future.bind(py), None)?);
            if !early {
                install();
            }
        }
        assert_eq!(tickets.0.load(Ordering::Relaxed), 2);
        for result in [
            Ok(py.None()),
            Err(pyo3::exceptions::PyValueError::new_err("failed")),
        ] {
            let future = new_rust_future(py, &shard)?;
            RustFuture::resolve(&future, py, ResolvePayload::Simple(Box::new(|_| result)));
            future
                .get()
                .set_cancel_ticket(Arc::clone(&tickets) as Arc<dyn super::CancelTicket>, 42);
            assert_eq!(Arc::strong_count(&tickets), 1);
        }
        drop(shard);
        assert_eq!(tickets.0.load(Ordering::Relaxed), 2);
        Ok(())
    })
    .unwrap();
}

#[rstest::rstest]
#[case::none(c_str!("None"))]
#[case::event(c_str!("{'type': 'http.request'}"))]
#[case::tuple(c_str!("('first', 'second')"))]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn await_steps_preserve_result_identity(#[case] result: &CStr) {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let future = new_rust_future(py, &ShardHandle::test_stub(py))?;
        let expected = py.eval(result, None, None)?;
        let globals = PyDict::new(py);
        globals.set_item("future", &future)?;
        globals.set_item("expected", &expected)?;
        py.run(
            c_str!(
                r#"
async def consume():
    return await future

assert not future._asyncio_future_blocking
for advance in (lambda: next(future), future.send):
    assert advance() is future
    assert future._asyncio_future_blocking
    future._asyncio_future_blocking = False
"#
            ),
            Some(&globals),
            None,
        )?;
        #[cfg(not(PyPy))]
        let (iterator, none) = {
            let iterator = future.bind(py).try_iter()?;
            let none = py.None();
            assert!(matches!(iterator.send(none.bind(py))?,
                PySendResult::Next(value) if value.is(future.bind(py))));
            assert!(
                future
                    .bind(py)
                    .getattr("_asyncio_future_blocking")?
                    .is_truthy()?
            );
            (iterator, none)
        };
        let coroutine = globals.get_item("consume")?.unwrap().call0()?;
        assert!(
            coroutine
                .call_method1("send", (py.None(),))?
                .is(future.bind(py))
        );
        let resolved = expected.clone().unbind();
        RustFuture::resolve(
            &future,
            py,
            ResolvePayload::Simple(Box::new(|_| Ok(resolved))),
        );
        #[cfg(not(PyPy))]
        {
            assert!(matches!(iterator.send(none.bind(py))?,
                PySendResult::Return(value) if value.is(&expected)));
        }
        globals.set_item("coroutine", coroutine)?;
        py.run(
            c_str!(
                r#"
import asyncio

assert future.result() is expected
assert asyncio.run(consume()) is expected
for operation in (lambda: coroutine.send(None), lambda: next(future), future.send):
    try:
        operation()
    except StopIteration as exc:
        assert exc.value is expected
    else:
        raise AssertionError('resolved future did not stop')

try:
    future.send(None)
except StopIteration as exc:
    assert exc.args == (expected,)
else:
    raise AssertionError('resolved future.send did not stop')
"#
            ),
            Some(&globals),
            None,
        )
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn await_steps_propagate_failures_and_cancellation() {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let shard = ShardHandle::test_stub(py);
        let failed = new_rust_future(py, &shard)?;
        let error = pyo3::exceptions::PyValueError::new_err("conversion failed");
        let globals = PyDict::new(py);
        globals.set_item("error", error.value(py))?;
        globals.set_item("failed", &failed)?;
        RustFuture::resolve(
            &failed,
            py,
            ResolvePayload::Simple(Box::new(|_| Err(error))),
        );
        for name in ["cancelled", "cancelled_with_message", "closed"] {
            globals.set_item(name, new_rust_future(py, &shard)?)?;
        }
        drop(shard);
        py.run(
            c_str!(
                r#"
import asyncio

async def consume(future):
    return await future

def observe(operation, exc_type):
    try:
        operation()
    except exc_type as exc:
        return exc
    raise AssertionError('future did not raise')

assert cancelled.cancel()
assert cancelled_with_message.cancel('client disconnected')
closed.close()
for future, exc_type, args in (
    (failed, ValueError, ('conversion failed',)),
    (cancelled, asyncio.CancelledError, ()),
    (cancelled_with_message, asyncio.CancelledError, ('client disconnected',)),
    (closed, asyncio.CancelledError, ()),
):
    for operation in (lambda: asyncio.run(consume(future)), lambda: next(future), future.send):
        exc = observe(operation, exc_type)
        assert exc.args == args
        if future is failed:
            assert exc is error
"#
            ),
            Some(&globals),
            None,
        )?;
        #[cfg(not(PyPy))]
        {
            use pyo3::exceptions::asyncio::CancelledError;

            let none = py.None();
            let err = failed.bind(py).try_iter()?.send(none.bind(py)).unwrap_err();
            assert!(err.value(py).is(globals.get_item("error")?.unwrap()));
            let cancelled = globals.get_item("cancelled_with_message")?.unwrap();
            let err = cancelled.try_iter()?.send(none.bind(py)).unwrap_err();
            assert!(err.is_instance_of::<CancelledError>(py));
            assert_eq!(
                err.value(py).getattr("args")?.extract::<(String,)>()?.0,
                "client disconnected"
            );
        }
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn conversion_gc_callback_can_reenter_future() {
    const CHILD: &str = "H2CORN_CONVERSION_GC_CHILD";
    Python::initialize();
    Python::attach(|py| {
        if std::env::var_os(CHILD).is_some() {
            let future = new_rust_future(py, &ShardHandle::test_stub(py)).expect("future");
            let locals = PyDict::new(py);
            locals.set_item("future", &future).expect("future local");
            py.run(
                c_str!(
                    r#"
import gc
observed = []
def on_gc(phase, info):
    if phase == "start":
        observed.append(future.done())
gc.callbacks.append(on_gc)
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .expect("GC callback");
            let locals_for_conversion = locals.clone().unbind();
            RustFuture::resolve(
                &future,
                py,
                ResolvePayload::Simple(Box::new(move |py| {
                    py.run(
                        c_str!("gc.collect()"),
                        Some(locals_for_conversion.bind(py)),
                        None,
                    )?;
                    Ok(py.None())
                })),
            );
            py.run(
                c_str!(
                    r#"
gc.callbacks.remove(on_gc)
assert observed == [False], observed
assert future.done()
assert future.result() is None
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .expect("reentrant collection");
            return;
        }
        let locals = PyDict::new(py);
        locals
            .set_item(
                "executable",
                std::env::current_exe()
                    .expect("test executable")
                    .to_string_lossy()
                    .as_ref(),
            )
            .expect("executable local");
        py.run(
            c_str!(
                r#"
import os
import subprocess
environment = os.environ.copy()
environment["H2CORN_CONVERSION_GC_CHILD"] = "1"
child = subprocess.run([executable, "conversion_gc_callback_can_reenter_future"],
                       env=environment, capture_output=True, text=True, timeout=3)
assert child.returncode == 0, (child.stdout, child.stderr)
"#
            ),
            Some(&locals),
            Some(&locals),
        )
        .expect("conversion must not deadlock in GC");
    });
}

#[rstest::rstest]
#[case::cancel_message(c_str!("assert future.cancel(msg=future)"))]
#[case::pending_callback(c_str!("future.add_done_callback(lambda _, captured=future: None)"))]
#[case::callback_context(c_str!(r#"
import contextvars
key = contextvars.ContextVar("future")
key.set(future)
future.add_done_callback(lambda _: None)
key.set(None)
"#))]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn python_cycles_are_collected(#[case] setup: &CStr) {
    Python::initialize();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("test runtime");
    let waiter = runtime.spawn(std::future::pending::<()>());
    Python::attach(|py| {
        let future = new_rust_future(py, &ShardHandle::test_stub(py)).expect("future");
        future.get().set_abort(waiter.abort_handle());
        let locals = PyDict::new(py);
        let weak = PyWeakrefReference::new(future.bind(py).as_any()).unwrap();
        locals.set_item("future", future).expect("future local");
        py.run(setup, Some(&locals), Some(&locals)).expect("cycle");
        locals.del_item("future").unwrap();
        collect_cycles(py);
        assert!(weak.upgrade().is_none());
    });
    let error = runtime
        .block_on(waiter)
        .expect_err("clearing a pending cycle aborts its waiter");
    assert!(error.is_cancelled());
}

#[rstest::rstest]
#[case::result(false)]
#[case::exception(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn completed_value_cycles_are_collected(#[case] failure: bool) {
    Python::initialize();
    Python::attach(|py| {
        let future = new_rust_future(py, &ShardHandle::test_stub(py)).expect("future");
        let weak = PyWeakrefReference::new(future.bind(py).as_any()).unwrap();
        let captured = future.clone_ref(py);
        RustFuture::resolve(
            &future,
            py,
            ResolvePayload::Simple(Box::new(move |py| {
                if failure {
                    let error = pyo3::exceptions::PyValueError::new_err("resolution failed");
                    error.value(py).setattr("future", captured)?;
                    Err(error)
                } else {
                    Ok(captured.into_any())
                }
            })),
        );
        drop(future);
        collect_cycles(py);
        assert!(weak.upgrade().is_none());
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn future_loop_cycle_does_not_retain_shard() {
    Python::initialize();
    Python::attach(|py| {
        let event_loop = py
            .import("asyncio")
            .expect("asyncio")
            .call_method0("new_event_loop")
            .expect("loop");
        let shard = ShardHandle::from_event_loop(py, &event_loop, crate::config::LogFormat::Text)
            .expect("shard");
        let weak_shard = Arc::downgrade(&shard);
        let future = new_rust_future(py, &shard).expect("future");
        drop(shard);
        assert!(weak_shard.upgrade().is_none());
        let weak_future = PyWeakrefReference::new(future.bind(py).as_any()).unwrap();
        let weak_loop = PyWeakrefReference::new(&event_loop).unwrap();
        event_loop.call_method0("close").unwrap();
        event_loop.setattr("future", future).unwrap();
        drop(event_loop);
        collect_cycles(py);
        assert!(weak_future.upgrade().is_none());
        assert!(weak_loop.upgrade().is_none());
    });
}

struct ReentrantResolve {
    future: Py<RustFuture>,
    converted: Arc<AtomicUsize>,
    requeued: Arc<AtomicUsize>,
    cancel_during_conversion: bool,
}

impl ResolveOp for ReentrantResolve {
    #[expect(
        clippy::panic_in_result_fn,
        reason = "the test asserts the resolution contract from its conversion callback"
    )]
    fn convert(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.converted.fetch_add(1, Ordering::Relaxed);
        assert!(!self.future.get().done());
        if self.cancel_during_conversion {
            assert!(RustFuture::cancel(self.future.bind(py), None)?);
        }
        Ok(41_u32.into_pyobject(py)?.into_any().unbind())
    }

    fn requeue(self: Box<Self>) {
        self.requeued.fetch_add(1, Ordering::Relaxed);
    }
}

#[rstest::rstest]
#[case::before(true, false, 0, 1)]
#[case::during(false, true, 1, 1)]
#[case::after(false, false, 1, 0)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn cancellation_owns_exactly_one_requeue(
    #[case] cancel_before: bool,
    #[case] cancel_during: bool,
    #[case] conversions: usize,
    #[case] requeues: usize,
) {
    Python::initialize();
    Python::attach(|py| {
        let event_loop = py
            .import("asyncio")
            .expect("asyncio")
            .call_method0("new_event_loop")
            .expect("loop");
        let shard = ShardHandle::from_event_loop(py, &event_loop, crate::config::LogFormat::Text)
            .expect("shard");
        let future = new_rust_future(py, &shard).expect("future");
        drop(shard);
        let locals = PyDict::new(py);
        locals.set_item("future", &future).expect("future local");
        locals
            .set_item("event_loop", &event_loop)
            .expect("loop local");
        py.run(c_str!("calls = []\nfuture.add_done_callback(lambda future: calls.append(future.cancelled()))"), Some(&locals), Some(&locals)).expect("callback");
        if cancel_before {
            assert!(RustFuture::cancel(future.bind(py), None).expect("cancel"));
        }
        let converted = Arc::new(AtomicUsize::new(0));
        let requeued = Arc::new(AtomicUsize::new(0));
        RustFuture::resolve(
            &future,
            py,
            ResolvePayload::Op(Box::new(ReentrantResolve {
                future: future.clone_ref(py),
                converted: Arc::clone(&converted),
                requeued: Arc::clone(&requeued),
                cancel_during_conversion: cancel_during,
            })),
        );
        assert_eq!(converted.load(Ordering::Relaxed), conversions);
        assert_eq!(requeued.load(Ordering::Relaxed), requeues);
        assert!(!RustFuture::cancel(future.bind(py), None).expect("cancel after resolution"));
        if !cancel_before && !cancel_during {
            assert_eq!(
                future
                    .get()
                    .result(py)
                    .expect("result")
                    .extract::<u32>(py)
                    .expect("integer result"),
                41
            );
        }
        py.run(
            c_str!(
                r#"
import asyncio
event_loop.run_until_complete(asyncio.sleep(0))
assert calls == [future.cancelled()], calls
event_loop.close()
"#
            ),
            Some(&locals),
            Some(&locals),
        )
        .expect("one completion callback");
    });
}

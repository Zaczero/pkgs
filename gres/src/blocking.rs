//! Blocking Future polling with zero timer-wheel contention, portable SIGINT checks,
//! zero-yield coroutine stepping, and one-shot session deadline timers.
#[cfg(unix)]
pub(crate) mod direct;
use std::cell::Cell;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use pyo3::PyTypeInfo as _;
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyType;
use pyo3_extra::coro::{CoroStep, step_coroutine};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;

/// Signal check interval on the Python main thread. Operations finishing sooner incur zero
/// re-attaches and zero extra syscalls; worker threads never poll signals at all.
const MAIN_SIGNAL_SLICE: Duration = Duration::from_millis(50);

struct ParkWaker {
    thread: Thread,
    notified: AtomicBool,
}
impl Wake for ParkWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if !self.notified.swap(true, Ordering::AcqRel) {
            self.thread.unpark();
        }
    }
}

thread_local! {
    static PARK_WAKER: (Arc<ParkWaker>, Waker) = {
        let park = Arc::new(ParkWaker {
            thread: thread::current(),
            notified: AtomicBool::new(false),
        });
        let waker = Waker::from(Arc::clone(&park));
        (park, waker)
    };
    static MAIN_THREAD_CACHE: Cell<Option<(u32, bool)>> = const { Cell::new(None) };
}

static MAIN_THREAD_IDENT: parking_lot::Mutex<Option<(u32, u64)>> = parking_lot::Mutex::new(None);

/// Check whether the current OS thread is Python's main thread without repeated Python calls.
/// Caches `(pid, is_main)` per thread so forks recompute safely.
fn is_main_thread(py: Python<'_>) -> bool {
    let pid = std::process::id();
    if let Some((cached_pid, is_main)) = MAIN_THREAD_CACHE.get()
        && cached_pid == pid
    {
        return is_main;
    }
    // SAFETY: called on an attached Python thread.
    let current = unsafe { pyo3::ffi::PyThread_get_thread_ident() } as u64;
    let cached = *MAIN_THREAD_IDENT.lock();
    let main_ident = match cached {
        Some((stored_pid, ident)) if stored_pid == pid => ident,
        _ => {
            let fetched = py
                .import("threading")
                .and_then(|m| m.call_method0("main_thread"))
                .and_then(|t| t.getattr("ident"))
                .and_then(|id| id.extract::<u64>())
                .unwrap_or(0);
            if fetched != 0 {
                *MAIN_THREAD_IDENT.lock() = Some((pid, fetched));
            }
            fetched
        },
    };
    let is_main = main_ident != 0 && current == main_ident;
    MAIN_THREAD_CACHE.set(Some((pid, is_main)));
    is_main
}

pub(crate) enum WaitError {
    TimedOut,
    Py(PyErr),
}

/// Convert a Python relative timeout in seconds into a `Duration`, rejecting invalid values.
pub(crate) fn timeout_duration(timeout: Option<f64>) -> PyResult<Option<Duration>> {
    let Some(secs) = timeout else {
        return Ok(None);
    };
    if !secs.is_finite() || secs < 0.0 {
        return Err(
            crate::failure::Failure::Input("timeout must be finite and nonnegative")
                .python(false, false),
        );
    }
    Duration::try_from_secs_f64(secs).map(Some).map_err(|_| {
        crate::failure::Failure::Input("timeout exceeds the supported duration")
            .python(false, false)
    })
}

fn timeout_error_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static CLASS: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    CLASS
        .get_or_try_init(py, || {
            let m = py.import("gres.errors")?;
            Ok::<_, PyErr>(m.getattr("TimeoutError")?.cast_into::<PyType>()?.unbind())
        })
        .map(|cls| cls.bind(py))
}

/// Check whether `err` is an instance of `gres.errors.TimeoutError`.
pub(crate) fn is_timeout_error(py: Python<'_>, err: &PyErr) -> PyResult<bool> {
    err.value(py).is_instance(timeout_error_type(py)?)
}

/// Construct `gres.errors.TimeoutError(message, sent=sent, invalidated=invalidated)`.
pub(crate) fn timeout_error(py: Python<'_>, message: &str, sent: bool, invalidated: bool) -> PyErr {
    let Ok(cls) = timeout_error_type(py) else {
        return PyRuntimeError::new_err(message.to_owned());
    };
    let kwargs = pyo3::types::PyDict::new(py);
    drop(kwargs.set_item("sent", sent));
    drop(kwargs.set_item("invalidated", invalidated));
    match cls.call((message,), Some(&kwargs)) {
        Ok(exc) => PyErr::from_value(exc),
        Err(err) => err,
    }
}

/// Wrapper asserting `Ungil` for `Send` futures/outputs whose internals contain `UnsafeCell`
/// or `NonNull` (e.g. `tokio::sync::oneshot::Receiver`, `std::io::Error`).
pub(crate) struct SendUngil<T>(pub(crate) T);
// SAFETY: `T: Send` cannot contain `Python<'py>`, `Bound<'py, _>`, or any `!Send` GIL-bound
/// reference, so detaching across a `Send` future and returning its `Send` output is sound.
unsafe impl<T: Send> pyo3::marker::Ungil for SendUngil<T> {}

/// Poll a runtime-agnostic Tokio synchronization future (`oneshot`, `watch`, `Semaphore`,
/// `Notify`) directly on the calling thread, releasing Python attachment only when pending.
///
/// - `timeout == Some(Duration::ZERO)` returns `Err(WaitError::TimedOut)` immediately after
///   one non-blocking poll.
/// - Worker threads sleep for the exact remaining deadline (zero polling).
/// - The main thread wakes at most every `MAIN_SIGNAL_SLICE` to check pending Python signals.
pub(crate) fn poll_blocking<F>(
    py: Python<'_>,
    future: F,
    timeout: Option<Duration>,
) -> Result<F::Output, WaitError>
where
    F: Future + Send,
    F::Output: Send,
{
    let main = is_main_thread(py);
    let mut fut = pin!(future);

    // Fast path: one non-blocking poll before detaching Python.
    let (park, waker) = PARK_WAKER.with(|(p, w)| (Arc::clone(p), w.clone()));
    park.notified.store(false, Ordering::Release);
    let mut cx = Context::from_waker(&waker);
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
        return Ok(value);
    }
    if timeout.is_some_and(|d| d.is_zero()) {
        return Err(WaitError::TimedOut);
    }
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));

    loop {
        enum Slice<T> {
            Ready(T),
            TimedOut,
            CheckSignals,
        }
        let fut_ref = SendUngil(fut.as_mut());
        let waker_ref = SendUngil(&waker);
        let park_ref = SendUngil(&park);
        let outcome = py.detach(move || -> SendUngil<Slice<F::Output>> {
            let mut fut_box = fut_ref;
            let waker_box = waker_ref;
            let park_box = park_ref;
            let mut cx = Context::from_waker(waker_box.0);
            loop {
                park_box.0.notified.store(false, Ordering::Release);
                if let Poll::Ready(value) = fut_box.0.as_mut().poll(&mut cx) {
                    return SendUngil(Slice::Ready(value));
                }
                if park_box.0.notified.swap(false, Ordering::AcqRel) {
                    continue;
                }
                let remaining = match deadline {
                    Some(end) => {
                        let now = Instant::now();
                        if now >= end {
                            return SendUngil(Slice::TimedOut);
                        }
                        Some(end.saturating_duration_since(now))
                    },
                    None => None,
                };
                if main {
                    let wait = remaining.map_or(MAIN_SIGNAL_SLICE, |r| r.min(MAIN_SIGNAL_SLICE));
                    thread::park_timeout(wait);
                    if park_box.0.notified.swap(false, Ordering::AcqRel) {
                        continue;
                    }
                    // Recheck completion before paying for a Python re-attach.
                    park_box.0.notified.store(false, Ordering::Release);
                    if let Poll::Ready(value) = fut_box.0.as_mut().poll(&mut cx) {
                        return SendUngil(Slice::Ready(value));
                    }
                    if let Some(end) = deadline
                        && Instant::now() >= end
                    {
                        return SendUngil(Slice::TimedOut);
                    }
                    return SendUngil(Slice::CheckSignals);
                }
                match remaining {
                    Some(wait) => thread::park_timeout(wait),
                    None => thread::park(),
                }
            }
        });
        match outcome.0 {
            Slice::Ready(value) => return Ok(value),
            Slice::TimedOut => return Err(WaitError::TimedOut),
            Slice::CheckSignals => {
                if let Err(err) = py.check_signals() {
                    return Err(WaitError::Py(err));
                }
            },
        }
    }
}

/// Poll a future from a context that is already detached from Python (such as an Arrow C Stream
/// `get_next` callback running under Polars/DuckDB/PyArrow).
pub(crate) fn poll_detached<F: Future>(
    future: F,
    timeout: Option<Duration>,
) -> Result<F::Output, ()> {
    let mut fut = pin!(future);
    let (park, waker) = PARK_WAKER.with(|(p, w)| (Arc::clone(p), w.clone()));
    let mut cx = Context::from_waker(&waker);
    park.notified.store(false, Ordering::Release);
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
        return Ok(value);
    }
    if timeout.is_some_and(|d| d.is_zero()) {
        return Err(());
    }
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    loop {
        park.notified.store(false, Ordering::Release);
        if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
            return Ok(value);
        }
        if park.notified.swap(false, Ordering::AcqRel) {
            continue;
        }
        match deadline {
            Some(end) => {
                let now = Instant::now();
                if now >= end {
                    return Err(());
                }
                thread::park_timeout(end.saturating_duration_since(now));
            },
            None => thread::park(),
        }
    }
}

/// A zero-yield awaitable carrying an already-computed value. Used to drive shared `async def`
/// metadata-planning coroutines synchronously in a single `PyIter_Send` step.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Resolved(Py<PyAny>);

#[pymethods]
impl Resolved {
    #[new]
    const fn new(value: Py<PyAny>) -> Self {
        Self(value)
    }
    const fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // Construct StopIteration explicitly with a 1-tuple so tuple and None payloads are
        // preserved verbatim on StopIteration.value instead of being unpacked as *args.
        let exc = PyStopIteration::type_object(py).call1((self.0.bind(py),))?;
        Err(PyErr::from_value(exc))
    }
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.0)
    }
}

/// Run a Python coroutine whose awaits all resolve immediately (via [`Resolved`]) to completion
/// in a single `PyIter_Send` step without constructing an event loop.
#[pyfunction]
pub(crate) fn drive_sync<'py>(
    py: Python<'py>,
    coro: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    match step_coroutine(coro)? {
        CoroStep::Returned(value) => Ok(value),
        CoroStep::Yielded(_) => {
            drop(coro.call_method0(pyo3::intern!(py, "close")));
            Err(PyRuntimeError::new_err(
                "synchronous metadata coroutine yielded unexpectedly",
            ))
        },
    }
}

/// Request CPython 3.14+ free-threaded deferred reference counting for a long-lived shared object.
#[pyfunction]
pub(crate) fn enable_deferred_refcount(obj: &Bound<'_, PyAny>) -> bool {
    pyo3_extra::refcount::enable_deferred_refcount(obj)
}

/// One-shot Tokio timer that retires a session if a synchronous transaction deadline elapses
/// while application code is busy outside Gres.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct DeadlineTimer {
    cancel: Arc<parking_lot::Mutex<Option<oneshot::Sender<()>>>>,
}
impl DeadlineTimer {
    pub(crate) fn spawn(
        rt: &Runtime,
        duration: Duration,
        expire: impl FnOnce() + Send + 'static,
    ) -> Self {
        let (tx, rx) = oneshot::channel();
        let cancel = Arc::new(parking_lot::Mutex::new(Some(tx)));
        let pending = Arc::clone(&cancel);
        let Some(deadline) = tokio::time::Instant::now().checked_add(duration) else {
            return Self { cancel };
        };
        rt.spawn(async move {
            tokio::select! {
                biased;
                _ = rx => {},
                () = tokio::time::sleep_until(deadline) => {
                    // Cancellation must fence expiry before this session may go
                    // back to the pool. Selection alone can race a late cancel.
                    let mut guard = pending.lock();
                    if guard.take().is_some() {
                        expire();
                    }
                    drop(guard);
                },
            }
        });
        Self { cancel }
    }
}
#[pymethods]
impl DeadlineTimer {
    fn cancel(&self) {
        let tx = self.cancel.lock().take();
        if let Some(tx) = tx {
            let _sent = tx.send(());
        }
    }
}
impl Drop for DeadlineTimer {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn park_waker_handles_concurrent_oneshots_without_lost_wakes() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .expect("runtime");
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let handle = rt.handle().clone();
                thread::spawn(move || {
                    for i in 0..500_usize {
                        let (tx, rx) = oneshot::channel();
                        handle.spawn(async move {
                            let _sent = tx.send(t * 1000 + i);
                        });
                        let val = poll_detached(rx, Some(Duration::from_secs(5)))
                            .expect("not timed out")
                            .expect("sender alive");
                        assert_eq!(val, t * 1000 + i);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().expect("worker joined");
        }
    }

    #[test]
    fn resolved_preserves_none_and_tuple_payloads() {
        Python::initialize();
        Python::attach(|py| {
            let locals = pyo3::types::PyDict::new(py);
            locals
                .set_item("Resolved", py.get_type::<Resolved>())
                .unwrap();
            locals
                .set_item("drive_sync", wrap_pyfunction!(drive_sync, py).unwrap())
                .unwrap();
            py.run(
                c"
async def run():
    a = await Resolved(None)
    b = await Resolved((1, 2))
    c = await Resolved(())
    d = await Resolved('ok')
    return (a, b, c, d)

assert drive_sync(run()) == (None, (1, 2), (), 'ok')
",
                Some(&locals),
                None,
            )
            .unwrap();
        });
    }
}

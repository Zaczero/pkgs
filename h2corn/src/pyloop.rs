//! Loop-affine batched pump: the only bridge between tokio threads and the
//! Python event loop.
//!
//! Tokio threads push [`PumpEvent`]s into a shard queue and ring a doorbell,
//! at most once per empty→non-empty transition. On POSIX the ring is a plain
//! `write(2)` on an fd the loop watches — tokio threads never attach to
//! Python on the request path; on Windows it is one coalesced
//! `call_soon_threadsafe(pump)` (see [`Doorbell`]). The pump runs as a plain
//! loop callback attached to Python: it builds scopes,
//! vectorcalls the app, starts request tasks, and
//! resolves [`RustFuture`]s by invoking their stored done-callbacks directly.
//!
//! Invariant (the `CPython` `_enter_task` re-entrancy guard): task creation and
//! duck-future resolution happen ONLY inside the pump callback — never inline
//! from app `send()`/`receive()` context, and never while another task is
//! being stepped.

mod cleanup;
mod future;
mod pump;
mod slot;

use std::any::Any;
use std::collections::VecDeque;
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, OwnedFd, RawFd};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll};
use std::thread::{Builder as ThreadBuilder, JoinHandle};

use cleanup::RequestCleanup;
use parking_lot::Mutex;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyCFunction, PyDict, PyString, PyTuple, PyWeakrefReference};
#[cfg(unix)]
use rustix::io::{Result as RustixResult, read, retry_on_intr, write};
use tokio::runtime::Runtime;
use tokio::sync::{Notify, oneshot};
use tokio::task::AbortHandle;

use crate::app_call::AppCallArgs;
use crate::bridge::ReadyNone;
use crate::error::{ErrorKind, H2CornError};
use crate::http::fast::{FastBody, FastHttpHandler};
use crate::http::static_responses::Table as StaticTable;
use crate::pyapi::errors::into_pyerr;
pub(crate) use crate::pyloop::future::{
    CancelTicket, ResolveOp, ResolvePayload, RustFuture, new_rust_future, thrown_exception,
};
pub(crate) use crate::pyloop::slot::{RequestSlot, SlotFuture, TaskSlot};
use crate::runtime::AppRuntimeHandle;

/// Maximum events processed per pump invocation before yielding back to the
/// loop via `call_soon`, so app callbacks and timers interleave fairly.
const PUMP_BATCH_MAX: usize = 64;

/// The process-global Tokio runtime owned by h2corn.
static TOKIO_RUNTIME: OnceLock<TokioRuntime> = OnceLock::new();

struct TokioRuntime {
    worker_threads: usize,
    runtime: Runtime,
}

/// A lifecycle call runs on the owning loop. Synchronous acknowledgements
/// need no Python task; a shutdown future already has a producer. Only our
/// own secondary lifespan coroutines need a new, non-eager task.
pub(crate) enum LoopAction {
    Complete,
    Future(Py<PyAny>),
    Coroutine(Py<PyAny>),
}

type LoopCall = Box<
    dyn for<'py> FnOnce(Python<'py>, Shard) -> PyResult<LoopAction> + Send + pyo3::marker::Ungil,
>;

pub(crate) enum UnraisableError {
    Python(PyErr),
    H2Corn(H2CornError),
}

/// Scoped ownership of one loop-affine bridge. Requests clone this handle only
/// when they cross an ownership boundary; the pump keeps a `Weak` reference so
/// a completed embedded `serve()` can release the doorbell and Python caches.
pub(crate) type Shard = Arc<ShardHandle>;

/// Request callables may be retained by Python's loop, which the shard owns.
/// A weak edge avoids an invisible cycle; the active runtime owns the shard.
pub(crate) type WeakShard = Weak<ShardHandle>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SecondaryLoopFactory {
    Asyncio,
    Uvloop,
    /// An embedded/custom main loop with no safe general constructor. Such a
    /// server remains single-loop instead of silently mixing implementations.
    Custom,
}

impl SecondaryLoopFactory {
    fn from_module(module: &str) -> Self {
        if module == "uvloop" || module.starts_with("uvloop.") {
            Self::Uvloop
        } else if module == "asyncio" || module.starts_with("asyncio.") {
            Self::Asyncio
        } else {
            Self::Custom
        }
    }

    fn classify(event_loop: &Bound<'_, PyAny>) -> PyResult<Self> {
        let module_obj = event_loop.get_type().module()?;
        let module: &str = module_obj.extract()?;
        Ok(Self::from_module(module))
    }

    fn create(self, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        match self {
            Self::Asyncio => py.import("asyncio")?.call_method0("new_event_loop"),
            Self::Uvloop => py.import("uvloop")?.call_method0("new_event_loop"),
            Self::Custom => Err(PyRuntimeError::new_err(
                "custom event loops cannot create secondary loop threads",
            )),
        }
    }
}

/// Cross-thread pump wakeup, chosen per platform so the Linux hot path
/// stays a single `write(2)`:
///
/// - **Linux**: an eventfd watched via `loop.add_reader` — ring is one syscall,
///   no Python attach off the loop thread.
/// - **Other POSIX** (macOS, BSDs): a non-blocking pipe watched via
///   `loop.add_reader` (kqueue) — same architecture, different fd.
/// - **Windows**: asyncio's Proactor loop has no `add_reader`, so the ring is
///   `call_soon_threadsafe(pump)` — one coalesced Python attach per
///   empty→non-empty queue transition (never per event). The pump-only
///   invariant is unaffected: task creation and future resolution still happen
///   only inside the pump callback.
#[cfg(unix)]
struct Doorbell {
    #[cfg(target_os = "linux")]
    fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    read: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    write: OwnedFd,
}

#[cfg(unix)]
impl Doorbell {
    fn new() -> RustixResult<Self> {
        std::cfg_select! {
            target_os = "linux" => {
                use rustix::event::{EventfdFlags, eventfd};
                let fd = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
                Ok(Self { fd })
            },
            _ => {
                // Apple platforms have no `pipe2`, so rustix offers no
                // `pipe_with` there: set CLOEXEC/NONBLOCK with explicit fcntls
                // (startup-only, once per shard).
                let (read, write) = rustix::pipe::pipe()?;
                for fd in [&read, &write] {
                    rustix::io::fcntl_setfd(fd, rustix::io::FdFlags::CLOEXEC)?;
                    rustix::fs::fcntl_setfl(fd, rustix::fs::OFlags::NONBLOCK)?;
                }
                Ok(Self { read, write })
            },
        }
    }

    /// The fd the event loop watches with `add_reader`.
    fn reader_fd(&self) -> RawFd {
        std::cfg_select! {
            target_os = "linux" => self.fd.as_raw_fd(),
            _ => self.read.as_raw_fd(),
        }
    }

    /// Ring from any thread with a plain `write(2)`. A full counter/pipe
    /// (`EAGAIN`) still leaves the fd readable, and a closing loop stops
    /// reading: both are safe to ignore.
    ///
    /// `EINTR` is not: the caller has already set `armed`, so later producers
    /// will not ring again, and an interrupted write that never delivered its
    /// byte would leave the queue with nothing to wake the pump.
    fn ring(&self) {
        std::cfg_select! {
            target_os = "linux" => {
                let _write_result = retry_on_intr(|| write(&self.fd, &1_u64.to_ne_bytes()));
            },
            _ => {
                let _write_result = retry_on_intr(|| write(&self.write, &[1_u8]));
            },
        }
    }

    /// Drain pending wakeups; called by the pump before processing. The
    /// `armed` flag coalesces rings, so one read clears everything on Linux
    /// (eventfd counter) and a short loop suffices on the pipe path.
    fn drain(&self) {
        std::cfg_select! {
            target_os = "linux" => {
                let mut buf = [0_u8; 8];
                let _read_result = read(&self.fd, &mut buf);
            },
            _ => {
                let mut buf = [0_u8; 64];
                while matches!(read(&self.read, &mut buf), Ok(n) if n == buf.len()) {}
            },
        }
    }
}

pub(crate) enum PumpEvent {
    /// Start an ASGI app call: build args, vectorcall the app, schedule its
    /// task on the loop, deliver the outcome through the slot.
    StartTask {
        args: Box<AppCallArgs>,
        slot: Arc<RequestSlot>,
    },
    /// Resolve a future if its Python owner still retains it.
    Resolve {
        fut: Py<PyWeakrefReference>,
        payload: ResolvePayload,
    },
    /// Run a lifecycle operation on this loop and return its outcome.
    Call {
        call: LoopCall,
        slot: Arc<TaskSlot<PyResult<Py<PyAny>>>>,
    },
    /// Drop a fallback shared-app owner on the main loop, then acknowledge so
    /// secondary shards can be stopped without cross-loop final destruction.
    ReleaseApp {
        app: AppRuntimeHandle,
        done: oneshot::Sender<()>,
    },
    /// Cancel a lifecycle task or stop an unobservable task on its own loop.
    CancelTask { task: Py<PyAny> },
    /// Reserve the same FIFO position even during the first eager step.
    /// A queued event must not keep an already completed request alive.
    DisconnectRequest {
        slot: Weak<RequestSlot>,
        finish: bool,
    },
    /// Cancel tasks that had opted to finish. Only zero-grace shutdown
    /// needs a report of tasks still running after cancellation delivery.
    EndRequestGrace { pending: Option<Arc<Notify>> },
    /// Report a failed slot result whose waiter was abandoned after completion.
    ReportUnraisable { error: Box<UnraisableError> },
    /// Call a zero-argument Python callable on the loop thread — the
    /// supervisor notifications (ready, retire) whose Rust-side trigger can
    /// fire from any tokio thread, which must never attach to Python.
    CallTrigger { trigger: Py<PyAny> },
    /// Unregister the main-loop doorbell before publishing the serve result.
    /// Future callbacks can immediately release the shard or start another serve.
    Detach {
        fut: Py<RustFuture>,
        payload: ResolvePayload,
    },
    /// Unregister the doorbell and stop a dedicated secondary loop. The event
    /// is processed on that loop, never through cross-thread Python calls.
    StopLoop,
}

/// One Python event loop plus everything needed to feed it from tokio
/// threads. Exactly one per worker on GIL builds; one per loop shard on
/// free-threaded builds.
pub(crate) struct ShardHandle {
    pub(crate) log_format: crate::config::LogFormat,
    queue: Mutex<VecDeque<PumpEvent>>,
    armed: AtomicBool,
    /// POSIX-only wakeup fd; see [`Doorbell`] for the per-platform ring
    /// strategy (Windows rings through `call_soon_threadsafe` instead).
    #[cfg(unix)]
    doorbell: Doorbell,
    #[cfg(windows)]
    call_soon_threadsafe: Py<PyAny>,
    call_soon: Py<PyAny>,
    event_loop: Py<PyAny>,
    eager: Option<EagerStart>,
    /// Private lifecycle tasks only. Request tasks belong to the loop.
    task_type: Py<PyAny>,
    /// Interned task name passed to every request task via vectorcall.
    task_name: Py<PyString>,
    name_kw: Py<PyTuple>,
    /// The bound pump callable handed to `call_soon*`. Set once right after
    /// construction (the pump pyclass needs the shard and vice versa).
    pump: PyOnceLock<Py<PyAny>>,
    /// Cached `None`-resolving awaitable for synchronously-successful `send()`;
    /// handed out by reference, so a buffered send allocates nothing. Every
    /// ASGI response performs ≥2 sends, so this is the highest-frequency
    /// per-request awaitable — a shared constant beats allocating each time.
    ready_none: Py<ReadyNone>,
    application: Mutex<Option<LoopApplication>>,
    request_cleanup: Py<RequestCleanup>,
    pub(crate) static_responses: OnceLock<Arc<StaticTable>>,
}

struct LoopApplication {
    app: Py<PyAny>,
    state: Option<Py<PyDict>>,
    notify_drain: Option<Py<PyAny>>,
    fast_handler: Option<Py<FastHttpHandler>>,
}

pub(crate) enum RequestApplication<'py, 'body> {
    Fast(Py<FastHttpHandler>, FastBody<'body>),
    Asgi {
        app: Py<PyAny>,
        state: Option<Bound<'py, PyDict>>,
    },
}

/// Eligibility for one optional keyword, never a substitute scheduler. Only
/// asyncio 3.14+ promises `eager_start` through the loop and its factories.
struct EagerStart {
    method_type: Py<PyAny>,
    function: Py<PyAny>,
    tasks: Py<PyDict>,
    native_task: Py<PyAny>,
    keywords: Py<PyTuple>,
}

impl EagerStart {
    fn for_loop(event_loop: &Bound<'_, PyAny>, tasks: Bound<'_, PyDict>) -> PyResult<Option<Self>> {
        let py = event_loop.py();
        if py.version_info() < (3, 14) {
            return Ok(None);
        }
        let base = py.import("asyncio.base_events")?;
        let class = base.getattr("BaseEventLoop")?;
        if !event_loop.is_instance(&class)? {
            return Ok(None);
        }
        // A tracer may have replaced even BaseEventLoop.create_task before
        // startup. Inspect the declaration without invoking a descriptor;
        // @wraps copies names and module metadata, not the defining globals.
        let function = class
            .getattr("__dict__")?
            .call_method1("get", ("create_task",))?;
        let types = py.import("types")?;
        if !function.is_exact_instance(&types.getattr("FunctionType")?)
            || !function.getattr("__globals__")?.is(base.dict())
        {
            return Ok(None);
        }
        // A replacement Task may predate eager_start. Do not require the
        // accelerator in order to serve, or import it on the app's behalf.
        let accelerator = py
            .import("sys")?
            .getattr("modules")?
            .call_method1("get", ("_asyncio",))?;
        let Some(native_task) = accelerator.getattr_opt("Task")? else {
            return Ok(None);
        };
        Ok(Some(Self {
            method_type: types.getattr("MethodType")?.unbind(),
            function: function.unbind(),
            tasks: tasks.unbind(),
            native_task: native_task.unbind(),
            keywords: PyTuple::new(py, [
                pyo3::intern!(py, "name"),
                pyo3::intern!(py, "eager_start"),
            ])?
            .unbind(),
        }))
    }

    fn applies(&self, method: &Bound<'_, PyAny>, event_loop: &Bound<'_, PyAny>) -> PyResult<bool> {
        let py = method.py();
        Ok(method.is_exact_instance(self.method_type.bind(py))
            && method
                .getattr(pyo3::intern!(py, "__func__"))?
                .is(self.function.bind(py))
            && method
                .getattr(pyo3::intern!(py, "__self__"))?
                .is(event_loop)
            && self
                .tasks
                .bind(py)
                .get_item(pyo3::intern!(py, "Task"))?
                .is_some_and(|task| task.is(self.native_task.bind(py))))
    }
}

impl ShardHandle {
    /// Capture the running event loop and cache every Python object the hot
    /// path needs. Must be called on the loop thread with the loop running.
    pub(crate) fn from_running_loop(
        py: Python<'_>,
        log_format: crate::config::LogFormat,
    ) -> PyResult<(Shard, SecondaryLoopFactory)> {
        let asyncio = py.import("asyncio")?;
        let event_loop = asyncio.call_method0("get_running_loop")?;
        let factory = SecondaryLoopFactory::classify(&event_loop)?;
        Ok((Self::from_event_loop(py, &event_loop, log_format)?, factory))
    }

    /// Build a shard around an event loop that is not necessarily running
    /// yet (shard threads construct the handle before `run_forever`).
    pub(crate) fn from_event_loop(
        py: Python<'_>,
        event_loop: &Bound<'_, PyAny>,
        log_format: crate::config::LogFormat,
    ) -> PyResult<Shard> {
        #[cfg(unix)]
        let doorbell = Doorbell::new().map_err(|err| {
            PyRuntimeError::new_err(format!("failed to create shard doorbell: {err}"))
        })?;
        let tasks_mod = py.import("asyncio.tasks")?;
        let eager = EagerStart::for_loop(event_loop, tasks_mod.dict())?;
        let task_type = tasks_mod.getattr("Task")?;
        let task_name = PyString::intern(py, "h2corn.request").unbind();
        #[cfg(windows)]
        let call_soon_threadsafe = event_loop.getattr("call_soon_threadsafe")?.unbind();
        let call_soon = event_loop.getattr("call_soon")?.unbind();
        let shard: Shard = Arc::new(Self {
            log_format,
            queue: Mutex::new(VecDeque::new()),
            armed: AtomicBool::new(false),
            #[cfg(unix)]
            doorbell,
            #[cfg(windows)]
            call_soon_threadsafe,
            call_soon,
            event_loop: event_loop.clone().unbind(),
            eager,
            task_type: task_type.unbind(),
            task_name,
            name_kw: PyTuple::new(py, [pyo3::intern!(py, "name")])?.unbind(),
            pump: PyOnceLock::new(),
            ready_none: Py::new(py, ReadyNone)?,
            application: Mutex::new(None),
            request_cleanup: Py::new(py, RequestCleanup::default())?,
            static_responses: OnceLock::new(),
        });

        let pump = pump::Pump::into_callable(py, &shard)?;
        shard
            .pump
            .set(py, pump)
            .map_err(|_| PyRuntimeError::new_err("pump already initialized"))?;
        // The pump doubles as the doorbell reader callback. On Windows there
        // is no fd to watch (Proactor has no `add_reader`); rings go through
        // `call_soon_threadsafe` instead.
        // Register inside a fresh empty `contextvars.Context` so the reader
        // callback never inherits the setup caller's context variables.
        #[cfg(unix)]
        {
            let empty_context = py
                .import(pyo3::intern!(py, "contextvars"))?
                .getattr(pyo3::intern!(py, "Context"))?
                .call0()?;
            let add_reader = shard
                .event_loop
                .bind(py)
                .getattr(pyo3::intern!(py, "add_reader"))?;
            empty_context.call_method1(
                pyo3::intern!(py, "run"),
                (
                    add_reader,
                    shard.doorbell.reader_fd(),
                    shard.pump.get(py).expect("pump was initialized").bind(py),
                ),
            )?;
        }
        Ok(shard)
    }

    /// Test-only shard whose Python fields are inert placeholders; suitable
    /// for code paths that carry a shard without scheduling on it.
    #[cfg(test)]
    pub(crate) fn test_stub(py: Python<'_>) -> Shard {
        Arc::new(Self {
            log_format: crate::config::LogFormat::Text,
            queue: Mutex::new(VecDeque::new()),
            armed: AtomicBool::new(false),
            #[cfg(unix)]
            doorbell: Doorbell::new().expect("test doorbell"),
            #[cfg(windows)]
            call_soon_threadsafe: py.None(),
            call_soon: py.None(),
            event_loop: py.None(),
            eager: None,
            task_type: py.None(),
            task_name: PyString::intern(py, "h2corn.request").unbind(),
            name_kw: PyTuple::empty(py).unbind(),
            pump: PyOnceLock::new(),
            ready_none: Py::new(py, ReadyNone).expect("test ready_none"),
            application: Mutex::new(None),
            request_cleanup: Py::new(py, RequestCleanup::default()).expect("test request cleanup"),
            static_responses: OnceLock::new(),
        })
    }

    /// Pump-only: start from a plain loop callback. Resolve the method
    /// exactly once per request. Only the loop chooses the task constructor
    /// or factory; never retry a refusal after it may have run user code.
    fn construct_task<'py>(
        &self,
        py: Python<'py>,
        coroutine: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let event_loop = self.event_loop.bind(py);
        let create = event_loop.getattr(pyo3::intern!(py, "create_task"))?;
        let args = [coroutine.as_borrowed()];
        let name = self.task_name.as_any().bind_borrowed(py);
        if let Some(eager) = &self.eager
            && eager.applies(&create, event_loop)?
        {
            let start = PyBool::new(py, true);
            let start = start.as_any().as_borrowed();
            return create.call_vectorcall_kw(&args, eager.keywords.bind(py), &[name, start]);
        }
        create.call_vectorcall_kw(&args, self.name_kw.bind(py), &[name])
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::Release);
    }

    /// Schedule another pump pass on the same thread (remainder batches),
    /// suppressing redundant cross-thread doorbells from producers.
    fn reschedule_local(&self, py: Python<'_>) {
        if !self.armed.swap(true, Ordering::AcqRel)
            && let Err(error) = self.schedule_pump(py, &self.call_soon)
        {
            error.write_unraisable(py, Some(self.call_soon.bind(py)));
        }
    }

    /// A caught panic is an internal failure, not a peer I/O error. Report
    /// even if the Python waiter has already gone away.
    pub(crate) fn waiter_panicked(
        &self,
        fut: Py<PyWeakrefReference>,
        subject: &'static str,
        panic: &(dyn Any + Send),
    ) {
        let mut error = H2CornError::from(ErrorKind::WaiterPanic(panic_message(panic)));
        crate::server::report_error(self.log_format, subject, &mut error);
        self.push(PumpEvent::Resolve {
            fut,
            payload: ResolvePayload::Simple(Box::new(move |_| Err(into_pyerr(error)))),
        });
    }

    /// Enqueue an event from any thread and ring the doorbell if the pump is
    /// not already scheduled. On POSIX the ring is a single `write(2)` —
    /// tokio threads never attach to Python; on Windows it is one coalesced
    /// `call_soon_threadsafe(pump)` per empty→non-empty transition.
    pub(crate) fn push(&self, event: PumpEvent) {
        self.queue.lock().push_back(event);
        self.notify_pump();
    }

    /// Publish an entire batch ahead of any later cancellation. The queue is
    /// a leaf lock: do not run callbacks or enter Python while extending it.
    /// Call `notify_pump` after releasing the caller's ordering lock.
    pub(crate) fn enqueue_resolutions(&self, events: impl Iterator<Item = PumpEvent>) {
        self.queue.lock().extend(events);
    }

    pub(crate) fn notify_pump(&self) {
        if !self.armed.swap(true, Ordering::AcqRel) {
            self.ring();
        }
    }

    fn ring(&self) {
        std::cfg_select! {
            unix => {
                self.doorbell.ring();
            },
            windows => {
                // A closed loop raises from `call_soon_threadsafe`: same benign
                // teardown case as a POSIX loop that stopped reading the fd.
                Python::attach(|py| {
                    if let Err(error) = self.schedule_pump(py, &self.call_soon_threadsafe) {
                        error.write_unraisable(py, Some(self.call_soon_threadsafe.bind(py)));
                    }
                });
            },
        }
    }

    /// Drain pending doorbell wakeups; called by the pump before processing.
    fn drain_doorbell(&self) {
        #[cfg(unix)]
        self.doorbell.drain();
    }

    fn schedule_pump(&self, py: Python<'_>, scheduler: &Py<PyAny>) -> PyResult<()> {
        let pump = self
            .pump
            .get(py)
            .expect("pump is initialized before events are pushed");
        // pyo3's tuple `call1` compiles to `PyObject_CallOneArg` — the same
        // offset-flag vectorcall a manual FFI call would make. The returned
        // asyncio.Handle is dropped.
        scheduler.bind(py).call1((pump,)).map(drop)
    }

    pub(crate) const fn event_loop(&self) -> &Py<PyAny> {
        &self.event_loop
    }

    pub(crate) const fn call_soon(&self) -> &Py<PyAny> {
        &self.call_soon
    }

    /// This shard's cached `None`-resolving awaitable singleton.
    pub(crate) const fn ready_none(&self) -> &Py<ReadyNone> {
        &self.ready_none
    }

    pub(crate) fn install_application(
        &self,
        _py: Python<'_>,
        app: Py<PyAny>,
        state: Option<Py<PyDict>>,
        notify_drain: Option<Py<PyAny>>,
        fast_handler: Option<Py<FastHttpHandler>>,
    ) -> PyResult<()> {
        let mut application = self.application.lock();
        if application.is_some() {
            drop(application);
            return Err(PyRuntimeError::new_err(
                "loop application already initialized",
            ));
        }
        *application = Some(LoopApplication {
            app,
            state,
            notify_drain,
            fast_handler,
        });
        drop(application);
        Ok(())
    }

    /// Queue the notice on its own loop. A blocked main loop must not hold
    /// up other loops or the native connection grace deadline.
    pub(crate) fn notify_drain(&self) {
        let trigger = self
            .application
            .lock()
            .as_mut()
            .and_then(|app| app.notify_drain.take());
        if let Some(trigger) = trigger {
            self.push(PumpEvent::CallTrigger { trigger });
        }
    }

    /// Snapshot only the selected entry point. Copying state, calling the
    /// handler and releasing its last reference may all reenter the pump.
    pub(crate) fn application_for_request<'py, 'body>(
        &self,
        py: Python<'py>,
        body: Option<FastBody<'body>>,
    ) -> PyResult<RequestApplication<'py, 'body>> {
        let owner = self.application.lock();
        let Some(application) = owner.as_ref() else {
            drop(owner);
            return Err(PyRuntimeError::new_err("loop application unavailable"));
        };
        if let Some(body) = body
            && let Some(handler) = &application.fast_handler
        {
            return Ok(RequestApplication::Fast(handler.clone_ref(py), body));
        }
        let app = application.app.clone_ref(py);
        let state = application.state.as_ref().map(|state| state.clone_ref(py));
        drop(owner);
        // Copied even when empty. The lifespan spec says the namespace is
        // shallow-copied into every connection scope, and an application that
        // reads `scope["state"]` directly — rather than through Starlette,
        // which does `scope.setdefault("state", {})` first — would otherwise
        // get a `KeyError` purely because startup happened to store nothing.
        // Costs a measured ~430 instructions per request; a compatibility
        // break is not worth that.
        let state = state.map(|state| state.bind(py).copy()).transpose()?;
        Ok(RequestApplication::Asgi { app, state })
    }

    /// Release Python owners here, not when the last cross-thread shard handle drops.
    pub(crate) fn release_application(&self, _py: Python<'_>) {
        let application = self.application.lock().take();
        drop(application);
    }

    /// Unregister the POSIX doorbell. Pump-only: event-loop reader ownership
    /// is loop-affine even on free-threaded Python.
    pub(crate) fn detach(&self, py: Python<'_>) {
        std::cfg_select! {
            unix => {
                if let Err(error) = self.event_loop.bind(py).call_method1(
                    pyo3::intern!(py, "remove_reader"),
                    (self.doorbell.reader_fd(),),
                ) {
                    error.write_unraisable(py, Some(self.event_loop.bind(py)));
                }
            },
            windows => {
                let _ = py;
            },
        }
    }

    fn stop_loop(&self, py: Python<'_>) {
        self.detach(py);
        if let Err(error) = self
            .event_loop
            .bind(py)
            .call_method0(pyo3::intern!(py, "stop"))
        {
            error.write_unraisable(py, Some(self.event_loop.bind(py)));
        }
    }

    /// Drain up to [`PUMP_BATCH_MAX`] events into a LIFO work buffer in
    /// reverse order; report whether more remain. Popping the buffer therefore
    /// preserves the queue's FIFO order without forfeiting its allocation.
    fn drain_batch(&self, batch: &mut Vec<PumpEvent>) -> bool {
        let mut queue = self.queue.lock();
        let take = queue.len().min(PUMP_BATCH_MAX);
        batch.extend(queue.drain(..take).rev());
        !queue.is_empty()
    }
}

/// A loop shard running on its own Python thread (free-threaded builds).
pub(crate) struct ShardThread {
    log_format: crate::config::LogFormat,
    running: Option<(Shard, JoinHandle<()>)>,
}

// Safety: the spawned thread owns its captures and returns only (). Its join
// handle erases the owned panic payload; the shard remains compiler-checked.
unsafe impl pyo3::marker::Ungil for ShardThread where Shard: pyo3::marker::Ungil {}

impl ShardThread {
    pub(crate) const fn shard(&self) -> &Shard {
        &self
            .running
            .as_ref()
            .expect("live shard thread has a handle")
            .0
    }

    /// Stop the shard's loop and join its thread.
    pub(crate) fn shutdown(mut self) -> Result<(), String> {
        self.shutdown_inner()
    }

    fn shutdown_inner(&mut self) -> Result<(), String> {
        let Some((shard, join)) = self.running.take() else {
            return Ok(());
        };
        shard.push(PumpEvent::StopLoop);
        // The loop thread retains its own handle until after `loop.close()`.
        // Drop this cross-thread owner before joining so Python caches and the
        // doorbell are finally destroyed on their owning loop thread.
        drop(shard);
        join.join().map_err(|panic| panic_message(panic.as_ref()))
    }
}

impl Drop for ShardThread {
    fn drop(&mut self) {
        if let Err(detail) = self.shutdown_inner() {
            report_shard_thread_panic(self.log_format, &detail);
        }
    }
}

fn panic_message(panic: &(dyn Any + Send)) -> String {
    panic.downcast_ref::<String>().map_or_else(
        || {
            panic.downcast_ref::<&'static str>().map_or_else(
                || "non-string panic payload".to_owned(),
                |message| (*message).to_owned(),
            )
        },
        String::clone,
    )
}

pub(crate) fn report_shard_thread_panic(log_format: crate::config::LogFormat, detail: &str) {
    crate::log::Event::Failed.emit(
        log_format,
        format_args!("shard thread panicked: {detail}"),
        |fields| {
            fields.str("subject", "shard thread");
            fields.str("detail", detail);
        },
    );
}

/// Spawn a dedicated Python thread running a fresh event loop with its own
/// pump. Returns once the shard handle is constructed; the loop runs until
/// [`ShardThread::shutdown`].
pub(crate) fn spawn_shard_thread(
    index: usize,
    factory: SecondaryLoopFactory,
    log_format: crate::config::LogFormat,
) -> PyResult<ShardThread> {
    let (tx, rx) = channel::<PyResult<Shard>>();
    let join = ThreadBuilder::new()
        .name(format!("h2corn-loop-{index}"))
        .spawn(move || {
            Python::attach(|py| {
                let initialized = tx.clone();
                let run = PyCFunction::new_closure(py, None, None, move |args, _| {
                    let py = args.py();
                    let event_loop = args.get_item(0)?;
                    let setup = || -> PyResult<Shard> {
                        let actual = SecondaryLoopFactory::classify(&event_loop)?;
                        if actual != factory {
                            return Err(PyRuntimeError::new_err(format!(
                                "{factory:?} secondary-loop factory returned {actual:?} loop"
                            )));
                        }
                        ShardHandle::from_event_loop(py, &event_loop, log_format)
                    };
                    let result = setup();
                    if let Ok(shard) = &result {
                        drop(initialized.send(Ok(Arc::clone(shard))));
                        // Blocks this thread until ShardHandle::stop.
                        if let Err(error) = event_loop.call_method0("run_forever") {
                            error.write_unraisable(py, Some(&event_loop));
                        }
                    }
                    result.map(drop)
                })
                .and_then(|run| {
                    let create = PyCFunction::new_closure(py, None, None, move |args, _| {
                        factory.create(args.py()).map(Bound::unbind)
                    })?;
                    py.import("h2corn._server")?
                        .call_method1("_run_loop_thread", (run, create))
                });
                if let Err(error) = run {
                    drop(tx.send(Err(error)));
                }
            });
        })
        .map_err(|err| PyRuntimeError::new_err(format!("failed to spawn loop thread: {err}")))?;
    let initialized = rx
        .recv()
        .map_err(|_| PyRuntimeError::new_err("loop thread exited before initializing"));
    match initialized {
        Ok(Ok(shard)) => Ok(ShardThread {
            log_format,
            running: Some((shard, join)),
        }),
        Ok(Err(err)) | Err(err) => {
            if let Err(panic) = join.join() {
                report_shard_thread_panic(log_format, &panic_message(panic.as_ref()));
            }
            Err(err)
        },
    }
}

/// Initialize the global Tokio runtime with its first requested worker count.
///
/// A panicking builder publishes neither the runtime nor its worker count, so
/// the next caller can retry initialization.
pub(crate) fn init_runtime(
    worker_threads: usize,
    build: impl FnOnce(usize) -> Runtime,
) -> Result<(), usize> {
    let initialized = TOKIO_RUNTIME.get_or_init(|| TokioRuntime {
        worker_threads,
        runtime: build(worker_threads),
    });
    if initialized.worker_threads == worker_threads {
        Ok(())
    } else {
        Err(initialized.worker_threads)
    }
}

/// The global tokio runtime. Panics if [`init_runtime`] has not run.
pub(crate) fn runtime() -> &'static Runtime {
    &TOKIO_RUNTIME
        .get()
        .expect("tokio runtime is initialized during server startup")
        .runtime
}

/// Construct and await a lifecycle operation on its owning Python loop.
pub(crate) fn call_on_loop<B>(shard: Shard, call: B) -> SlotFuture<PyResult<Py<PyAny>>>
where
    B: for<'py> FnOnce(Python<'py>, Shard) -> PyResult<LoopAction>
        + Send
        + pyo3::marker::Ungil
        + 'static,
{
    let slot = TaskSlot::new();
    shard.push(PumpEvent::Call {
        call: Box::new(call),
        slot: Arc::clone(&slot),
    });
    slot.wait(shard)
}

pub(crate) struct CatchUnwindFuture<F>(pub(crate) F);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: structural projection to the single inner future field; `self`
        // is never moved and nothing unpins `F`.
        let inner = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Err(panic) => Poll::Ready(Err(panic)),
        }
    }
}

/// Spawn one background waiter that resolves `future` on `shard` and surfaces
/// any unexpected panic directly without spawning a second observer task.
///
/// The returned guard `G` drops strictly after `PumpEvent::Resolve` is pushed,
/// preserving the cancellation ordering handshake with request-input producers.
pub(crate) fn spawn_observed_waiter<F, G>(
    shard: Shard,
    future: Py<PyWeakrefReference>,
    subject: &'static str,
    body: F,
) -> AbortHandle
where
    F: Future<Output = (ResolvePayload, G)> + Send + 'static,
    G: Send + 'static,
{
    runtime()
        .spawn(async move {
            match CatchUnwindFuture(body).await {
                Ok((payload, guard)) => {
                    shard.push(PumpEvent::Resolve {
                        fut: future,
                        payload,
                    });
                    drop(guard);
                },
                Err(panic_payload) => {
                    shard.waiter_panicked(future, subject, panic_payload.as_ref());
                },
            }
        })
        .abort_handle()
}

pub(crate) async fn release_app(shard: Shard, app: AppRuntimeHandle) -> Result<(), H2CornError> {
    let (done, wait) = oneshot::channel();
    shard.push(PumpEvent::ReleaseApp { app, done });
    wait.await.map_err(|_| {
        H2CornError::from(PyRuntimeError::new_err(
            "Python loop stopped before releasing the application",
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::process::Command;
    #[cfg(Py_GIL_DISABLED)]
    use std::sync::Arc;

    use super::SecondaryLoopFactory;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn disconnect_batch_precedes_teardown_even_before_the_doorbell() {
        use pyo3::prelude::*;
        use pyo3::types::PyWeakrefReference;

        use super::{PumpEvent, ShardHandle, new_rust_future};
        use crate::bridge::{DisconnectWaiter, DisconnectWaiters};

        Python::initialize();
        Python::attach(|py| {
            let shard = ShardHandle::test_stub(py);
            let mut waiters = DisconnectWaiters::default();
            let future = new_rust_future(py, &shard).unwrap();
            for _ in 0..2 {
                waiters.insert(DisconnectWaiter::Future {
                    shard: std::sync::Arc::downgrade(&shard),
                    fut: PyWeakrefReference::new(future.bind(py).as_any())
                        .unwrap()
                        .unbind(),
                });
            }
            waiters.enqueue();
            // Simulate teardown winning the race to wake the loop. The
            // resolutions must already be in the queue, not waiting on a ring.
            assert!(!shard.armed.load(std::sync::atomic::Ordering::Relaxed));
            shard
                .armed
                .store(true, std::sync::atomic::Ordering::Relaxed);
            shard.push(PumpEvent::CancelTask { task: py.None() });
            waiters.notify();
            drop(waiters);
            let mut batch = Vec::new();
            assert!(!shard.drain_batch(&mut batch));
            drop(shard);
            assert!(matches!(batch.pop(), Some(PumpEvent::Resolve { .. })));
            assert!(matches!(batch.pop(), Some(PumpEvent::Resolve { .. })));
            assert!(matches!(batch.pop(), Some(PumpEvent::CancelTask { .. })));
            assert!(batch.is_empty());
            drop(batch);
        });
    }

    #[test]
    fn module_family_selection_is_explicit_and_conservative() {
        assert_eq!(
            SecondaryLoopFactory::from_module("asyncio.unix_events"),
            SecondaryLoopFactory::Asyncio
        );
        assert_eq!(
            SecondaryLoopFactory::from_module("asyncio.windows_events"),
            SecondaryLoopFactory::Asyncio
        );
        assert_eq!(
            SecondaryLoopFactory::from_module("uvloop"),
            SecondaryLoopFactory::Uvloop
        );
        assert_eq!(
            SecondaryLoopFactory::from_module("vendor.custom_loop"),
            SecondaryLoopFactory::Custom
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn waiter_panic_is_reported_once_and_resolves_the_future() {
        use pyo3::prelude::*;
        use pyo3::types::PyWeakrefReference;

        use crate::config::LogFormat;
        use crate::runtime::test_fixtures;

        if let Some(stderr) = test_fixtures::diagnostic_stderr(
            "pyloop::tests::waiter_panic_is_reported_once_and_resolves_the_future",
        ) {
            // The panic hook also prints the payload. Count only the diagnostic.
            assert_eq!(
                stderr
                    .matches("send waiter failed: background task failed: injected")
                    .count(),
                1,
                "{stderr}"
            );
            return;
        }
        super::init_runtime(1, |threads| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(threads)
                .build()
                .unwrap()
        })
        .unwrap();
        Python::initialize();
        Python::attach(|py| {
            let asyncio = py.import("asyncio").unwrap();
            let event_loop = asyncio.call_method0("new_event_loop").unwrap();
            let shard =
                super::ShardHandle::from_event_loop(py, &event_loop, LogFormat::Text).unwrap();
            let future = super::new_rust_future(py, &shard).unwrap();
            let weak = PyWeakrefReference::new(future.bind(py).as_any())
                .unwrap()
                .unbind();
            let _task = super::spawn_observed_waiter::<_, ()>(
                std::sync::Arc::clone(&shard),
                weak,
                "send waiter",
                async { panic!("injected") },
            );
            let wait = asyncio.call_method1("wait_for", (future, 5)).unwrap();
            let error = event_loop
                .call_method1("run_until_complete", (wait,))
                .unwrap_err();
            drop(shard);
            event_loop.call_method0("close").unwrap();
            assert!(
                error
                    .to_string()
                    .contains("background task failed: injected")
            );
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn shard_thread_shutdown_returns_join_panic() {
        const CHILD: &str = "H2CORN_SHARD_JOIN_CHILD";
        const TEST: &str = "pyloop::tests::shard_thread_shutdown_returns_join_panic";
        if std::env::var_os(CHILD).is_some() {
            pyo3::Python::initialize();
            pyo3::Python::attach(|py| {
                let join = std::thread::spawn(|| panic!("injected shard thread panic"));
                let detail = super::ShardThread {
                    log_format: crate::config::LogFormat::Text,
                    running: Some((super::ShardHandle::test_stub(py), join)),
                }
                .shutdown()
                .expect_err("thread panic must be returned to the shutdown owner");
                super::report_shard_thread_panic(crate::config::LogFormat::Text, &detail);
            });
            return;
        }

        let output = Command::new(std::env::current_exe().expect("test executable path"))
            .args(["--exact", TEST, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .expect("child test process starts");
        assert!(
            output.status.success(),
            "child failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.matches("shard thread panicked:").count(), 1);
        assert!(stderr.contains("injected shard thread panic"));
    }

    #[cfg(Py_GIL_DISABLED)]
    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn dropping_shard_thread_stops_loop_and_releases_handle() {
        pyo3::Python::initialize();
        let thread = super::spawn_shard_thread(
            999,
            super::SecondaryLoopFactory::Asyncio,
            crate::config::LogFormat::Text,
        )
        .expect("secondary loop starts");
        let weak = Arc::downgrade(thread.shard());
        drop(thread);
        assert!(weak.upgrade().is_none());
    }
}

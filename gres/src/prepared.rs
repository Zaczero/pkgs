//! A prepared statement belongs to one lease. Bind and execute under that lease, then project
//! on the task polling the native coroutine, never on the supervisor's Tokio worker.
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use pyo3::types::{PyList, PyString, PyType};
use pyo3::{IntoPyObjectExt as _, intern};

use crate::bindings::BatchSlots;
use crate::blocking;
use crate::failure::Failure;
use crate::projection::Projection;
use crate::query::{Description, Query, Retention};
use crate::supervisor::SessionHandle;

/// Extra asynchronous work is explicit: a user row factory may itself return an awaitable as data.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Continuation {
    #[pyo3(get)]
    awaitable: Py<PyAny>,
}

#[pymethods]
impl Continuation {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.awaitable)
    }
}

/// One Python GC node owns the references shared by the statement and admitted exchanges.
#[pyclass(frozen, module = "gres._lib", name = "_PreparedState")]
struct State {
    backend: Py<SessionHandle>,
    desc: Py<Description>,
    slots: Py<BatchSlots>,
    projection: Option<Py<Projection>>,
    scope: Py<PyAny>,
    carrier: Py<PyType>,
}
#[pymethods]
impl State {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.scope)?;
        visit.call(&self.backend)?;
        visit.call(&self.desc)?;
        visit.call(&self.slots)?;
        visit.call(&self.projection)?;
        visit.call(&self.carrier)
    }
}
/// A fixed-signature PostgreSQL query owned by its `prepare()` context and physical session.
#[pyclass(generic, module = "gres")]
pub(crate) struct PreparedStatement {
    state: Option<Py<State>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Operation {
    One,
    Optional,
    All,
    Execute,
}
impl Operation {
    fn name(self, py: Python<'_>) -> &Bound<'_, PyString> {
        match self {
            Self::One => intern!(py, "fetch_one"),
            Self::Optional => intern!(py, "fetch_optional"),
            Self::All => intern!(py, "fetch_all"),
            Self::Execute => intern!(py, "execute"),
        }
    }
    fn extract(name: &Bound<'_, PyAny>) -> PyResult<Self> {
        match name.cast::<PyString>()?.to_str()? {
            "fetch_one" => Ok(Self::One),
            "fetch_optional" => Ok(Self::Optional),
            "fetch_all" => Ok(Self::All),
            "execute" => Ok(Self::Execute),
            _ => Err(pyo3::exceptions::PyValueError::new_err(
                "unknown prepared operation",
            )),
        }
    }
    const fn retention(self) -> Retention {
        match self {
            Self::Execute => Retention::Discard,
            Self::All => Retention::All,
            Self::One | Self::Optional => Retention::Singular,
        }
    }
}
impl PreparedStatement {
    fn state(&self) -> PyResult<&State> {
        self.state
            .as_ref()
            .map(Py::get)
            .ok_or_else(|| Failure::Interface("prepared statement is closed").python(false, false))
    }
    fn start<'py>(
        slf: &Bound<'py, Self>,
        op: Operation,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let scope = slf
            .try_borrow()?
            .state
            .as_ref()
            .map(|s| s.get().scope.clone_ref(py));
        match scope {
            Some(scope) => scope
                .bind(py)
                .call_method1(intern!(py, "guard"), (slf, op.name(py), params, timeout)),
            None => py
                .import("gres._prepared")?
                .call_method0(intern!(py, "_closed")),
        }
    }
}
#[pyfunction(signature=(backend,desc,slots,projection,scope,carrier))]
pub(crate) fn prepared_statement(
    py: Python<'_>,
    backend: Py<SessionHandle>,
    desc: Py<Description>,
    slots: Py<BatchSlots>,
    projection: Option<Py<Projection>>,
    scope: Py<PyAny>,
    carrier: Py<PyType>,
) -> PyResult<PreparedStatement> {
    Ok(PreparedStatement {
        state: Some(Py::new(py, State {
            backend,
            desc,
            slots,
            projection,
            scope,
            carrier,
        })?),
    })
}
#[expect(
    clippy::redundant_closure_for_method_calls,
    reason = "attach requires a higher-ranked callable over the Python lifetime"
)]
fn inherit() -> Py<PyAny> {
    Python::attach(|py| py.Ellipsis())
}
#[pymethods]
impl PreparedStatement {
    /// Return exactly one row, or raise `CardinalityError` after command completion.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn fetch_one<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::start(slf, Operation::One, params, timeout)
    }
    /// Return one row or `None`; multiple rows raise `CardinalityError`.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn fetch_optional<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::start(slf, Operation::Optional, params, timeout)
    }
    /// Return all rows in order using the prepared projection.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn fetch_all<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::start(slf, Operation::All, params, timeout)
    }
    /// Execute once and return the command tag, discarding result rows.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn execute<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::start(slf, Operation::Execute, params, timeout)
    }
    #[pyo3(name = "_close")]
    fn close(slf: &Bound<'_, Self>) -> PyResult<()> {
        // Python finalizers may re-enter the handle on the last reference to a factory.
        let state = slf.try_borrow_mut()?.state.take();
        drop(state);
        Ok(())
    }
    fn _check_open(&self) -> PyResult<()> {
        self.state().map(|_| ())
    }
    fn __clear__(slf: &Bound<'_, Self>) -> PyResult<()> {
        Self::close(slf)
    }
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.state)
    }
    #[pyo3(signature=(backend,name,params))]
    async fn _exchange(
        slf: Py<Self>,
        backend: Py<SessionHandle>,
        #[pyo3(from_py_with = Operation::extract)] name: Operation,
        params: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let op = name;
        // Admission takes a strong reference before any Python mapping, codec, or factory runs.
        // Closing the handle revokes future admissions, never the result of a dispatched query.
        let state = Python::attach(|py| {
            slf.try_borrow(py)?
                .state
                .as_ref()
                .map(|state| state.clone_ref(py))
                .ok_or_else(|| {
                    Failure::Interface("prepared statement is closed").python(false, false)
                })
        })?;
        let s = state.get();
        let query = Python::attach(|py| -> PyResult<_> {
            if !s.backend.is(&backend) {
                return Err(Failure::Interface(
                    "prepared statement belongs to a different session",
                )
                .python(false, false));
            }
            if op != Operation::Execute && !s.desc.get().returns_rows() {
                return Err(Failure::Shape(
                    "prepared statement has no result columns; use execute()",
                )
                .python(false, false));
            }
            let slots = s.slots.get();
            let values = match params.as_ref() {
                Some(params) => slots.bind(params.bind(py))?,
                None => slots.defaults(py)?,
            };
            let mut builtin = s.projection.is_some();
            if builtin {
                for value in &values {
                    if value.bind(py).is_instance(s.carrier.bind(py))? {
                        builtin = false;
                        break;
                    }
                }
            }
            if !builtin {
                let awaitable = s
                    .scope
                    .bind(py)
                    .call_method1(intern!(py, "adapt"), (s.desc.bind(py), values, op.name(py)))?
                    .unbind();
                return Ok(Err(Continuation { awaitable }.into_py_any(py)?));
            }
            let query = Query::extract(s.desc.clone_ref(py), values, None)?;
            Ok(Ok(query))
        })?;
        let q = match query {
            Ok(q) => q,
            Err(result) => return Ok(result),
        };
        let (tag, mut batch) = backend.get().run_query(q, op.retention(), false).await?;
        Python::attach(|py| {
            let scope = s.scope.bind(py);
            let make = s
                .projection
                .as_ref()
                .expect("native projection admitted")
                .bind(py);
            match op {
                Operation::Execute => {
                    Ok(scope.call_method1(intern!(py, "command"), (tag,))?.unbind())
                },
                Operation::All => {
                    let awaitable = scope
                        .call_method1(intern!(py, "many"), (batch, make))?
                        .unbind();
                    Continuation { awaitable }.into_py_any(py)
                },
                Operation::One | Operation::Optional => {
                    let end = scope.call_method0(intern!(py, "begin_conversion"))?;
                    let row = batch.single(py, make.get(), op == Operation::One)?;
                    if !end.is_none() {
                        scope.call_method1(intern!(py, "check_deadline"), (end,))?;
                    }
                    Ok(row.unbind())
                },
            }
        })
    }
}

/// Lightweight atomic flags shared between a `SyncConnection` and its `SyncPreparedStatement`s
/// so the single-call Rust fast path can reject closed or transaction-scoped calls in ~1 ns.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct SyncConnFlags {
    closed: AtomicBool,
    has_owner: AtomicBool,
}
#[pymethods]
impl SyncConnFlags {
    #[new]
    const fn new() -> Self {
        Self {
            closed: AtomicBool::new(false),
            has_owner: AtomicBool::new(false),
        }
    }
    fn set_closed(&self, value: bool) {
        self.closed.store(value, Ordering::Release);
    }
    fn set_has_owner(&self, value: bool) {
        self.has_owner.store(value, Ordering::Release);
    }
}

#[pyclass(frozen, module = "gres._lib", name = "_SyncPreparedState")]
struct SyncState {
    backend: Py<SessionHandle>,
    desc: Py<Description>,
    slots: Py<BatchSlots>,
    projection: Option<Py<Projection>>,
    scope: Py<PyAny>,
    carrier: Py<PyType>,
    command: Py<PyType>,
    flags: Py<SyncConnFlags>,
    fast_eligible: bool,
    operation_timeout: Option<f64>,
    cleanup_timeout: f64,
    pid: u32,
}
#[pymethods]
impl SyncState {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.scope)?;
        visit.call(&self.backend)?;
        visit.call(&self.desc)?;
        visit.call(&self.slots)?;
        visit.call(&self.projection)?;
        visit.call(&self.carrier)?;
        visit.call(&self.command)?;
        visit.call(&self.flags)
    }
}

/// A fixed-signature synchronous PostgreSQL query owned by its `prepare()` context and session.
#[pyclass(generic, module = "gres")]
pub(crate) struct SyncPreparedStatement {
    state: Option<Py<SyncState>>,
}

struct OpGuard<'a>(&'a SessionHandle);
impl Drop for OpGuard<'_> {
    fn drop(&mut self) {
        self.0.exit_operation_guard();
    }
}

impl SyncPreparedStatement {
    fn state(&self) -> PyResult<&SyncState> {
        self.state
            .as_ref()
            .map(Py::get)
            .ok_or_else(|| Failure::Interface("prepared statement is closed").python(false, false))
    }
    fn run<'py>(
        slf: &Bound<'py, Self>,
        op: Operation,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let state = slf
            .try_borrow()?
            .state
            .as_ref()
            .map(|s| s.clone_ref(py))
            .ok_or_else(|| {
                Failure::Interface("prepared statement is closed").python(false, false)
            })?;
        let s = state.get();
        let backend = s.backend.get();
        let flags = s.flags.get();
        // Single-call Rust fast path: standalone, no telemetry, no open transaction, default timeout,
        // native projection, same process, and no PgValue carrier in parameters.
        if s.fast_eligible
            && let Some(proj) = &s.projection
            && timeout.bind(py).is(py.Ellipsis())
            && s.pid == std::process::id()
            && !flags.closed.load(Ordering::Acquire)
            && !flags.has_owner.load(Ordering::Acquire)
            && !backend.is_in_transaction()
            && !backend.is_retiring()
        {
            if op != Operation::Execute && !s.desc.get().returns_rows() {
                return Err(Failure::Shape(
                    "prepared statement has no result columns; use execute()",
                )
                .python(false, false));
            }
            let slots = s.slots.get();
            let values = match params.as_ref() {
                Some(p) => slots.bind(p.bind(py))?,
                None => slots.defaults(py)?,
            };
            let carrier = s.carrier.bind(py);
            for value in &values {
                if value.bind(py).is_instance(carrier)? {
                    return s.scope.bind(py).call_method1(
                        intern!(py, "guard"),
                        (
                            slf,
                            op.name(py),
                            py.None(),
                            timeout,
                            (s.desc.bind(py), values),
                        ),
                    );
                }
            }
            if !backend.enter_operation_guard() {
                return Err(Failure::Interface(
                    "another operation is in progress on this connection",
                )
                .python(false, false));
            }
            let _guard = OpGuard(backend);
            // Binding may run arbitrary Python, including returning a lease
            // to its pool. Never dispatch into a subsequent borrower's scope.
            if flags.closed.load(Ordering::Acquire) || flags.has_owner.load(Ordering::Acquire) {
                return Err(
                    Failure::Interface("connection scope changed during binding")
                        .python(false, false),
                );
            }
            let deadline = crate::blocking::timeout_duration(s.operation_timeout)?
                .and_then(|d| std::time::Instant::now().checked_add(d));
            let query = Query::extract(s.desc.clone_ref(py), values, None)?;
            backend.clear_interrupted_and_begin();
            let outcome =
                backend.run_query_blocking(py, query, op.retention(), false, s.operation_timeout);
            let (tag, mut batch) = match outcome {
                Ok(pair) => pair,
                Err(err) => {
                    if backend.take_interrupted_flag() {
                        let settled = match backend.settle_sync(py, Some(s.cleanup_timeout)) {
                            Ok(ok) => ok,
                            Err(second) => {
                                backend.retire_internal();
                                s.scope.bind(py).call_method1(
                                    intern!(py, "failed"),
                                    (second.value(py), false),
                                )?;
                                return Err(second);
                            },
                        };
                        if !settled {
                            backend.retire_internal();
                        }
                        if crate::blocking::is_timeout_error(py, &err)? {
                            let val = err.value(py);
                            drop(val.setattr(
                                "_dispatch_state",
                                if backend.possibly_sent_flag() {
                                    "possibly_sent"
                                } else {
                                    "not_sent"
                                },
                            ));
                            drop(val.setattr("_connection_invalidated", backend.is_retiring()));
                        }
                    }
                    s.scope
                        .bind(py)
                        .call_method1(intern!(py, "failed"), (err.value(py), false))?;
                    return Err(err);
                },
            };
            let make = proj.get();
            let result: PyResult<Bound<'py, PyAny>> = (|| match op {
                Operation::Execute => s.command.bind(py).call1((tag,)),
                Operation::One | Operation::Optional => {
                    let row = batch.single(py, make, op == Operation::One)?;
                    if let Some(end) = deadline
                        && std::time::Instant::now() >= end
                    {
                        return Err(blocking::timeout_error(
                            py,
                            "operation deadline expired during row conversion",
                            true,
                            backend.is_retiring(),
                        ));
                    }
                    Ok(row)
                },
                Operation::All => {
                    let list = PyList::empty(py);
                    loop {
                        let more = batch.extend(py, make, &list)?;
                        if let Some(end) = deadline
                            && std::time::Instant::now() >= end
                        {
                            return Err(blocking::timeout_error(
                                py,
                                "operation deadline expired during row conversion",
                                true,
                                backend.is_retiring(),
                            ));
                        }
                        if !more {
                            break;
                        }
                        py.check_signals()?;
                    }
                    Ok(list.into_any())
                },
            })();
            if let Err(err) = &result {
                s.scope
                    .bind(py)
                    .call_method1(intern!(py, "failed"), (err.value(py), true))?;
            } else if backend.has_observations() {
                s.scope
                    .bind(py)
                    .call_method0(intern!(py, "report_observations"))?;
            }
            return result;
        }
        s.scope
            .bind(py)
            .call_method1(intern!(py, "guard"), (slf, op.name(py), params, timeout))
    }
}

#[pyfunction(signature=(backend,desc,slots,projection,scope,carrier,command,flags,fast_eligible,operation_timeout,cleanup_timeout))]
#[expect(
    clippy::too_many_arguments,
    reason = "private native constructor for SyncPreparedStatement"
)]
pub(crate) fn sync_prepared_statement(
    py: Python<'_>,
    backend: Py<SessionHandle>,
    desc: Py<Description>,
    slots: Py<BatchSlots>,
    projection: Option<Py<Projection>>,
    scope: Py<PyAny>,
    carrier: Py<PyType>,
    command: Py<PyType>,
    flags: Py<SyncConnFlags>,
    fast_eligible: bool,
    operation_timeout: Option<f64>,
    cleanup_timeout: f64,
) -> PyResult<SyncPreparedStatement> {
    Ok(SyncPreparedStatement {
        state: Some(Py::new(py, SyncState {
            backend,
            desc,
            slots,
            projection,
            scope,
            carrier,
            command,
            flags,
            fast_eligible,
            operation_timeout,
            cleanup_timeout,
            pid: std::process::id(),
        })?),
    })
}

#[pymethods]
impl SyncPreparedStatement {
    /// Return exactly one row, or raise `CardinalityError` after command completion.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn fetch_one<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::run(slf, Operation::One, params, timeout)
    }
    /// Return one row or `None`; multiple rows raise `CardinalityError`.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn fetch_optional<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::run(slf, Operation::Optional, params, timeout)
    }
    /// Return all rows in order using the prepared projection.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn fetch_all<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::run(slf, Operation::All, params, timeout)
    }
    /// Execute once and return the command tag, discarding result rows.
    #[pyo3(signature=(params=None,*,timeout=inherit()), text_signature="($self, params=None, *, timeout=...)")]
    fn execute<'py>(
        slf: &Bound<'py, Self>,
        params: Option<Py<PyAny>>,
        timeout: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::run(slf, Operation::Execute, params, timeout)
    }
    #[pyo3(name = "_close")]
    fn close(slf: &Bound<'_, Self>) -> PyResult<()> {
        let state = slf.try_borrow_mut()?.state.take();
        drop(state);
        Ok(())
    }
    fn _check_open(&self) -> PyResult<()> {
        self.state().map(|_| ())
    }
    fn __clear__(slf: &Bound<'_, Self>) -> PyResult<()> {
        Self::close(slf)
    }
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.state)
    }
    #[pyo3(signature=(backend,name,params,timeout=None))]
    fn _exchange_sync<'py>(
        slf: &Bound<'py, Self>,
        backend: &Bound<'py, SessionHandle>,
        #[pyo3(from_py_with = Operation::extract)] name: Operation,
        params: Option<&Bound<'py, PyAny>>,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let op = name;
        let state = slf
            .try_borrow()?
            .state
            .as_ref()
            .map(|s| s.clone_ref(py))
            .ok_or_else(|| {
                Failure::Interface("prepared statement is closed").python(false, false)
            })?;
        let s = state.get();
        if !s.backend.is(backend) {
            return Err(
                Failure::Interface("prepared statement belongs to a different session")
                    .python(false, false),
            );
        }
        if op != Operation::Execute && !s.desc.get().returns_rows() {
            return Err(
                Failure::Shape("prepared statement has no result columns; use execute()")
                    .python(false, false),
            );
        }
        let slots = s.slots.get();
        let values = match params {
            Some(params) => slots.bind(params)?,
            None => slots.defaults(py)?,
        };
        let mut builtin = s.projection.is_some();
        if builtin {
            let carrier = s.carrier.bind(py);
            for value in &values {
                if value.bind(py).is_instance(carrier)? {
                    builtin = false;
                    break;
                }
            }
        }
        if !builtin {
            return s
                .scope
                .bind(py)
                .call_method1(intern!(py, "adapt"), (s.desc.bind(py), values, op.name(py)));
        }
        let query = Query::extract(s.desc.clone_ref(py), values, None)?;
        let (tag, mut batch) =
            backend
                .get()
                .run_query_blocking(py, query, op.retention(), false, timeout)?;
        let scope = s.scope.bind(py);
        let make = s
            .projection
            .as_ref()
            .expect("native projection admitted")
            .bind(py);
        match op {
            Operation::Execute => scope.call_method1(intern!(py, "command"), (tag,)),
            Operation::All => scope.call_method1(intern!(py, "many"), (batch, make)),
            Operation::One | Operation::Optional => {
                let end = scope.call_method0(intern!(py, "begin_conversion"))?;
                let row = batch.single(py, make.get(), op == Operation::One)?;
                if !end.is_none() {
                    scope.call_method1(intern!(py, "check_deadline"), (end,))?;
                }
                Ok(row)
            },
        }
    }
}

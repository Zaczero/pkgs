//! Runs a physical PostgreSQL session to completion independently of its Python waiter.
#[cfg(unix)]
pub(crate) mod direct;
mod sequential;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot, watch};

use crate::blocking::{self, DeadlineTimer, WaitError};
use crate::catalog::{Catalog, Entry, RecordLayouts};
use crate::failure::Failure;
use crate::literal::{Deferred, Destination, LiteralChecks, LiteralTargets, Rendered};
use crate::session::Session;
use crate::startup::{Route, Startup};
use crate::transaction::{Action, TransactionControl};
use crate::transport::bounded::CALLER_BYTES;
use crate::{columnar, copy, listener, portal, query, wire};

/// Losing the recipient interrupts the exchange, never transfers the socket to another caller.
pub(crate) type Response<T> = oneshot::Sender<Result<T, (Failure, bool)>>;
enum Request {
    /// Answered once every earlier request, including an abandoned one, has finished.
    Settle(oneshot::Sender<()>),
    Listen(listener::Registration, Response<listener::Subscription>),
    Reset(Response<()>),
    CopyIn(String, Option<Py<LiteralChecks>>, Response<copy::CopyInput>),
    CopyOut(
        String,
        Option<Py<LiteralChecks>>,
        Response<copy::CopyOutput>,
    ),
    // The bool on Command, Fetch and Query is `reset_after`; see `queue_reset`.
    Command(Vec<u8>, bool, Response<String>),
    Transaction(Py<TransactionControl>, Action, Response<()>),
    Prepare(
        String,
        bool,
        Option<Py<LiteralChecks>>,
        Response<query::Description>,
    ),
    ClosePrepared(Arc<str>, Response<()>),
    Describe(
        String,
        query::ResultMode,
        Option<bool>,
        Option<Py<LiteralChecks>>,
        Response<query::Description>,
    ),
    LiteralTypes(Arc<[(Destination, bool)]>, Response<LiteralTargets>),
    Types(Vec<u32>, Response<Vec<Entry>>),
    Records(Vec<u32>, Response<RecordLayouts>),
    Catalog(String, Vec<String>, Response<Vec<Vec<Option<String>>>>),
    Arrow(
        query::Query,
        i32,
        Py<columnar::ArrowLayout>,
        Response<columnar::ArrowPortal>,
    ),
    Stream(query::Query, i32, Response<portal::Portal>),
    Group(crate::batch::Group, Response<(usize, u128)>),
    Fetch(
        query::fetch::Fetch,
        bool,
        Response<(query::Description, Option<query::fetch::Completed>)>,
    ),
    Query(query::Query, query::Retention, bool, Response<query::Rows>),
}
impl Request {
    fn caller_eligible(&self) -> bool {
        match self {
            Self::Fetch(f, false, _) => f.caller_eligible(),
            Self::Query(q, query::Retention::Singular, false, _) => q.caller_eligible(),
            Self::Prepare(sql, ..) => sql.len() < CALLER_BYTES,
            // The six managed controls have bounded preframed SQL. Arbitrary
            // Command requests can still contain a batch or a bulk operation.
            Self::ClosePrepared(..) | Self::Transaction(..) => true,
            Self::Settle(_)
            | Self::Listen(..)
            | Self::Reset(_)
            | Self::CopyIn(..)
            | Self::CopyOut(..)
            | Self::Command(..)
            | Self::Describe(..)
            | Self::LiteralTypes(..)
            | Self::Types(..)
            | Self::Records(..)
            | Self::Catalog(..)
            | Self::Arrow(..)
            | Self::Stream(..)
            | Self::Group(..)
            | Self::Fetch(..)
            | Self::Query(..) => false,
        }
    }
}
pub(crate) enum Next {
    Ready,
    Retire,
    Cancel,
}
/// A request abandoned before its first poll may be skipped only when
/// the surrounding operation can safely continue without it.
pub(crate) async fn exchange<T>(
    reply: Response<T>,
    stop: &mut watch::Receiver<bool>,
    work: impl Future<Output = Result<T, (Failure, bool)>>,
) -> Next {
    if reply.is_closed() {
        return Next::Ready;
    }
    finish_exchange(reply, stop, work).await
}
/// An open COPY or portal must synchronize or retire even if nobody is
/// waiting for its final reply. Do not send an abandoned completion.
pub(crate) async fn finish_exchange<T>(
    mut reply: Response<T>,
    stop: &mut watch::Receiver<bool>,
    work: impl Future<Output = Result<T, (Failure, bool)>>,
) -> Next {
    let result = tokio::select! {biased; _=stop.changed()=>return Next::Cancel,()=reply.closed()=>return Next::Cancel,r=work=>r};
    let next = if result.as_ref().is_err_and(|(e, _)| e.retires()) {
        Next::Retire
    } else {
        Next::Ready
    };
    let _delivery = reply.send(result);
    next
}
/// A control exchange cannot be resumed by another caller. On interruption
/// retire without issuing CancelRequest. Only a fully flushed finish may be
/// polled again, solely to collect the receipt within the cleanup allowance.
pub(crate) async fn transaction(
    wire: &mut wire::Wire,
    control: &TransactionControl,
    action: Action,
    mut reply: Response<()>,
    stop: &mut watch::Receiver<bool>,
    cleanup: Duration,
) -> Next {
    let counters = wire.counters().cloned();
    let work = control.execute(wire, action);
    tokio::pin!(work);
    let result = tokio::select! {
        biased;
        // A transfer can make interruption and socket writability observable
        // together. Never resume a partial write on a stopped session.
        _ = stop.changed() => None,
        () = reply.closed() => None,
        result = &mut work => Some(result),
    };
    if let Some(result) = result {
        if let Some(c) = counters {
            control.report(&c);
        }
        let retire = result.as_ref().is_err_and(|(e, _)| e.retires());
        let _delivery = reply.send(result);
        return if retire { Next::Retire } else { Next::Ready };
    }
    drop(reply);
    if control.flushed() {
        let _receipt = tokio::time::timeout(cleanup, work).await;
        if let Some(c) = counters {
            control.report(&c);
        }
    }
    Next::Retire
}

/// What an interrupted exchange needs to leave its session usable.
struct Recovery {
    cancel: Arc<crate::session::Canceller>,
    cleanup: Duration,
    counters: Option<Arc<crate::metrics::Counters>>,
}
impl Recovery {
    fn count(&self, delivered: &Result<bool, Failure>) {
        use crate::metrics::Event;
        if let Some(c) = &self.counters {
            match delivered {
                Ok(false) => {},
                Ok(true) => c.add(Event::CancelDelivered, 1),
                Err(_) => c.add(Event::CancelError, 1),
            }
        }
    }
}
/// Like `exchange`, but a caller that stops waiting does not cost the session.
///
/// The worker cancels the statement on the server and keeps reading the exchange until
/// PostgreSQL is ready for the next request, within the cleanup budget. The session is
/// retired only if that fails, or if the cancellation could not be confirmed delivered.
async fn recoverable<T>(
    mut reply: Response<T>,
    stop: &mut watch::Receiver<bool>,
    recovery: &Recovery,
    work: impl AsyncFnOnce() -> Result<T, (Failure, bool)>,
) -> Next {
    if reply.is_closed() {
        return Next::Ready;
    }
    // Construct the exchange in its final slot. Capturing an already-constructed
    // future here would reserve a second copy of its state in each session task.
    let mut work = std::pin::pin!(work());
    let result = tokio::select! {biased; _=stop.changed()=>return Next::Cancel,()=reply.closed()=>None,r=&mut work=>Some(r)};
    let Some(result) = result else {
        let settle = async {
            let (delivered, result) = tokio::join!(recovery.cancel.send(), &mut work);
            recovery.count(&delivered);
            match (delivered, result) {
                (Ok(_), Ok(_)) => Next::Ready,
                (Ok(_), Err((e, _))) if !e.retires() => Next::Ready,
                _ => Next::Retire,
            }
        };
        return tokio::select! {
            biased;
            _ = stop.changed() => Next::Retire,
            settled = tokio::time::timeout(recovery.cleanup, settle) => {
                if settled.is_err() && let Some(c) = &recovery.counters {
                    c.add(crate::metrics::Event::CancelTimeout, 1);
                }
                settled.unwrap_or(Next::Retire)
            },
        };
    };
    let next = if result.as_ref().is_err_and(|(e, _)| e.retires()) {
        Next::Retire
    } else {
        Next::Ready
    };
    let _delivery = reply.send(result);
    next
}
struct TokioBackend {
    cleanup: Duration,
    sequential: Option<Arc<sequential::Driver>>,
    opening: Mutex<Option<oneshot::Receiver<Result<(), Failure>>>>,
    requests: mpsc::Sender<Request>,
    stop: watch::Sender<bool>,
    finished: watch::Receiver<()>,
}
impl TokioBackend {
    // Settlement has no SQL result: the worker either reaches this barrier
    // or exits. Keep Python error construction out of cancellation cleanup.
    fn settlement(&self) -> Option<oneshot::Receiver<()>> {
        if let Some(driver) = &self.sequential {
            driver.promote();
        }
        let (reply, rx) = oneshot::channel();
        self.requests.try_send(Request::Settle(reply)).ok()?;
        Some(rx)
    }
}
enum Backend {
    Tokio(TokioBackend),
    #[cfg(unix)]
    Direct(Arc<direct::DirectState>),
}
/// The worker (or caller-thread direct driver) owns the socket until its last frame or physical retirement.
#[pyclass(frozen, weakref, module = "gres._lib")]
pub(crate) struct SessionHandle {
    backend: Backend,
    observation: Arc<wire::Observation>,
    mode: BackendMode,
    auto_prepare: Option<bool>,
    idle_failure: Arc<OnceLock<Failure>>,
    active_op: AtomicBool,
    interrupted: AtomicBool,
    py_plans: parking_lot::Mutex<Option<Py<pyo3::types::PyDict>>>,
    py_srids: parking_lot::Mutex<Option<Py<PyAny>>>,
}

/// Obtain the process-scoped Tokio runtime, lazily initializing it outside Python attachment.
pub(crate) fn runtime(py: Python<'_>) -> PyResult<&'static Runtime> {
    // Keep independent sessions runnable on separate workers. A single native
    // reactor reduced CPU use but increased small-read tail latency while an
    // unrelated session fetched a large result or streamed COPY (#370).
    static RT: OnceLock<(u32, Runtime)> = OnceLock::new();
    let (pid, runtime) = if let Some(runtime) = RT.get() {
        runtime
    } else {
        // Both starting the worker threads and waiting for another opener to start
        // them belong outside Python attachment. Warm opens never detach here.
        py.detach(|| {
            RT.get_or_try_init(|| Runtime::new().map(|rt| (std::process::id(), rt)))
                // Tokio Runtime is not Ungil; reacquire the published reference after detach.
                .map(|_| ())
                .map_err(PyErr::from)
        })?;
        RT.get().expect("runtime was initialized")
    };
    if *pid != std::process::id() {
        return Err(
            Failure::Interface("cannot reuse native runtime after fork").python(false, false)
        );
    }
    Ok(runtime)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BackendMode {
    Session,
    Transaction,
    Tracked,
}
async fn own(
    mut session: Session,
    mut requests: mpsc::Receiver<Request>,
    mut stop: watch::Receiver<bool>,
    cleanup: Duration,
    idle_failure: &OnceLock<Failure>,
    mode: BackendMode,
) {
    let counters = session.wire.counters().cloned();
    let recovery = Recovery {
        cancel: session.canceller(),
        cleanup,
        counters: counters.clone(),
    };
    let session_affinity = mode == BackendMode::Session;
    // The statement generation the last reset left; see Session::reset.
    let mut reset_generation = session.wire.statement_generation();
    let mut catalog = Catalog::default();
    let mut statements = None;
    let mut commands = None;
    loop {
        // Set by an operation that hands its session back to the pool before the reset.
        let mut queued_reset = false;
        let req = tokio::select! {
            biased;
            _ = stop.changed() => return,
            ready=session.wire.readable()=>{
                let result=tokio::select! {biased; _=stop.changed()=>return, result=async {ready?;session.wire.idle_message().await}=>result};
                if let Err(error)=result {
                    let _stored=idle_failure.set(error);
                    return;
                }
                continue;
            },
            request = requests.recv() => request,
        };
        let Some(request) = req else {
            return;
        };
        let next = match request {
            Request::Settle(reply) => {
                let _delivery = reply.send(());
                Next::Ready
            },
            Request::Listen(registration, reply) => {
                listener::serve(&mut session.wire, registration, reply, &mut stop).await
            },
            Request::Reset(reply) => {
                // No new borrower may use a partially reset session, even on a synchronized SQL error.
                let mut clean = false;
                let next = recoverable(reply, &mut stop, &recovery, async || {
                    let in_tx = session.wire.in_transaction();
                    tokio::time::timeout(
                        cleanup,
                        session.reset(in_tx, session_affinity.then_some(&mut reset_generation)),
                    )
                    .await
                    .map_err(|_| (Failure::Io(std::io::ErrorKind::TimedOut.into()), false))?
                    .map_err(|e| (e, false))?;
                    clean = true;
                    Ok(())
                })
                .await;
                if clean { next } else { Next::Retire }
            },
            Request::CopyOut(sql, checks, ready) => {
                copy::transmit(
                    &mut session.wire,
                    &sql,
                    checks.as_ref().map(Py::get),
                    ready,
                    &mut stop,
                )
                .await
            },
            Request::CopyIn(sql, checks, ready) => {
                copy::receive(
                    &mut session.wire,
                    &sql,
                    checks.as_ref().map(Py::get),
                    ready,
                    &mut stop,
                )
                .await
            },
            Request::Transaction(control, action, reply) => {
                transaction(
                    &mut session.wire,
                    control.get(),
                    action,
                    reply,
                    &mut stop,
                    cleanup,
                )
                .await
            },
            Request::Command(sql, reset_after, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    let result = session.execute(&sql).await;
                    queued_reset = result.is_ok()
                        && queue_reset(&session, reset_after && session_affinity, reset_generation);
                    result
                })
                .await
            },
            Request::LiteralTypes(types, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    LiteralTargets::resolve(
                        &mut session.wire,
                        types,
                        &mut catalog,
                        session_affinity,
                    )
                    .await
                    .map_err(|e| (e, false))
                })
                .await
            },
            Request::Prepare(sql, named, checks, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    crate::statements::prepare(&mut session.wire, &sql, named, checks)
                        .await
                        .map_err(|e| (e, false))
                })
                .await
            },
            Request::ClosePrepared(name, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    crate::statements::close(&mut session.wire, &name)
                        .await
                        .map_err(|e| (e, false))?;
                    session
                        .wire
                        .session_observation()
                        .closed_explicit_statement();
                    Ok(())
                })
                .await
            },
            Request::Describe(sql, result, auto, checks, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    let wire = &mut session.wire;
                    if let Some(types) = checks {
                        types.get().confirm(wire).await.map_err(|e| (e, false))?;
                        // Do not retain literal SQL in the proxy statement cache. The final
                        // parse follows verification on the backend that will run the target.
                        let mut d = query::describe(
                            wire,
                            query::Statement::Unnamed(&sql),
                            result,
                            query::Boundary::Checkpoint,
                        )
                        .await
                        .map_err(|e| (e, false))?;
                        d.target = query::Target::Literal(sql, types);
                        Ok(d)
                    } else if auto.is_none()
                        && result == query::ResultMode::Discard
                        && !wire.in_transaction()
                    {
                        commands
                            .get_or_insert_with(Box::<crate::statements::CommandTypes>::default)
                            .describe(wire, sql)
                            .await
                    } else {
                        crate::statements::describe(
                            wire,
                            sql,
                            result,
                            query::Boundary::Checkpoint,
                            session_affinity,
                            (auto == Some(true) && mode != BackendMode::Transaction)
                                .then_some(&mut statements),
                        )
                        .await
                        .map(|(description, _)| description)
                    }
                    .map_err(|e| (e, false))
                })
                .await
            },
            Request::Types(oids, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    catalog
                        .describe(&mut session.wire, &oids, session_affinity)
                        .await
                        .map_err(|e| (e, false))
                })
                .await
            },
            Request::Records(oids, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    catalog
                        .records(&mut session.wire, &oids, session_affinity)
                        .await
                        .map_err(|e| (e, false))
                })
                .await
            },
            Request::Catalog(sql, params, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    let preserve_target = session_affinity || session.wire.in_transaction();
                    query::catalog(&mut session.wire, &sql, &params, preserve_target)
                        .await
                        .map_err(|e| (e, false))
                })
                .await
            },
            Request::Arrow(q, n, layout, reply) => {
                columnar::open(q, n, layout, &mut session.wire, reply, &mut stop).await
            },
            Request::Stream(q, n, reply) => {
                portal::open(q, n, &mut session.wire, reply, &mut stop).await
            },
            Request::Group(group, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    group
                        .run(&mut session.wire)
                        .await
                        .map_err(|err| (err, true))
                })
                .await
            },
            Request::Fetch(fetch, reset_after, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    let mut sent = false;
                    let cache =
                        (fetch.auto && mode != BackendMode::Transaction).then_some(&mut statements);
                    let result = fetch
                        .run(&mut session.wire, &mut sent, session_affinity, cache)
                        .await
                        .map_err(|e| (e, sent));
                    // A description without rows leaves the operation to a later Query.
                    queued_reset = matches!(&result, Ok((_, Some(_))))
                        && queue_reset(&session, reset_after && session_affinity, reset_generation);
                    result
                })
                .await
            },
            Request::Query(q, retain, reset_after, reply) => {
                recoverable(reply, &mut stop, &recovery, async || {
                    let mut sent = false;
                    let result = q
                        .run(&mut session.wire, &mut sent, retain)
                        .await
                        .map_err(|e| (e, sent));
                    queued_reset = result.is_ok()
                        && queue_reset(&session, reset_after && session_affinity, reset_generation);
                    result
                })
                .await
            },
        };
        match next {
            Next::Ready => {
                if queued_reset {
                    // The pool already holds this session; a failed reset retires it.
                    let reset = tokio::time::timeout(
                        cleanup,
                        session.reset(false, Some(&mut reset_generation)),
                    );
                    let result = tokio::select! {
                        biased;
                        _ = stop.changed() => None,
                        result = reset => Some(result),
                    };
                    session
                        .wire
                        .session_observation()
                        .reset_running
                        .store(false, std::sync::atomic::Ordering::Release);
                    let error = match result {
                        Some(Ok(Ok(()))) => continue,
                        None => return,
                        Some(Err(_)) => Failure::Io(std::io::ErrorKind::TimedOut.into()),
                        Some(Ok(Err(e @ (Failure::Io(_) | Failure::Protocol(_))))) => e,
                        // The next borrower lost its session. A SQLSTATE from the previous
                        // borrower's cleanup is not a server response to the new operation.
                        Some(Ok(Err(_))) => {
                            Failure::Io(std::io::Error::other("pooled session reset failed"))
                        },
                    };
                    let _stored = idle_failure.set(error);
                    return;
                }
            },
            Next::Retire => return,
            Next::Cancel => {
                let result = tokio::time::timeout(cleanup, recovery.cancel.send()).await;
                if let Some(c) = &counters {
                    use crate::metrics::Event;
                    match result {
                        Ok(Ok(false)) => {}, // No server cancellation key.
                        Ok(Ok(true)) => c.add(Event::CancelDelivered, 1),
                        Ok(Err(_)) => c.add(Event::CancelError, 1),
                        Err(_) => c.add(Event::CancelTimeout, 1),
                    }
                }
                return;
            },
        }
    }
}

/// Accept a pool operation's request to reset its session after the reply.
///
/// Only a session-affine operation that left the backend idle, invalidated no statement and
/// holds no statement outside the automatic cache qualifies: its reset is the component reset
/// and cannot report anything to the caller. The lease then returns the session at once and
/// this worker resets it before reading the next request. Every other case keeps the reset the
/// pool requests and observes, with its transaction and cleanup errors.
fn queue_reset(session: &Session, requested: bool, reset_generation: u64) -> bool {
    let observation = session.wire.session_observation();
    let queued = requested
        && !session.wire.in_transaction()
        && observation.statement_generation() == reset_generation
        && observation.only_automatic_statements();
    if queued {
        observation.queue_reset();
    }
    queued
}

#[pymethods]
impl SessionHandle {
    #[staticmethod]
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors session startup parameters across Python boundary"
    )]
    #[pyo3(signature=(route,tls,parameters,cleanup,auth,mode,provider=None,max_value_bytes=None,metered=false,auto_prepare=None,*,sync_callbacks=false))]
    fn start(
        py: Python<'_>,
        route: Py<Route>,
        tls: Option<Py<crate::tls::Tls>>,
        parameters: Py<crate::startup::Parameters>,
        cleanup: f64,
        auth: crate::auth::Options,
        mode: &str,
        provider: Option<crate::provider::Callbacks>,
        max_value_bytes: Option<u32>,
        metered: bool,
        auto_prepare: Option<bool>,
        sync_callbacks: bool,
    ) -> PyResult<Self> {
        let runtime = runtime(py)?;
        let cleanup = Duration::try_from_secs_f64(cleanup)
            .map_err(|_| Failure::Input("invalid cleanup timeout").python(false, false))?;
        Self::start_from_parts(
            runtime,
            route,
            tls,
            parameters,
            cleanup,
            auth,
            mode,
            provider,
            max_value_bytes,
            metered,
            auto_prepare,
            sync_callbacks,
        )
    }
    async fn ready(&self) -> PyResult<()> {
        let rx = match &self.backend {
            Backend::Tokio(t) => t.opening.lock().expect("opening receiver ownership").take(),
            #[cfg(unix)]
            Backend::Direct(_) => {
                return Err(
                    Failure::Interface("direct session cannot be awaited asynchronously")
                        .python(false, false),
                );
            },
        };
        rx.ok_or_else(|| Failure::Interface("startup already observed").python(false, false))?
            .await
            .map_err(|_| Failure::Interface("closed during startup").python(false, true))?
            .map_err(|e| e.python(false, true))
    }
    async fn begin_transaction(&self, control: Py<TransactionControl>) -> PyResult<()> {
        if !control.get().nested() && self.observation.in_transaction() {
            return Err(
                Failure::Interface("a raw transaction is already active").python(false, false)
            );
        }
        self.submit(|tx| Request::Transaction(control, Action::Begin, tx), true)
            .await
    }
    async fn finish_transaction(
        &self,
        control: Py<TransactionControl>,
        rollback: bool,
    ) -> PyResult<()> {
        let action = if rollback {
            Action::Rollback
        } else {
            Action::Commit
        };
        self.submit(|tx| Request::Transaction(control, action, tx), true)
            .await
    }
    #[pyo3(signature=(sql, reset_after=false))]
    async fn execute(&self, sql: String, reset_after: bool) -> PyResult<String> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let query = wire::packet(Some(b'Q'), &[sql.as_bytes(), b"\0"])
            .map_err(|e| e.python(false, false))?;
        self.submit(|tx| Request::Command(query, reset_after, tx), true)
            .await
    }
    #[pyo3(signature=(sql,named,checks,origins))]
    async fn prepare(
        &self,
        sql: String,
        named: bool,
        checks: Option<Py<LiteralChecks>>,
        origins: Option<Py<crate::bindings::Origins>>,
    ) -> PyResult<query::Description> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let mut desc = self
            .submit(|reply| Request::Prepare(sql, named, checks, reply), false)
            .await?;
        desc.origins = origins;
        Ok(desc)
    }
    async fn close_prepared(&self, desc: Py<query::Description>) -> PyResult<()> {
        let query::Target::Prepared(name, _) = &desc.get().target else {
            return Err(Failure::Interface("not a prepared statement").python(false, false));
        };
        self.submit(
            |reply| Request::ClosePrepared(Arc::clone(name), reply),
            false,
        )
        .await
    }
    #[pyo3(signature=(sql,named,collect,checks=None,origins=None,auto=None,*,batch=false))]
    async fn describe(
        &self,
        sql: String,
        named: bool,
        collect: Option<bool>,
        checks: Option<Py<LiteralChecks>>,
        origins: Option<Py<crate::bindings::Origins>>,
        auto: Option<bool>,
        batch: bool,
    ) -> PyResult<query::Description> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let mode = match collect {
            Some(true) => query::ResultMode::Rows { named },
            Some(false) => query::ResultMode::Discard,
            None => query::ResultMode::RowsOrCommand { named },
        };
        let auto = auto
            .or(self.auto_prepare)
            .or_else(|| batch.then_some(false));
        // Grouped commands require a worker-admitted target for the whole batch.
        let mut result = if auto == Some(true)
            && !batch
            && checks.is_none()
            && let Some(hit) = self.cached_description(&sql, mode)
        {
            self.count_statement_hit();
            hit
        } else {
            self.submit(|tx| Request::Describe(sql, mode, auto, checks, tx), false)
                .await?
        };
        result.origins = origins;
        Ok(result)
    }
    async fn literal_types(&self, literal: Py<Deferred>) -> PyResult<LiteralTargets> {
        self.submit(
            |tx| Request::LiteralTypes(Arc::clone(&literal.get().types), tx),
            false,
        )
        .await
    }
    fn invalidate_types(&self) {
        self.observation.invalidate_types();
        self.observation.invalidate_statements();
    }
    async fn describe_types(&self, oids: Vec<u32>) -> PyResult<Vec<Entry>> {
        self.submit(|tx| Request::Types(oids, tx), false).await
    }
    async fn describe_records(&self, oids: Vec<u32>) -> PyResult<RecordLayouts> {
        self.submit(|tx| Request::Records(oids, tx), false).await
    }
    async fn reset(&self) -> PyResult<()> {
        self.submit(Request::Reset, false).await
    }
    async fn copy_out(
        &self,
        sql: String,
        checks: Option<Py<LiteralChecks>>,
    ) -> PyResult<copy::CopyOutput> {
        self.submit(|tx| Request::CopyOut(sql, checks, tx), true)
            .await
    }
    #[pyo3(signature=(channels,start,finish,budget))]
    async fn listen(
        &self,
        channels: std::collections::HashSet<String>,
        start: String,
        finish: Option<String>,
        budget: usize,
    ) -> PyResult<listener::Subscription> {
        self.submit(
            |reply| {
                Request::Listen(
                    listener::Registration {
                        channels,
                        start,
                        finish,
                        budget,
                    },
                    reply,
                )
            },
            true,
        )
        .await
    }
    async fn copy_in(
        &self,
        sql: String,
        checks: Option<Py<LiteralChecks>>,
    ) -> PyResult<copy::CopyInput> {
        self.submit(|tx| Request::CopyIn(sql, checks, tx), true)
            .await
    }
    #[pyo3(signature=(sql, params=Vec::new()))]
    async fn catalog(
        &self,
        sql: String,
        params: Vec<String>,
    ) -> PyResult<Vec<Vec<Option<String>>>> {
        self.submit(|tx| Request::Catalog(sql, params, tx), false)
            .await
    }
    async fn execute_group(&self, group: Py<crate::batch::PackedGroup>) -> PyResult<(usize, u128)> {
        let contents = Python::attach(|py| Ok::<_, PyErr>(group.try_borrow_mut(py)?.take()))?;
        let crate::batch::PackedContents { group, pending } = contents
            .ok_or_else(|| Failure::Interface("group already submitted").python(false, false))?;
        let counts = self
            .submit(|reply| Request::Group(group, reply), true)
            .await?;
        pending.map_or(Ok(counts), |err| {
            Python::attach(|py| Err(err.into_bound(py).into()))
        })
    }
    #[pyo3(signature=(sql, values, named, scalar, singular, origins, auto, reset_after, check, /))]
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "independent flags of a private Python binding"
    )]
    async fn fetch_described(
        &self,
        sql: String,
        values: Py<pyo3::types::PyList>,
        named: bool,
        scalar: bool,
        singular: bool,
        origins: Option<Py<crate::bindings::Origins>>,
        auto: Option<bool>,
        reset_after: bool,
        check: Option<query::fetch::Plans>,
    ) -> PyResult<(
        query::Description,
        Option<query::Rows>,
        Option<Py<crate::projection::RowChecks>>,
    )> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let mode = query::ResultMode::Rows { named };
        let auto = auto.or(self.auto_prepare) == Some(true);
        let mut cached = if auto {
            self.cached_description(&sql, mode)
        } else {
            None
        };
        let checked = query::fetch::Checked::lookup(
            check,
            cached.as_ref(),
            self.mode == BackendMode::Session || self.observation.in_transaction(),
        )?;
        let params = if matches!(checked, query::fetch::Checked::Pending) {
            // Describe+Sync. A caller that has not accepted this signature must
            // plan before Bind; do not copy even primitive parameters yet.
            None
        } else {
            Python::attach(|py| {
                let values = values.bind(py);
                cached.as_ref().map_or_else(
                    || Ok(query::fetch::Params::primitive(values)),
                    |desc| query::fetch::Params::cached(values, desc),
                )
            })?
        };
        // A cache hit that needs planning/binding on the caller does not need
        // a worker round trip just to retrieve the same description.
        if let Some(mut description) = cached.take_if(|_| params.is_none()) {
            self.count_statement_hit();
            if scalar {
                description
                    .scalar_shape()
                    .map_err(|e| e.python(false, false))?;
            }
            description.origins = origins;
            return Ok((description, None, None));
        }
        let fetch = query::fetch::Fetch {
            auto,
            sql,
            mode,
            scalar,
            singular,
            origins,
            params,
            cached,
            checked,
        };
        let (desc, completed) = self
            .submit(|reply| Request::Fetch(fetch, reset_after, reply), true)
            .await?;
        Ok(match completed {
            Some((rows, rules)) => (desc, Some(rows), rules),
            None => (desc, None, None),
        })
    }
    #[pyo3(signature=(description,params,plan,singular,discard=false,reset_after=false,*,result_plan=None))]
    async fn fetch(
        &self,
        description: Py<query::Description>,
        params: Vec<Py<PyAny>>,
        plan: Option<Py<query::WirePlan>>,
        singular: bool,
        discard: bool,
        reset_after: bool,
        result_plan: Option<Py<query::WirePlan>>,
    ) -> PyResult<query::Rows> {
        let mut query = query::Query::extract(description, params, plan)?;
        query.result_plan = result_plan;
        let retain = if discard {
            query::Retention::Discard
        } else {
            query::Retention::fetch(singular)
        };
        self.run_query(query, retain, reset_after).await
    }
    async fn stream(
        &self,
        description: Py<query::Description>,
        params: Vec<Py<PyAny>>,
        plan: Option<Py<query::WirePlan>>,
        count: i32,
    ) -> PyResult<portal::Portal> {
        let query = query::Query::extract(description, params, plan)?;
        self.submit(|tx| Request::Stream(query, count, tx), true)
            .await
    }
    async fn stream_arrow(
        &self,
        description: Py<query::Description>,
        params: Vec<Py<PyAny>>,
        plan: Option<Py<query::WirePlan>>,
        count: i32,
        layout: Py<columnar::ArrowLayout>,
    ) -> PyResult<columnar::ArrowPortal> {
        let q = query::Query::extract(description, params, plan)?;
        self.submit(|reply| Request::Arrow(q, count, layout, reply), true)
            .await
    }
    #[pyo3(signature=(sql, params, query, identifier, literal_atom, template, captured, adapt_literals, /))]
    fn bind_text<'py>(
        &self,
        sql: pyo3::pybacked::PyBackedStr,
        params: Option<&Bound<'py, PyAny>>,
        query: &Bound<'py, pyo3::types::PyType>,
        identifier: &Bound<'py, pyo3::types::PyType>,
        literal_atom: &Bound<'py, pyo3::types::PyType>,
        template: Option<&Bound<'py, pyo3::types::PyType>>,
        captured: &Bound<'py, PyAny>,
        adapt_literals: bool,
    ) -> PyResult<(Rendered, Vec<Py<PyAny>>, Option<crate::bindings::Origins>)> {
        crate::bindings::bind_text(
            sql,
            params,
            self.observation
                .standard_strings
                .load(std::sync::atomic::Ordering::Acquire),
            query,
            identifier,
            literal_atom,
            template,
            captured,
            adapt_literals,
            None,
        )
    }
    #[pyo3(signature=(sql, params, query, identifier, literal_atom, template, captured,adapt_literals))]
    fn batch_text<'py>(
        &self,
        sql: pyo3::pybacked::PyBackedStr,
        params: Option<&Bound<'py, PyAny>>,
        query: &Bound<'py, pyo3::types::PyType>,
        identifier: &Bound<'py, pyo3::types::PyType>,
        literal_atom: &Bound<'py, pyo3::types::PyType>,
        template: Option<&Bound<'py, pyo3::types::PyType>>,
        captured: &Bound<'py, PyAny>,
        adapt_literals: bool,
    ) -> PyResult<(
        Rendered,
        crate::bindings::BatchSlots,
        Option<crate::bindings::Origins>,
    )> {
        let mut slots = crate::bindings::BatchSlots::default();
        let (text, _, origins) = crate::bindings::bind_text(
            sql,
            params,
            self.observation
                .standard_strings
                .load(std::sync::atomic::Ordering::Acquire),
            query,
            identifier,
            literal_atom,
            template,
            captured,
            adapt_literals,
            Some(&mut slots),
        )?;
        Ok((text, slots, origins))
    }
    #[getter]
    fn in_transaction(&self) -> bool {
        self.observation.in_transaction()
    }
    #[getter]
    fn transaction_failed(&self) -> bool {
        self.observation.transaction_failed()
    }
    /// The current transaction ran `INSERT`, `UPDATE`, `DELETE`, `MERGE` or `COPY`, so
    /// its own uncommitted writes may differ from catalog rows this session read before.
    #[getter]
    fn transaction_writes(&self) -> bool {
        self.observation.wrote_in_transaction()
    }
    /// Changes when session-visible catalog or authorization metadata may have changed:
    /// explicit invalidation, a reported privilege or `search_path` change, DDL, `GRANT` or
    /// `REVOKE`, or a server error. After an observed session change, transaction end
    /// also expires authorization-sensitive plans without discarding prepared statements.
    #[getter]
    fn metadata_generation(&self) -> u64 {
        self.observation.metadata_generation()
    }
    /// None only while a managed transaction is still intact. A replacement
    /// transaction can also have a non-idle ReadyForQuery; ROLLBACK TO and
    /// ROLLBACK have the same tag. Don't infer a rollback in either case.
    #[getter]
    fn transaction_end(&self) -> Option<&'static str> {
        match (self.observation.finish(), self.observation.in_transaction()) {
            (None, false) | (Some("rolled_back"), true) => Some("unknown"),
            (end, _) => end,
        }
    }
    fn begin_batch(&self) {
        self.observation.begin_batch();
    }
    #[staticmethod]
    fn metric_instruments() -> Vec<(&'static str, &'static str, &'static str, &'static str)> {
        crate::metrics::INSTRUMENTS.to_vec()
    }
    fn take_counters(&self) -> Vec<(&'static str, &'static str, u64)> {
        self.observation
            .counters
            .as_ref()
            .map_or_else(Vec::new, |c| c.take())
    }
    #[getter]
    pub(crate) fn has_observations(&self) -> bool {
        self.observation.has_observations()
    }
    fn take_notices(&self) -> Option<(Vec<crate::wire::Notice>, u64)> {
        self.observation.take_notices()
    }
    fn begin_operation(&self) {
        self.interrupted.store(false, Ordering::Release);
        self.observation.begin_operation();
    }
    #[getter]
    fn possibly_sent(&self) -> bool {
        self.observation.possibly_sent()
    }
    #[getter]
    fn retiring(&self) -> bool {
        self.is_retiring()
    }
    #[getter]
    fn resetting(&self) -> bool {
        self.observation
            .reset_running
            .load(std::sync::atomic::Ordering::Acquire)
    }
    #[getter]
    fn backend_pid(&self) -> Option<i32> {
        self.observation.backend_pid()
    }
    #[getter]
    fn server_version<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Option<Bound<'py, pyo3::types::PyTuple>>> {
        let Some(version) = self.observation.server_version() else {
            return Ok(None);
        };
        Ok(Some(pyo3::types::PyTuple::new(py, version)?))
    }
    fn parameter_status(&self, name: &str) -> Option<String> {
        self.observation.parameter_status(name)
    }
    /// True once after an operation sent with `reset_after` handed the session back: this
    /// worker resets it before its next request, so the pool returns it without a reset.
    fn take_reset_queued(&self) -> bool {
        self.observation.take_reset_queued()
    }
    fn retire(&self) {
        self.retire_internal();
    }
    /// Wait until the worker has finished any exchange whose caller stopped waiting.
    /// Returns whether the session is still usable.
    async fn settle(&self) -> bool {
        let Some(t) = self.tokio_backend() else {
            return false;
        };
        let Some(rx) = t.settlement() else {
            return false;
        };
        rx.await.is_ok()
    }
    async fn closed(&self) {
        let Some(t) = self.tokio_backend() else {
            return;
        };
        let mut rx = t.finished.clone();
        let _end = rx.changed().await;
    }
    // --- Synchronous / per-session helpers ---
    fn try_enter_operation(&self) -> bool {
        self.active_op
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
    fn exit_operation(&self) {
        self.active_op.store(false, Ordering::Release);
    }
    fn take_interrupted(&self) -> bool {
        self.interrupted.swap(false, Ordering::AcqRel)
    }
    fn plan_cache(&self, py: Python<'_>) -> Py<pyo3::types::PyDict> {
        if let Some(dict) = self.py_plans.lock().as_ref() {
            return dict.clone_ref(py);
        }
        // Allocate outside `py_plans.lock()`: on CPython 3.11, container allocation can
        // trigger synchronous GC traversal, which re-enters `__traverse__` on this thread.
        let dict = pyo3::types::PyDict::new(py).unbind();
        let mut slot = self.py_plans.lock();
        if let Some(existing) = slot.as_ref() {
            let clone = existing.clone_ref(py);
            drop(slot);
            drop(dict);
            return clone;
        }
        let clone = dict.clone_ref(py);
        let old = slot.replace(dict);
        drop(slot);
        drop(old);
        clone
    }
    fn get_srid_cache(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.py_srids.lock().as_ref().map(|v| v.clone_ref(py))
    }
    fn set_srid_cache(&self, value: Py<PyAny>) {
        let old = self.py_srids.lock().replace(value);
        drop(old);
    }
    fn arm_deadline(&self, py: Python<'_>, seconds: f64) -> PyResult<DeadlineTimer> {
        let duration =
            blocking::timeout_duration(Some(seconds))?.expect("explicit timeout duration");
        match &self.backend {
            Backend::Tokio(t) => {
                let rt = runtime(py)?;
                let stop = t.stop.clone();
                Ok(DeadlineTimer::spawn(rt, duration, move || {
                    stop.send_replace(true);
                }))
            },
            #[cfg(unix)]
            Backend::Direct(d) => Ok(d.arm_deadline(duration)),
        }
    }
    #[pyo3(signature=(timeout=None))]
    pub(crate) fn ready_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        let t = match &self.backend {
            Backend::Tokio(t) => t,
            #[cfg(unix)]
            Backend::Direct(d) => return d.ready_sync(py, timeout),
        };
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "opening deadline expired",
                false,
                false,
            ));
        }
        let rx = t
            .opening
            .lock()
            .expect("opening receiver ownership")
            .take()
            .ok_or_else(|| Failure::Interface("startup already observed").python(false, false))?;
        match blocking::poll_blocking(py, rx, timeout) {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(e))) => Err(e.python(false, true)),
            Ok(Err(_)) => Err(Failure::Interface("closed during startup").python(false, true)),
            Err(WaitError::TimedOut) => Err(blocking::timeout_error(
                py,
                "opening deadline expired",
                false,
                false,
            )),
            Err(WaitError::Py(err)) => Err(err),
        }
    }
    #[pyo3(signature=(control, timeout=None))]
    fn begin_transaction_sync(
        &self,
        py: Python<'_>,
        control: Py<TransactionControl>,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        if !control.get().nested() && self.observation.in_transaction() {
            return Err(
                Failure::Interface("a raw transaction is already active").python(false, false)
            );
        }
        self.transaction_sync(py, control, Action::Begin, timeout)
    }
    #[pyo3(signature=(control, rollback, timeout=None))]
    fn finish_transaction_sync(
        &self,
        py: Python<'_>,
        control: Py<TransactionControl>,
        rollback: bool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let action = if rollback {
            Action::Rollback
        } else {
            Action::Commit
        };
        self.transaction_sync(py, control, action, timeout)
    }
    #[pyo3(signature=(sql, reset_after=false, timeout=None))]
    fn execute_sync(
        &self,
        py: Python<'_>,
        sql: &str,
        reset_after: bool,
        timeout: Option<f64>,
    ) -> PyResult<String> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let query = wire::packet(Some(b'Q'), &[sql.as_bytes(), b"\0"])
            .map_err(|e| e.python(false, false))?;
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.execute_sync(py, &self.interrupted, &query, reset_after, timeout);
        }
        self.submit_blocking(
            py,
            |tx| Request::Command(query, reset_after, tx),
            true,
            timeout,
        )
    }
    #[pyo3(signature=(sql, named, checks, origins, timeout=None))]
    fn prepare_sync(
        &self,
        py: Python<'_>,
        sql: String,
        named: bool,
        checks: Option<Py<LiteralChecks>>,
        origins: Option<Py<crate::bindings::Origins>>,
        timeout: Option<f64>,
    ) -> PyResult<query::Description> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let mut desc = match &self.backend {
            #[cfg(unix)]
            Backend::Direct(d) => {
                d.prepare_sync(py, &self.interrupted, &sql, named, checks, timeout)?
            },
            Backend::Tokio(_) => self.submit_blocking(
                py,
                |reply| Request::Prepare(sql, named, checks, reply),
                false,
                timeout,
            )?,
        };
        desc.origins = origins;
        Ok(desc)
    }
    #[pyo3(signature=(desc, timeout=None))]
    fn close_prepared_sync(
        &self,
        py: Python<'_>,
        desc: &query::Description,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let query::Target::Prepared(name, _) = &desc.target else {
            return Err(Failure::Interface("not a prepared statement").python(false, false));
        };
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.close_prepared_sync(py, &self.interrupted, name, timeout);
        }
        self.submit_blocking(
            py,
            |reply| Request::ClosePrepared(Arc::clone(name), reply),
            false,
            timeout,
        )
    }
    #[pyo3(signature=(sql, named, collect, checks=None, origins=None, auto=None, *, batch=false, timeout=None))]
    fn describe_sync(
        &self,
        py: Python<'_>,
        sql: String,
        named: bool,
        collect: Option<bool>,
        checks: Option<Py<LiteralChecks>>,
        origins: Option<Py<crate::bindings::Origins>>,
        auto: Option<bool>,
        batch: bool,
        timeout: Option<f64>,
    ) -> PyResult<query::Description> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let mode = match collect {
            Some(true) => query::ResultMode::Rows { named },
            Some(false) => query::ResultMode::Discard,
            None => query::ResultMode::RowsOrCommand { named },
        };
        let auto = auto
            .or(self.auto_prepare)
            .or_else(|| batch.then_some(false));
        let mut result = if auto == Some(true)
            && !batch
            && checks.is_none()
            && let Some(hit) = self.cached_description(&sql, mode)
        {
            self.count_statement_hit();
            hit
        } else {
            match &self.backend {
                #[cfg(unix)]
                Backend::Direct(d) => {
                    d.describe_sync(py, &self.interrupted, sql, mode, auto, checks, timeout)?
                },
                Backend::Tokio(_) => self.submit_blocking(
                    py,
                    |tx| Request::Describe(sql, mode, auto, checks, tx),
                    false,
                    timeout,
                )?,
            }
        };
        result.origins = origins;
        Ok(result)
    }
    #[pyo3(signature=(literal, timeout=None))]
    fn literal_types_sync(
        &self,
        py: Python<'_>,
        literal: &Deferred,
        timeout: Option<f64>,
    ) -> PyResult<LiteralTargets> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.literal_types_sync(
                py,
                &self.interrupted,
                Arc::clone(&literal.types),
                timeout,
            );
        }
        self.submit_blocking(
            py,
            |tx| Request::LiteralTypes(Arc::clone(&literal.types), tx),
            false,
            timeout,
        )
    }
    #[pyo3(signature=(oids, timeout=None))]
    fn describe_types_sync(
        &self,
        py: Python<'_>,
        oids: Vec<u32>,
        timeout: Option<f64>,
    ) -> PyResult<Vec<Entry>> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.describe_types_sync(py, &self.interrupted, &oids, timeout);
        }
        self.submit_blocking(py, |tx| Request::Types(oids, tx), false, timeout)
    }
    #[pyo3(signature=(oids, timeout=None))]
    fn describe_records_sync(
        &self,
        py: Python<'_>,
        oids: Vec<u32>,
        timeout: Option<f64>,
    ) -> PyResult<RecordLayouts> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.describe_records_sync(py, &self.interrupted, &oids, timeout);
        }
        self.submit_blocking(py, |tx| Request::Records(oids, tx), false, timeout)
    }
    #[pyo3(signature=(timeout=None))]
    pub(crate) fn reset_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.reset_sync(py, &self.interrupted, timeout);
        }
        self.submit_blocking(py, Request::Reset, false, timeout)
    }
    #[pyo3(signature=(sql, checks, timeout=None))]
    fn copy_out_sync(
        &self,
        py: Python<'_>,
        sql: String,
        checks: Option<Py<LiteralChecks>>,
        timeout: Option<f64>,
    ) -> PyResult<copy::CopyOutput> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.copy_out_sync(
                py,
                &self.interrupted,
                &sql,
                checks.as_ref().map(Py::get),
                timeout,
            );
        }
        self.submit_blocking(py, |tx| Request::CopyOut(sql, checks, tx), true, timeout)
    }
    #[pyo3(signature=(channels, start, finish, budget, timeout=None))]
    fn listen_sync(
        &self,
        py: Python<'_>,
        channels: std::collections::HashSet<String>,
        start: String,
        finish: Option<String>,
        budget: usize,
        timeout: Option<f64>,
    ) -> PyResult<listener::Subscription> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.listen_sync(
                py,
                &self.interrupted,
                listener::Registration {
                    channels,
                    start,
                    finish,
                    budget,
                },
                timeout,
            );
        }
        self.submit_blocking(
            py,
            |reply| {
                Request::Listen(
                    listener::Registration {
                        channels,
                        start,
                        finish,
                        budget,
                    },
                    reply,
                )
            },
            true,
            timeout,
        )
    }
    #[pyo3(signature=(sql, checks, timeout=None))]
    fn copy_in_sync(
        &self,
        py: Python<'_>,
        sql: String,
        checks: Option<Py<LiteralChecks>>,
        timeout: Option<f64>,
    ) -> PyResult<copy::CopyInput> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.copy_in_sync(
                py,
                &self.interrupted,
                &sql,
                checks.as_ref().map(Py::get),
                timeout,
            );
        }
        self.submit_blocking(py, |tx| Request::CopyIn(sql, checks, tx), true, timeout)
    }
    #[pyo3(signature=(sql, params=None, timeout=None))]
    fn catalog_sync(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<Vec<String>>,
        timeout: Option<f64>,
    ) -> PyResult<Vec<Vec<Option<String>>>> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            let params = params.unwrap_or_default();
            return d.catalog_sync(py, &self.interrupted, &sql, &params, timeout);
        }
        self.submit_blocking(
            py,
            |tx| Request::Catalog(sql, params.unwrap_or_default(), tx),
            false,
            timeout,
        )
    }
    #[pyo3(signature=(group, timeout=None))]
    fn execute_group_sync(
        &self,
        py: Python<'_>,
        group: &Bound<'_, crate::batch::PackedGroup>,
        timeout: Option<f64>,
    ) -> PyResult<(usize, u128)> {
        let contents = group.try_borrow_mut()?.take().ok_or_else(|| {
            Failure::Interface("packed batch group was already consumed").python(false, false)
        })?;
        let result = match &self.backend {
            #[cfg(unix)]
            Backend::Direct(d) => {
                d.execute_group_sync(py, &self.interrupted, contents.group, timeout)?
            },
            Backend::Tokio(_) => {
                self.submit_blocking(py, |tx| Request::Group(contents.group, tx), true, timeout)?
            },
        };
        if let Some(error) = contents.pending {
            return Err(PyErr::from_value(error.into_bound(py).into_any()));
        }
        Ok(result)
    }
    #[pyo3(signature=(sql, values, named, scalar, singular, origins, auto, reset_after, check, timeout=None, /))]
    #[expect(
        clippy::fn_params_excessive_bools,
        clippy::too_many_arguments,
        reason = "independent flags of a private Python binding"
    )]
    fn fetch_described_sync(
        &self,
        py: Python<'_>,
        sql: String,
        values: &Bound<'_, pyo3::types::PyList>,
        named: bool,
        scalar: bool,
        singular: bool,
        origins: Option<Py<crate::bindings::Origins>>,
        auto: Option<bool>,
        reset_after: bool,
        check: Option<query::fetch::Plans>,
        timeout: Option<f64>,
    ) -> PyResult<(
        query::Description,
        Option<query::Rows>,
        Option<Py<crate::projection::RowChecks>>,
    )> {
        if sql.as_bytes().contains(&0) {
            return Err(Failure::Input("SQL contains NUL").python(false, false));
        }
        let mode = query::ResultMode::Rows { named };
        let auto = auto.or(self.auto_prepare) == Some(true);
        let mut cached = if auto {
            self.cached_description(&sql, mode)
        } else {
            None
        };
        let checked = query::fetch::Checked::lookup(
            check,
            cached.as_ref(),
            self.mode == BackendMode::Session || self.observation.in_transaction(),
        )?;
        let params = if matches!(checked, query::fetch::Checked::Pending) {
            None
        } else {
            cached.as_ref().map_or_else(
                || Ok(query::fetch::Params::primitive(values)),
                |desc| query::fetch::Params::cached(values, desc),
            )?
        };
        if let Some(mut description) = cached.take_if(|_| params.is_none()) {
            self.count_statement_hit();
            if scalar {
                description
                    .scalar_shape()
                    .map_err(|e| e.python(false, false))?;
            }
            description.origins = origins;
            return Ok((description, None, None));
        }
        let fetch = query::fetch::Fetch {
            auto,
            sql,
            mode,
            scalar,
            singular,
            origins,
            params,
            cached,
            checked,
        };
        let (desc, completed) = match &self.backend {
            #[cfg(unix)]
            Backend::Direct(d) => {
                d.fetch_described_sync(py, &self.interrupted, fetch, reset_after, timeout)?
            },
            Backend::Tokio(_) => self.submit_blocking(
                py,
                |reply| Request::Fetch(fetch, reset_after, reply),
                true,
                timeout,
            )?,
        };
        Ok(match completed {
            Some((rows, rules)) => (desc, Some(rows), rules),
            None => (desc, None, None),
        })
    }
    #[pyo3(signature=(description, params, plan, singular, discard=false, reset_after=false, *, result_plan=None, timeout=None))]
    fn fetch_sync(
        &self,
        py: Python<'_>,
        description: Py<query::Description>,
        params: Vec<Py<PyAny>>,
        plan: Option<Py<query::WirePlan>>,
        singular: bool,
        discard: bool,
        reset_after: bool,
        result_plan: Option<Py<query::WirePlan>>,
        timeout: Option<f64>,
    ) -> PyResult<query::Rows> {
        let mut query = query::Query::extract(description, params, plan)?;
        query.result_plan = result_plan;
        let retain = if discard {
            query::Retention::Discard
        } else {
            query::Retention::fetch(singular)
        };
        self.run_query_blocking(py, query, retain, reset_after, timeout)
    }
    #[pyo3(signature=(description, params, plan, count, timeout=None))]
    fn stream_sync(
        &self,
        py: Python<'_>,
        description: Py<query::Description>,
        params: Vec<Py<PyAny>>,
        plan: Option<Py<query::WirePlan>>,
        count: i32,
        timeout: Option<f64>,
    ) -> PyResult<portal::Portal> {
        let query = query::Query::extract(description, params, plan)?;
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.stream_sync(py, &self.interrupted, query, count, timeout);
        }
        self.submit_blocking(py, |tx| Request::Stream(query, count, tx), true, timeout)
    }
    #[pyo3(signature=(description, params, plan, count, layout, timeout=None))]
    fn stream_arrow_sync(
        &self,
        py: Python<'_>,
        description: Py<query::Description>,
        params: Vec<Py<PyAny>>,
        plan: Option<Py<query::WirePlan>>,
        count: i32,
        layout: Py<columnar::ArrowLayout>,
        timeout: Option<f64>,
    ) -> PyResult<columnar::ArrowPortal> {
        let q = query::Query::extract(description, params, plan)?;
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.stream_arrow_sync(py, &self.interrupted, q, count, layout.get(), timeout);
        }
        self.submit_blocking(
            py,
            |reply| Request::Arrow(q, count, layout, reply),
            true,
            timeout,
        )
    }
    /// Wait until the worker has finished any exchange whose caller stopped waiting.
    /// Returns `Ok(true)` if the session is still usable, `Ok(false)` on timeout/close,
    /// or propagates `KeyboardInterrupt` if interrupted again during cleanup.
    #[pyo3(signature=(timeout=None))]
    pub(crate) fn settle_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        let t = match &self.backend {
            Backend::Tokio(t) => t,
            #[cfg(unix)]
            Backend::Direct(d) => return Ok(!d.is_retiring()),
        };
        let timeout = blocking::timeout_duration(timeout)?;
        let Some(rx) = t.settlement() else {
            return Ok(false);
        };
        match blocking::poll_blocking(py, rx, timeout) {
            Ok(Ok(())) => Ok(true),
            Ok(_) | Err(WaitError::TimedOut) => Ok(false),
            Err(WaitError::Py(err)) => Err(err),
        }
    }
    /// Wait for physical retirement to finish. Returns `True` if finished, `False` on timeout.
    #[pyo3(signature=(timeout=None))]
    pub(crate) fn closed_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        let t = match &self.backend {
            Backend::Tokio(t) => t,
            #[cfg(unix)]
            Backend::Direct(d) => return d.closed_sync(py, timeout),
        };
        let timeout = blocking::timeout_duration(timeout)?;
        let mut rx = t.finished.clone();
        match blocking::poll_blocking(py, rx.changed(), timeout) {
            Ok(_) => Ok(true),
            Err(WaitError::TimedOut) => Ok(false),
            Err(WaitError::Py(err)) => Err(err),
        }
    }
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(plans) = self.py_plans.lock().as_ref() {
            visit.call(plans)?;
        }
        if let Some(srids) = self.py_srids.lock().as_ref() {
            visit.call(srids)?;
        }
        Ok(())
    }
    fn __clear__(&self) {
        let plans = self.py_plans.lock().take();
        let srids = self.py_srids.lock().take();
        drop((plans, srids));
    }
}

impl SessionHandle {
    #[cfg(unix)]
    pub(crate) const fn direct_state(&self) -> Option<&Arc<direct::DirectState>> {
        match &self.backend {
            Backend::Direct(d) => Some(d),
            Backend::Tokio(_) => None,
        }
    }
    const fn tokio_backend(&self) -> Option<&TokioBackend> {
        match &self.backend {
            Backend::Tokio(t) => Some(t),
            #[cfg(unix)]
            Backend::Direct(_) => None,
        }
    }
    pub(crate) fn tokio_finished_rx(&self) -> Option<watch::Receiver<()>> {
        self.tokio_backend().map(|t| t.finished.clone())
    }
    pub(crate) fn is_retiring(&self) -> bool {
        match &self.backend {
            Backend::Tokio(t) => *t.stop.borrow() || t.requests.is_closed(),
            #[cfg(unix)]
            Backend::Direct(d) => d.is_retiring(),
        }
    }
    pub(crate) fn is_in_transaction(&self) -> bool {
        self.observation.in_transaction()
    }
    pub(crate) fn take_reset_queued_flag(&self) -> bool {
        self.observation.take_reset_queued()
    }
    pub(crate) fn retire_internal(&self) {
        match &self.backend {
            Backend::Tokio(t) => {
                self.observation.stop_operation();
                t.stop.send_replace(true);
                if let Some(driver) = &t.sequential {
                    driver.promote();
                }
            },
            #[cfg(unix)]
            Backend::Direct(d) => d.retire(),
        }
    }
    pub(crate) fn invalidate_types_internal(&self) {
        self.observation.invalidate_types();
        self.observation.invalidate_statements();
    }
    pub(crate) fn possibly_sent_flag(&self) -> bool {
        self.observation.possibly_sent()
    }
    pub(crate) fn enter_operation_guard(&self) -> bool {
        self.active_op
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
    pub(crate) fn exit_operation_guard(&self) {
        self.active_op.store(false, Ordering::Release);
    }
    pub(crate) fn clear_interrupted_and_begin(&self) {
        self.interrupted.store(false, Ordering::Release);
        self.observation.begin_operation();
    }
    pub(crate) fn take_interrupted_flag(&self) -> bool {
        self.interrupted.swap(false, Ordering::AcqRel)
    }
    pub(crate) async fn wait_ready_internal(&self) -> Result<(), Failure> {
        match &self.backend {
            Backend::Tokio(t) => {
                let rx = t
                    .opening
                    .lock()
                    .expect("opening receiver ownership")
                    .take()
                    .ok_or(Failure::Interface("startup already observed"))?;
                rx.await
                    .map_err(|_| Failure::Interface("closed during startup"))?
            },
            #[cfg(unix)]
            Backend::Direct(d) => d.wait_ready_internal().await,
        }
    }
    pub(crate) async fn reset_internal(&self) -> Result<(), Failure> {
        let Some(t) = self.tokio_backend() else {
            return Err(Failure::Interface("direct session uses reset_detached"));
        };
        let (reply, rx) = oneshot::channel();
        if t.requests.try_send(Request::Reset(reply)).is_err() {
            return Err(Failure::Interface("connection unavailable"));
        }
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err((e, _))) => Err(e),
            Err(_) => Err(Failure::Interface("connection unavailable")),
        }
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper mirroring SessionHandle::start"
    )]
    pub(crate) fn start_from_parts(
        rt: &'static Runtime,
        route: Py<Route>,
        tls: Option<Py<crate::tls::Tls>>,
        parameters: Py<crate::startup::Parameters>,
        cleanup: Duration,
        auth: crate::auth::Options,
        mode: &str,
        provider: Option<crate::provider::Callbacks>,
        max_value_bytes: Option<u32>,
        metered: bool,
        auto_prepare: Option<bool>,
        sync_callbacks: bool,
    ) -> PyResult<Self> {
        let sequential = mode == "sequential";
        let mode = match mode {
            "session" | "sequential" => BackendMode::Session,
            "transaction" => BackendMode::Transaction,
            "tracked" => BackendMode::Tracked,
            _ => return Err(Failure::Input("unknown session mode").python(false, false)),
        };
        let startup = Startup {
            route,
            tls,
            parameters,
            oauth_pinned: std::sync::atomic::AtomicBool::new(false),
            oauth_token: auth.oauth_token.map(zeroize::Zeroizing::new),
            password: auth.password,
            binding: auth.binding,
            krbsrvname: auth.krbsrvname,
            require_auth: crate::auth::Permitted::parse(&auth.require_auth)
                .map_err(|e| e.python(false, false))?,
            credentials: crate::provider::Credentials::new(
                provider.unwrap_or_default(),
                sync_callbacks,
            ),
        };
        let observation = Arc::new(wire::Observation::new(metered));
        let idle_failure = Arc::new(OnceLock::new());
        let resolved_auto_prepare =
            auto_prepare.or_else(|| (mode != BackendMode::Transaction).then_some(true));
        #[cfg(unix)]
        if sync_callbacks {
            let state = direct::DirectState::start(
                rt,
                startup,
                Arc::clone(&observation),
                Arc::clone(&idle_failure),
                cleanup,
                mode,
                max_value_bytes,
            );
            return Ok(Self {
                backend: Backend::Direct(state),
                observation,
                mode,
                auto_prepare: resolved_auto_prepare,
                idle_failure,
                active_op: AtomicBool::new(false),
                interrupted: AtomicBool::new(false),
                py_plans: parking_lot::Mutex::new(None),
                py_srids: parking_lot::Mutex::new(None),
            });
        }
        let (requests, receiver) = mpsc::channel(1);
        let (stop, stopped) = watch::channel(false);
        let (done, finished) = watch::channel(());
        let (mut ready, opened) = oneshot::channel();
        let observe = Arc::clone(&observation);
        let failure = Arc::clone(&idle_failure);
        let sequential = sequential.then(|| sequential::Driver::new(rt.handle().clone()));
        let scheduler = sequential.clone();
        rt.spawn(async move {
            let mut stopped = stopped;
            let result = tokio::select! {
                biased;
                _ = stopped.changed() => None,
                () = ready.closed() => None,
                r = startup.open(&observe) => Some(r),
            };
            let drain = startup.into_drain();
            match result {
                Some(Ok(mut session)) => {
                    session.wire.max_value_bytes = max_value_bytes;
                    if let Some(scheduler) = scheduler
                        && session.is_unix()
                    {
                        session.wire.bound_caller_io();
                        scheduler.install(async move {
                            own(session, receiver, stopped, cleanup, &failure, mode).await;
                            drain.await;
                            drop(done);
                        });
                        if ready.send(Ok(())).is_err() {
                            scheduler.promote();
                        }
                        return;
                    }
                    if ready.send(Ok(())).is_ok() {
                        own(session, receiver, stopped, cleanup, &failure, mode).await;
                    }
                },
                Some(Err(error)) => {
                    let _delivery = ready.send(Err(error));
                },
                None => drop(ready),
            }
            drain.await;
            drop(done);
        });
        Ok(Self {
            backend: Backend::Tokio(TokioBackend {
                cleanup,
                sequential,
                opening: Mutex::new(Some(opened)),
                requests,
                stop,
                finished,
            }),
            observation,
            mode,
            auto_prepare: resolved_auto_prepare,
            idle_failure,
            active_op: AtomicBool::new(false),
            interrupted: AtomicBool::new(false),
            py_plans: parking_lot::Mutex::new(None),
            py_srids: parking_lot::Mutex::new(None),
        })
    }
    pub(crate) fn run_query_blocking(
        &self,
        py: Python<'_>,
        query: query::Query,
        retain: query::Retention,
        reset_after: bool,
        timeout: Option<f64>,
    ) -> PyResult<query::Rows> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.run_query_blocking(
                py,
                &self.interrupted,
                query,
                retain,
                reset_after,
                timeout,
            );
        }
        self.submit_blocking(
            py,
            |reply| Request::Query(query, retain, reset_after, reply),
            true,
            timeout,
        )
    }
    fn transaction_sync(
        &self,
        py: Python<'_>,
        control: Py<TransactionControl>,
        action: Action,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        #[cfg(unix)]
        if let Backend::Direct(d) = &self.backend {
            return d.transaction_sync(py, &self.interrupted, control.get(), action, timeout);
        }
        self.submit_blocking(
            py,
            |tx| Request::Transaction(control, action, tx),
            true,
            timeout,
        )
    }
    fn submit_blocking<T: Send>(
        &self,
        py: Python<'_>,
        build: impl FnOnce(Response<T>) -> Request,
        target: bool,
        timeout: Option<f64>,
    ) -> PyResult<T> {
        let Some(t) = self.tokio_backend() else {
            return Err(
                Failure::Interface("direct session does not use Tokio submit_blocking")
                    .python(false, false),
            );
        };
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let (reply, rx) = oneshot::channel();
        let request = build(reply);
        let control = if let Request::Transaction(receipt, ..) = &request {
            Some(receipt.clone_ref(py))
        } else {
            None
        };
        let closed = |admitted| {
            self.idle_failure.get().map_or_else(
                || unavailable(admitted && target && self.observation.possibly_sent()),
                |cause| cause.python(false, true),
            )
        };
        if let Some(driver) = &t.sequential {
            driver.promote();
        }
        t.requests.try_send(request).map_err(|_| closed(false))?;
        let outcome = blocking::poll_blocking(py, rx, timeout);
        if let Some(receipt) = control
            && let Err(wait) = &outcome
        {
            self.retire();
            // Retirement fences writes. The worker drops the reply before draining
            // a flushed transaction, so wait on worker completion, not the reply.
            if matches!(wait, WaitError::TimedOut)
                && receipt.get().awaiting_commit_or_release()
                && let Err(WaitError::Py(err)) =
                    blocking::poll_blocking(py, t.finished.clone().changed(), Some(t.cleanup))
            {
                self.interrupted.store(true, Ordering::Release);
                return Err(err);
            }
        }
        match outcome {
            Ok(Ok(value)) => value.map_err(|(e, sent)| e.python(sent, e.retires())),
            Ok(Err(_)) => Err(closed(true)),
            Err(WaitError::TimedOut) => {
                self.interrupted.store(true, Ordering::Release);
                Err(blocking::timeout_error(
                    py,
                    "operation deadline expired",
                    self.observation.possibly_sent(),
                    self.is_retiring(),
                ))
            },
            Err(WaitError::Py(err)) => {
                self.interrupted.store(true, Ordering::Release);
                Err(err)
            },
        }
    }
    /// Read a session-affine statement signature without sending a worker request. Its entry identity
    /// and generation are checked again on the worker before binding. The caller counts a
    /// hit it uses; a hit handed to the worker is counted there.
    fn cached_description(&self, sql: &str, mode: query::ResultMode) -> Option<query::Description> {
        if self.retiring() || self.idle_failure.get().is_some() {
            return None;
        }
        self.observation
            .session_statements
            .lookup(sql, mode, &self.observation)
    }
    fn count_statement_hit(&self) {
        if let Some(counters) = &self.observation.counters {
            counters.add(crate::metrics::Event::StatementHit, 1);
        }
    }
    /// `reset_after` asks the worker to reset a pool session after this operation; see
    /// `queue_reset`.
    pub(crate) async fn run_query(
        &self,
        query: query::Query,
        retain: query::Retention,
        reset_after: bool,
    ) -> PyResult<query::Rows> {
        self.submit(
            |reply| Request::Query(query, retain, reset_after, reply),
            true,
        )
        .await
    }
    /// Hands one request to the session worker and awaits its reply.
    ///
    /// A warm one-row call crosses two schedulers here: caller to worker, and the
    /// reply back through the loop's selector pump. Those two handoffs, not an extra
    /// PostgreSQL round trip, are most of the remaining 11–13 µs gap to asyncpg's
    /// ordinary fetch (#420). Measured and rejected:
    /// - a caller-owned selector I/O lane (#421): an isolated scalar fell from 55.8 to
    ///   39.4 µs, but 13–16k more instructions per call on the event-loop thread cost
    ///   33–47% of saturated throughput and raised p99 by 45–100% from four sessions;
    /// - a portable `call_soon_threadsafe` reply bridge: 19–25 µs slower per call;
    /// - running plaintext loopback sessions on the caller by default: about 3 µs
    ///   faster on a shared core, 3.6 µs slower with a separate worker core, and
    ///   about 30k instructions moved onto the caller.
    /// The worker-runtime alternatives (#370) are recorded at the runtime owner.
    async fn submit<T>(
        &self,
        build: impl FnOnce(Response<T>) -> Request,
        target: bool,
    ) -> PyResult<T> {
        let Some(t) = self.tokio_backend() else {
            return Err(
                Failure::Interface("direct session cannot be awaited asynchronously")
                    .python(false, false),
            );
        };
        let (reply, rx) = oneshot::channel();
        let request = build(reply);
        let control = matches!(request, Request::Transaction(..));
        let closed = |admitted| {
            self.idle_failure.get().map_or_else(
                || unavailable(admitted && target && self.observation.possibly_sent()),
                |cause| cause.python(false, true),
            )
        };
        let value = if let Some(driver) = &t.sequential
            && request.caller_eligible()
        {
            let mut admitted = false;
            driver
                .drive(
                    || {
                        admitted = t.requests.try_send(request).is_ok();
                        admitted
                    },
                    rx,
                    // Fence control admission before transferring polling rights.
                    // Statements instead settle on the worker for possible reuse.
                    || {
                        if control {
                            self.retire();
                        } else {
                            driver.promote();
                        }
                    },
                )
                .await
                .ok_or_else(|| closed(admitted))?
        } else {
            if let Some(driver) = &t.sequential {
                // Hand off before admitting a request that could build a large packet
                // even though the socket limits bytes moved by each caller-driven exchange.
                driver.promote();
            }
            t.requests.try_send(request).map_err(|_| closed(false))?;
            rx.await.map_err(|_| closed(true))?
        };
        value.map_err(|(e, sent)| e.python(sent, e.retires()))
    }
}
fn unavailable(sent: bool) -> PyErr {
    Failure::Interface("connection unavailable").python(sent, true)
}
pub(crate) async fn request<T, Q>(
    requests: &mpsc::Sender<Q>,
    build: impl FnOnce(Response<T>) -> Q,
    target: bool,
) -> PyResult<T> {
    deliver(requests, build, |admitted| unavailable(admitted && target)).await
}
async fn deliver<T, Q>(
    requests: &mpsc::Sender<Q>,
    build: impl FnOnce(Response<T>) -> Q,
    closed: impl Fn(bool) -> PyErr,
) -> PyResult<T> {
    let (reply, rx) = oneshot::channel();
    requests.try_send(build(reply)).map_err(|_| closed(false))?;
    rx.await
        .map_err(|_| closed(true))?
        .map_err(|(e, sent)| e.python(sent, e.retires()))
}
pub(crate) fn request_blocking<T: Send, Q>(
    py: Python<'_>,
    requests: &mpsc::Sender<Q>,
    build: impl FnOnce(Response<T>) -> Q,
    target: bool,
    timeout: Option<f64>,
    waiting: &str,
) -> PyResult<T> {
    let timeout = blocking::timeout_duration(timeout)?;
    request_blocking_duration(py, requests, build, target, timeout, waiting)
}
pub(crate) fn request_blocking_duration<T: Send, Q>(
    py: Python<'_>,
    requests: &mpsc::Sender<Q>,
    build: impl FnOnce(Response<T>) -> Q,
    target: bool,
    timeout: Option<Duration>,
    waiting: &str,
) -> PyResult<T> {
    if timeout.is_some_and(|d| d.is_zero()) {
        return Err(blocking::timeout_error(
            py,
            "deadline expired before dispatch",
            false,
            false,
        ));
    }
    let (reply, rx) = oneshot::channel();
    requests
        .try_send(build(reply))
        .map_err(|_| unavailable(false))?;
    match blocking::poll_blocking(py, rx, timeout) {
        Ok(Ok(value)) => value.map_err(|(e, sent)| e.python(sent, e.retires())),
        Ok(Err(_)) => Err(unavailable(target)),
        Err(WaitError::TimedOut) => Err(blocking::timeout_error(
            py,
            &format!("{waiting} deadline expired"),
            target,
            true,
        )),
        Err(WaitError::Py(err)) => Err(err),
    }
}
pub(crate) fn request_detached<T, Q>(
    requests: &mpsc::Sender<Q>,
    build: impl FnOnce(Response<T>) -> Q,
    timeout: Option<Duration>,
) -> Result<Result<T, (Failure, bool)>, &'static str> {
    let (reply, rx) = oneshot::channel();
    requests
        .try_send(build(reply))
        .map_err(|_| "connection unavailable")?;
    match blocking::poll_detached(rx, timeout) {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(_)) => Err("connection unavailable"),
        Err(()) => Err("result stream deadline expired"),
    }
}

impl Drop for SessionHandle {
    fn drop(&mut self) {
        if let Some(t) = self.tokio_backend()
            && let Some(d) = &t.sequential
        {
            d.promote();
        }
    }
}

//! Runs a physical PostgreSQL session to completion independently of its Python waiter.
mod sequential;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use pyo3::prelude::*;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot, watch};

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
    Settle(Response<()>),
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
/// The worker owns the socket until its last frame or physical retirement.
#[pyclass(frozen, weakref, module = "gres._lib")]
pub(crate) struct SessionHandle {
    sequential: Option<Arc<sequential::Driver>>,
    observation: Arc<wire::Observation>,
    mode: BackendMode,
    auto_prepare: Option<bool>,
    idle_failure: Arc<OnceLock<Failure>>,
    opening: Mutex<Option<oneshot::Receiver<Result<(), Failure>>>>,
    requests: mpsc::Sender<Request>,
    stop: watch::Sender<bool>,
    finished: watch::Receiver<()>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackendMode {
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
                let _delivery = reply.send(Ok(()));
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
    #[pyo3(signature=(route,tls,parameters,cleanup,auth,mode,provider=None,max_value_bytes=None,metered=false,auto_prepare=None))]
    fn start(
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
    ) -> PyResult<Self> {
        // Keep independent sessions runnable on separate workers. A single native
        // reactor reduced CPU use but increased small-read tail latency while an
        // unrelated session fetched a large result or streamed COPY (#370).
        static RT: OnceLock<(u32, Runtime)> = OnceLock::new();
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
            credentials: crate::provider::Credentials::new(provider.unwrap_or_default()),
        };
        let cleanup = Duration::try_from_secs_f64(cleanup)
            .map_err(|_| Failure::Input("invalid cleanup timeout").python(false, false))?;
        let (pid, runtime) = if let Some(runtime) = RT.get() {
            runtime
        } else {
            // Both starting the worker threads and waiting for another opener to start
            // them belong outside Python attachment. Warm opens never detach here.
            Python::attach(|py| {
                py.detach(|| {
                    RT.get_or_try_init(|| Runtime::new().map(|rt| (std::process::id(), rt)))
                        .map(|_| ())
                        .map_err(PyErr::from)
                })
            })?;
            RT.get().expect("runtime was initialized")
        };
        if *pid != std::process::id() {
            return Err(
                Failure::Interface("cannot reuse native runtime after fork").python(false, false)
            );
        }
        let (requests, receiver) = mpsc::channel(1);
        let (stop, stopped) = watch::channel(false);
        let (done, finished) = watch::channel(());
        let (mut ready, opened) = oneshot::channel();
        let observation = Arc::new(wire::Observation::new(metered));
        let observe = Arc::clone(&observation);
        let idle_failure = Arc::new(OnceLock::new());
        let failure = Arc::clone(&idle_failure);
        let sequential = sequential.then(|| sequential::Driver::new(runtime.handle().clone()));
        let scheduler = sequential.clone();
        runtime.spawn(async move {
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
            sequential,
            observation,
            mode,
            auto_prepare: auto_prepare
                .or_else(|| (mode != BackendMode::Transaction).then_some(true)),
            idle_failure,
            opening: Mutex::new(Some(opened)),
            requests,
            stop,
            finished,
        })
    }
    async fn ready(&self) -> PyResult<()> {
        let rx = self
            .opening
            .lock()
            .expect("opening receiver ownership")
            .take();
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
        let (owned, pending) = contents
            .ok_or_else(|| Failure::Interface("group already submitted").python(false, false))?;
        let counts = self
            .submit(|reply| Request::Group(owned, reply), true)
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
        captured: bool,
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
        captured: bool,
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
    fn has_observations(&self) -> bool {
        self.observation.has_observations()
    }
    fn take_notices(&self) -> Option<(Vec<crate::wire::Notice>, u64)> {
        self.observation.take_notices()
    }
    fn begin_operation(&self) {
        self.observation.begin_operation();
    }
    #[getter]
    fn possibly_sent(&self) -> bool {
        self.observation.possibly_sent()
    }
    #[getter]
    fn retiring(&self) -> bool {
        *self.stop.borrow() || self.requests.is_closed()
    }
    #[getter]
    fn resetting(&self) -> bool {
        self.observation
            .reset_running
            .load(std::sync::atomic::Ordering::Acquire)
    }
    /// True once after an operation sent with `reset_after` handed the session back: this
    /// worker resets it before its next request, so the pool returns it without a reset.
    fn take_reset_queued(&self) -> bool {
        self.observation.take_reset_queued()
    }
    fn retire(&self) {
        self.observation.stop_operation();
        self.stop.send_replace(true);
        if let Some(driver) = &self.sequential {
            driver.promote();
        }
    }
    /// Wait until the worker has finished any exchange whose caller stopped waiting.
    /// Returns whether the session is still usable.
    async fn settle(&self) -> bool {
        self.submit(Request::Settle, false).await.is_ok()
    }
    async fn closed(&self) {
        let mut rx = self.finished.clone();
        let _end = rx.changed().await;
    }
}

impl SessionHandle {
    /// Read a session-affine statement signature without sending a worker request. Its entry
    /// identity and generation are checked again on the worker before binding. The caller counts a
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
        let (reply, rx) = oneshot::channel();
        let request = build(reply);
        let closed = |admitted| {
            self.idle_failure.get().map_or_else(
                || unavailable(admitted && target && self.observation.possibly_sent()),
                |cause| cause.python(false, true),
            )
        };
        let value = if let Some(driver) = &self.sequential
            && request.caller_eligible()
        {
            let mut admitted = false;
            let control = matches!(request, Request::Transaction(..));
            driver
                .drive(
                    || {
                        admitted = self.requests.try_send(request).is_ok();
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
            if let Some(driver) = &self.sequential {
                // Hand off before admitting a request that could build a large packet
                // even though the socket limits bytes moved by each caller-driven exchange.
                driver.promote();
            }
            self.requests.try_send(request).map_err(|_| closed(false))?;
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

impl Drop for SessionHandle {
    fn drop(&mut self) {
        if let Some(d) = &self.sequential {
            d.promote();
        }
    }
}

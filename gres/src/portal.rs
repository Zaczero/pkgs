//! Pull row batches from one Execute or resume a suspended PostgreSQL portal on demand.
#[cfg(unix)]
use std::pin::pin;
#[cfg(unix)]
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
#[cfg(unix)]
use std::time::Duration;

use bytes::BytesMut;
use postgres_protocol::message::frontend as fe;
use pyo3::prelude::*;
use tokio::sync::{mpsc, watch};

#[cfg(unix)]
use crate::blocking;
#[cfg(unix)]
use crate::blocking::direct::{DirectWaitError, poll_blocking, poll_detached};
use crate::failure::Failure;
use crate::projection::{RowBatch, RowBuffer};
use crate::pull::{self, Read, Source};
use crate::query::{Description, Query};
use crate::rows::Codec;
#[cfg(unix)]
use crate::supervisor::direct::{DirectLease, DirectSession, DirectState};
use crate::supervisor::{Next, Response, exchange, request, request_blocking};
use crate::wire::Wire;

enum PortalKind {
    Tokio(mpsc::Sender<Read<RowBatch>>),
    #[cfg(unix)]
    Direct(Box<parking_lot::Mutex<DirectPortal<RowSink>>>),
}

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Portal(PortalKind);
#[pymethods]
impl Portal {
    async fn read(&self) -> PyResult<Option<RowBatch>> {
        match &self.0 {
            PortalKind::Tokio(tx) => request(tx, Read::Next, true).await,
            #[cfg(unix)]
            PortalKind::Direct(_) => Err(Failure::Interface(
                "direct portal cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    async fn close(&self) -> PyResult<()> {
        match &self.0 {
            PortalKind::Tokio(tx) => request(tx, Read::Close, true).await,
            #[cfg(unix)]
            PortalKind::Direct(_) => Err(Failure::Interface(
                "direct portal cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn read_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Option<RowBatch>> {
        match &self.0 {
            PortalKind::Tokio(tx) => {
                request_blocking(py, tx, Read::Next, true, timeout, "operation")
            },
            #[cfg(unix)]
            PortalKind::Direct(inner) => inner.lock().read_sync(py, timeout),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn close_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        match &self.0 {
            PortalKind::Tokio(tx) => {
                request_blocking(py, tx, Read::Close, true, timeout, "cleanup")
            },
            #[cfg(unix)]
            PortalKind::Direct(inner) => inner.lock().close_sync(py, timeout),
        }
    }
}
/// One portal driver; each sink consumes borrowed DataRow payloads in its destination layout.
pub(crate) trait Sink {
    type Item;
    const TARGET_ROWS: usize;
    const TARGET_BYTES: u64;
    const RELEASE_ON_STALL: bool;
    fn push(&mut self, data: &[u8]) -> Result<(), Failure>;
    fn finish(&mut self, count: usize) -> Result<Self::Item, Failure>;
}
struct RowSink {
    codecs: Vec<Codec>,
    rows: RowBuffer,
}
impl Sink for RowSink {
    type Item = RowBatch;
    const TARGET_ROWS: usize = 256;
    const TARGET_BYTES: u64 = 64 * 1024;
    const RELEASE_ON_STALL: bool = true;
    fn push(&mut self, data: &[u8]) -> Result<(), Failure> {
        self.rows.push(&self.codecs, data)
    }
    fn finish(&mut self, _: usize) -> Result<RowBatch, Failure> {
        Ok(std::mem::take(&mut self.rows).finish(self.codecs.len()))
    }
}
struct Body<S> {
    description: Py<Description>,
    sink: S,
    count: i32,
    state: State,
}
enum State {
    Executing,
    Suspended,
    Complete,
}
impl<S: Sink> Body<S> {
    /// Synchronize a row-limited portal only after its last Execute, or after
    /// an explicit Close. An unrestricted Execute already sent its Sync.
    async fn finish(&mut self, wire: &mut Wire, close: bool) -> Result<(), Failure> {
        if self.count != 0 {
            let mut buf = BytesMut::new();
            if close {
                fe::close(b'P', "", &mut buf)?;
            }
            fe::sync(&mut buf);
            wire.send(&buf).await?;
        }
        let mut error = None;
        loop {
            let (tag, n) = wire.header().await?;
            match tag {
                b'3' if close && n == 0 => {},
                b'N' => wire.notice(n).await?,
                b'A' => wire.skip(n).await?,
                b'E' => error = Some(Failure::server(&wire.payload(n).await?)?),
                b'Z' => {
                    wire.read_status(n).await?;
                    self.state = State::Complete;
                    return error.map_or(Ok(()), Err);
                },
                _ => return Err(Failure::Protocol("unexpected portal synchronization frame")),
            }
        }
    }
    async fn bound(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        loop {
            let (tag, n) = wire.header().await?;
            match tag {
                b'2' if n == 0 => return Ok(()),
                b'N' => wire.notice(n).await?,
                b'A' => wire.skip(n).await?,
                b'E' => {
                    let error = Failure::server(&wire.payload(n).await?)?;
                    self.finish(wire, false).await?;
                    return Err(error);
                },
                _ => return Err(Failure::Protocol("missing portal bind completion")),
            }
        }
    }
    async fn next(&mut self, wire: &mut Wire, drain: bool) -> Result<Option<S::Item>, Failure> {
        let mut rows = 0_usize;
        let mut bytes = 0_u64;
        let mut budget = pull::DRAIN;
        // A rejected field has been consumed. Report it only after the remaining
        // frames and ReadyForQuery have been drained, or retire on a drain failure.
        let mut rejected = None;
        while !matches!(self.state, State::Complete) {
            if matches!(self.state, State::Suspended) {
                if drain {
                    self.finish(wire, true).await?;
                    break;
                }
                let mut buf = BytesMut::new();
                fe::execute("", self.count, &mut buf)?;
                fe::flush(&mut buf);
                wire.send(&buf).await?;
                self.state = State::Executing;
            }
            let (tag, n) = wire.header().await?;
            match tag {
                b'D' if drain => {
                    if self.count == 0 {
                        budget = budget
                            .checked_sub(n.wrapping_add(5))
                            .ok_or(Failure::Drain)?;
                    }
                    if let Err(error) = wire.discard_row(n).await {
                        if !error.is_decoding() {
                            return Err(error);
                        }
                        rejected.get_or_insert(error);
                    }
                },
                b'D' => {
                    wire.decode_row(n, |row| self.sink.push(row)).await?;
                    rows = rows.wrapping_add(1);
                    bytes = bytes.wrapping_add(n.wrapping_add(5));
                    // An indivisible row may exceed this target; never restrict result size.
                    if rows >= S::TARGET_ROWS
                        || bytes >= S::TARGET_BYTES
                        || (S::RELEASE_ON_STALL && !wire.read_ready().await?)
                    {
                        break;
                    }
                },
                b's' if n == 0 && self.count > 0 => {
                    self.state = State::Suspended;
                    if rows != 0 {
                        break;
                    }
                },
                b'C' => {
                    wire.command_tag(n).await?;
                    self.finish(wire, false).await?;
                },
                b'E' => {
                    let error = Failure::server(&wire.payload(n).await?)?;
                    self.finish(wire, false).await?;
                    return Err(error);
                },
                b'N' => wire.notice(n).await?,
                b'A' => wire.skip(n).await?,
                _ => return Err(Failure::Protocol("unexpected portal execution frame")),
            }
        }
        if let Some(error) = rejected {
            return Err(error);
        }
        (rows != 0).then(|| self.sink.finish(rows)).transpose()
    }
}
impl<S: Sink> Source for Body<S> {
    type Item = S::Item;
    async fn read(&mut self, wire: &mut Wire) -> Result<Option<S::Item>, Failure> {
        self.next(wire, false)
            .await
            .map_err(|e| e.with_column_names(&self.description.get().layout.names))
    }
    async fn close(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        self.next(wire, true)
            .await
            .map(|_| ())
            .map_err(|e| e.with_column_names(&self.description.get().layout.names))
    }
}
pub(crate) async fn open(
    query: Query,
    count: i32,
    wire: &mut Wire,
    reply: Response<Portal>,
    stop: &mut watch::Receiver<bool>,
) -> Next {
    run(
        query,
        count,
        wire,
        reply,
        stop,
        |codecs| RowSink {
            codecs: codecs.into_owned(),
            rows: RowBuffer::default(),
        },
        |tx| Portal(PortalKind::Tokio(tx)),
    )
    .await
}
pub(crate) async fn run<S: Sink, H>(
    query: Query,
    count: i32,
    wire: &mut Wire,
    reply: Response<H>,
    stop: &mut watch::Receiver<bool>,
    plan: impl FnOnce(std::borrow::Cow<'_, [Codec]>) -> S,
    handle: impl FnOnce(mpsc::Sender<Read<S::Item>>) -> H,
) -> Next {
    let (sender, requests) = mpsc::channel(1);
    let mut body = None;
    let next = exchange(reply, stop, async {
        let (mut buf, codecs) = query
            .prepare_bind(wire, false)
            .await
            .map_err(|e| (e, false))?;
        let sink = plan(codecs);
        let description = query.into_description();
        fe::execute("", count, &mut buf).map_err(|e| (Failure::from(e), false))?;
        if count == 0 {
            // No PortalSuspended needs to preserve an implicit transaction. End
            // the exchange in this write while reading the result in bounded batches.
            fe::sync(&mut buf);
        } else {
            fe::flush(&mut buf);
        }
        wire.send_target(&buf).await.map_err(|e| (e, true))?;
        drop(buf);
        let mut cursor = Body {
            description,
            sink,
            count,
            state: State::Executing,
        };
        cursor.bound(wire).await.map_err(|e| (e, true))?;
        body = Some(cursor);
        Ok(handle(sender))
    })
    .await;
    if let Some(body) = body {
        pull::serve(body, wire, requests, stop).await
    } else {
        next
    }
}

#[cfg(unix)]
pub(crate) type DetachedRead<T> = Result<Result<Option<T>, (Failure, bool)>, &'static str>;

#[cfg(unix)]
pub(crate) struct DirectPortal<S: Sink> {
    lease: Option<DirectLease>,
    body: Body<S>,
    failed_conversion: bool,
}

#[cfg(unix)]
impl<S: Sink + Send> DirectPortal<S>
where
    S::Item: Send,
{
    pub(crate) fn read_sync(
        &mut self,
        py: Python<'_>,
        timeout: Option<f64>,
    ) -> PyResult<Option<S::Item>> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let Some(lease) = &mut self.lease else {
            return Err(Failure::Interface("connection unavailable").python(false, true));
        };
        if self.failed_conversion {
            return Err(
                Failure::Shape("result conversion failed; close the reader").python(true, false)
            );
        }
        let retired = Arc::clone(&lease.state().retired);
        let polled = {
            let Some(ds) = lease.session_mut() else {
                return Err(Failure::Interface("connection unavailable").python(false, true));
            };
            let handle = ds.handle.clone_handle();
            let fut = pin!(self.body.read(&mut ds.session.wire));
            poll_blocking(py, &handle, &retired, fut, timeout)
        };
        match polled {
            Ok(Ok(Some(batch))) => Ok(Some(batch)),
            Ok(Ok(None)) => {
                lease.return_clean();
                self.lease = None;
                Ok(None)
            },
            Ok(Err(err)) => {
                if err.is_decoding() {
                    self.failed_conversion = true;
                    Err(err.python(true, false))
                } else if err.retires() {
                    lease.retire_and_drop();
                    self.lease = None;
                    Err(err.python(true, true))
                } else {
                    lease.return_clean();
                    self.lease = None;
                    Err(err.python(true, false))
                }
            },
            Err(DirectWaitError::TimedOut) => {
                lease.spawn_cancel();
                lease.retire_and_drop();
                self.lease = None;
                Err(blocking::timeout_error(
                    py,
                    "operation deadline expired",
                    true,
                    true,
                ))
            },
            Err(DirectWaitError::Py(err)) => {
                lease.spawn_cancel();
                lease.retire_and_drop();
                self.lease = None;
                Err(err)
            },
            Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                lease.retire_and_drop();
                self.lease = None;
                Err(Failure::Interface("connection unavailable").python(true, true))
            },
        }
    }

    pub(crate) fn close_sync(&mut self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let Some(mut lease) = self.lease.take() else {
            if matches!(self.body.state, State::Complete) {
                return Ok(());
            }
            return Err(Failure::Interface("connection unavailable").python(false, true));
        };
        let retired = Arc::clone(&lease.state().retired);
        let polled = {
            let Some(ds) = lease.session_mut() else {
                return Err(Failure::Interface("connection unavailable").python(false, true));
            };
            let handle = ds.handle.clone_handle();
            let fut = pin!(self.body.close(&mut ds.session.wire));
            poll_blocking(py, &handle, &retired, fut, timeout)
        };
        match polled {
            Ok(Ok(())) => {
                lease.return_clean();
                Ok(())
            },
            Ok(Err(err)) => {
                if err.retires() {
                    lease.retire_and_drop();
                } else {
                    lease.return_clean();
                }
                Err(err.python(true, err.retires()))
            },
            Err(DirectWaitError::TimedOut) => {
                lease.spawn_cancel();
                lease.retire_and_drop();
                Err(blocking::timeout_error(
                    py,
                    "cleanup deadline expired",
                    true,
                    true,
                ))
            },
            Err(DirectWaitError::Py(err)) => {
                lease.spawn_cancel();
                lease.retire_and_drop();
                Err(err)
            },
            Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                lease.retire_and_drop();
                Err(Failure::Interface("connection unavailable").python(true, true))
            },
        }
    }

    /// Poll one batch from a detached (non-Python-attached) context such as Arrow C Stream.
    pub(crate) fn read_detached(&mut self, timeout: Option<Duration>) -> DetachedRead<S::Item> {
        let Some(lease) = &mut self.lease else {
            return Err("connection unavailable");
        };
        if self.failed_conversion {
            return Ok(Err((
                Failure::Shape("result conversion failed; close the reader"),
                true,
            )));
        }
        let retired = Arc::clone(&lease.state().retired);
        let polled = {
            let Some(ds) = lease.session_mut() else {
                return Err("connection unavailable");
            };
            let handle = ds.handle.clone_handle();
            let fut = pin!(self.body.read(&mut ds.session.wire));
            poll_detached(&handle, &retired, fut, timeout)
        };
        match polled {
            Ok(Ok(Some(batch))) => Ok(Ok(Some(batch))),
            Ok(Ok(None)) => {
                lease.return_clean();
                self.lease = None;
                Ok(Ok(None))
            },
            Ok(Err(err)) => {
                if err.is_decoding() {
                    self.failed_conversion = true;
                } else if err.retires() {
                    lease.retire_and_drop();
                    self.lease = None;
                } else {
                    lease.return_clean();
                    self.lease = None;
                }
                Ok(Err((err, true)))
            },
            Err(DirectWaitError::TimedOut) => {
                lease.spawn_cancel();
                lease.retire_and_drop();
                self.lease = None;
                Err("result stream deadline expired")
            },
            Err(
                DirectWaitError::Retired | DirectWaitError::NoInterest | DirectWaitError::Py(_),
            ) => {
                lease.retire_and_drop();
                self.lease = None;
                Err("connection unavailable")
            },
        }
    }
}

#[cfg(unix)]
pub(crate) fn open_direct(
    py: Python<'_>,
    state: Arc<DirectState>,
    ds: DirectSession,
    interrupted: &AtomicBool,
    query: Query,
    count: i32,
    timeout: Option<Duration>,
) -> PyResult<Portal> {
    let portal = run_direct(
        py,
        state,
        ds,
        interrupted,
        query,
        count,
        timeout,
        |codecs| RowSink {
            codecs: codecs.into_owned(),
            rows: RowBuffer::default(),
        },
    )?;
    Ok(Portal(PortalKind::Direct(Box::new(
        parking_lot::Mutex::new(portal),
    ))))
}

#[cfg(unix)]
pub(crate) fn run_direct<S: Sink + Send>(
    py: Python<'_>,
    state: Arc<DirectState>,
    mut ds: DirectSession,
    interrupted: &AtomicBool,
    query: Query,
    count: i32,
    timeout: Option<Duration>,
    plan: impl FnOnce(std::borrow::Cow<'_, [Codec]>) -> S + Send,
) -> PyResult<DirectPortal<S>> {
    let outcome = {
        let handle = ds.handle.clone_handle();
        let fut = pin!(async {
            if let Err(err) = ds.drain_idle().await {
                return Err((err, false));
            }
            let wire = &mut ds.session.wire;
            let (mut buf, codecs) = query
                .prepare_bind(wire, false)
                .await
                .map_err(|e| (e, false))?;
            let sink = plan(codecs);
            let description = query.into_description();
            fe::execute("", count, &mut buf).map_err(|e| (Failure::from(e), false))?;
            if count == 0 {
                fe::sync(&mut buf);
            } else {
                fe::flush(&mut buf);
            }
            wire.send_target(&buf).await.map_err(|e| (e, true))?;
            drop(buf);
            let mut cursor = Body {
                description,
                sink,
                count,
                state: State::Executing,
            };
            cursor.bound(wire).await.map_err(|e| (e, true))?;
            Ok(cursor)
        });
        poll_blocking(py, &handle, &state.retired, fut, timeout)
    };
    let (lease, body) = DirectLease::opened(py, state, ds, interrupted, outcome)?;
    Ok(DirectPortal {
        lease: Some(lease),
        body,
        failed_conversion: false,
    })
}

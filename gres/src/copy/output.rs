//! Pull-driven CopyData consumption. Python owns each delivered chunk; no total-result buffer exists.
#[cfg(unix)]
use std::pin::pin;
#[cfg(unix)]
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
#[cfg(unix)]
use std::time::Duration;

use pyo3::prelude::*;
use tokio::sync::{mpsc, watch};

use super::{Direction, start, synchronize};
#[cfg(unix)]
use crate::blocking;
#[cfg(unix)]
use crate::blocking::direct::{DirectWaitError, poll_blocking};
use crate::failure::Failure;
use crate::literal::LiteralChecks;
use crate::pull::{DRAIN, Read, Source};
#[cfg(unix)]
use crate::supervisor::direct::{DirectLease, DirectSession, DirectState};
use crate::supervisor::{Next, Response, exchange, request, request_blocking};
use crate::wire::Wire;

/// Transport chunks need not be rows. Limit per-read memory, not the size of a row or result.
const CHUNK: usize = 64 * 1024;

enum CopyOutputKind {
    Tokio(mpsc::Sender<Read<Vec<u8>>>),
    #[cfg(unix)]
    Direct(Box<parking_lot::Mutex<DirectCopyOutput>>),
}

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct CopyOutput(CopyOutputKind);
#[pymethods]
impl CopyOutput {
    async fn read(&self) -> PyResult<Option<Vec<u8>>> {
        match &self.0 {
            CopyOutputKind::Tokio(tx) => request(tx, Read::Next, true).await,
            #[cfg(unix)]
            CopyOutputKind::Direct(_) => Err(Failure::Interface(
                "direct COPY output cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    async fn close(&self) -> PyResult<()> {
        match &self.0 {
            CopyOutputKind::Tokio(tx) => request(tx, Read::Close, true).await,
            #[cfg(unix)]
            CopyOutputKind::Direct(_) => Err(Failure::Interface(
                "direct COPY output cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn read_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Option<Vec<u8>>> {
        match &self.0 {
            CopyOutputKind::Tokio(tx) => {
                request_blocking(py, tx, Read::Next, true, timeout, "operation")
            },
            #[cfg(unix)]
            CopyOutputKind::Direct(inner) => inner.lock().read_sync(py, timeout),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn close_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        match &self.0 {
            CopyOutputKind::Tokio(tx) => {
                request_blocking(py, tx, Read::Close, true, timeout, "cleanup")
            },
            #[cfg(unix)]
            CopyOutputKind::Direct(inner) => inner.lock().close_sync(py, timeout),
        }
    }
}
struct Body {
    remaining: u64,
    complete: bool,
}
impl Body {
    /// Fill from consecutive CopyData frames, stopping before any result byte beyond the chunk target.
    async fn next(&mut self, wire: &mut Wire, drain: bool) -> Result<Option<Vec<u8>>, Failure> {
        let mut output = Vec::new();
        let mut budget = DRAIN;
        while !self.complete {
            if self.remaining != 0 {
                if drain {
                    budget = budget.checked_sub(self.remaining).ok_or(Failure::Drain)?;
                    wire.skip(self.remaining).await?;
                    self.remaining = 0;
                } else {
                    let n = self.remaining.min(CHUNK.wrapping_sub(output.len()) as u64);
                    wire.append(n, &mut output).await?;
                    self.remaining = self.remaining.wrapping_sub(n);
                    if output.len() == CHUNK {
                        break;
                    }
                    // Deliver immediately when the producer has nothing else ready: a slow
                    // statement need not finish another row merely to release a partial chunk.
                    if !wire.read_ready().await? {
                        break;
                    }
                }
            } else {
                let (tag, len) = wire.header().await?;
                match tag {
                    b'd' => self.remaining = len,
                    b'c' if len == 0 => {
                        let tag = synchronize(wire, None).await?;
                        if !tag.as_deref().is_some_and(|s| s.starts_with("COPY ")) {
                            return Err(Failure::Protocol("missing COPY output completion"));
                        }
                        self.complete = true;
                    },
                    b'E' => {
                        let error = Failure::server(&wire.payload(len).await?)?;
                        synchronize(wire, None).await?;
                        return Err(error);
                    },
                    b'N' => wire.notice(len).await?,
                    b'A' => wire.skip(len).await?,
                    _ => return Err(Failure::Protocol("unexpected frame during COPY output")),
                }
            }
        }
        Ok((!output.is_empty()).then_some(output))
    }
}
pub(crate) async fn transmit(
    wire: &mut Wire,
    sql: &str,
    checks: Option<&LiteralChecks>,
    ready: Response<CopyOutput>,
    stop: &mut watch::Receiver<bool>,
) -> Next {
    let (sender, requests) = mpsc::channel(1);
    let mut admitted = false;
    let next = exchange(ready, stop, async {
        let mut sent = false;
        start(wire, sql, checks, Direction::Out, &mut sent)
            .await
            .map_err(|e| (e, sent))?;
        admitted = true;
        Ok(CopyOutput(CopyOutputKind::Tokio(sender)))
    })
    .await;
    if !admitted {
        return next;
    }
    let body = Body {
        remaining: 0,
        complete: false,
    };
    crate::pull::serve(body, wire, requests, stop).await
}
impl Source for Body {
    type Item = Vec<u8>;
    async fn read(&mut self, wire: &mut Wire) -> Result<Option<Self::Item>, Failure> {
        self.next(wire, false).await
    }
    async fn close(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        self.next(wire, true).await.map(|_| ())
    }
}

#[cfg(unix)]
struct DirectCopyOutput {
    lease: Option<DirectLease>,
    body: Body,
}

#[cfg(unix)]
impl DirectCopyOutput {
    fn read_sync(&mut self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Option<Vec<u8>>> {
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
            Ok(Ok(Some(chunk))) => Ok(Some(chunk)),
            Ok(Ok(None)) => {
                lease.return_clean();
                self.lease = None;
                Ok(None)
            },
            Ok(Err(err)) => {
                if err.retires() {
                    lease.retire_and_drop();
                } else {
                    lease.return_clean();
                }
                self.lease = None;
                Err(err.python(true, err.retires()))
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

    fn close_sync(&mut self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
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
            if self.body.complete {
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
}

#[cfg(unix)]
pub(crate) fn transmit_direct(
    py: Python<'_>,
    state: Arc<DirectState>,
    mut ds: DirectSession,
    interrupted: &AtomicBool,
    sql: &str,
    checks: Option<&LiteralChecks>,
    timeout: Option<Duration>,
) -> PyResult<CopyOutput> {
    let outcome = {
        let handle = ds.handle.clone_handle();
        let fut = pin!(async {
            if let Err(err) = ds.drain_idle().await {
                return Err((err, false));
            }
            let mut sent = false;
            start(&mut ds.session.wire, sql, checks, Direction::Out, &mut sent)
                .await
                .map_err(|e| (e, sent))
        });
        poll_blocking(py, &handle, &state.retired, fut, timeout)
    };
    let (lease, ()) = DirectLease::opened(py, state, ds, interrupted, outcome)?;
    Ok(CopyOutput(CopyOutputKind::Direct(Box::new(
        parking_lot::Mutex::new(DirectCopyOutput {
            lease: Some(lease),
            body: Body {
                remaining: 0,
                complete: false,
            },
        }),
    ))))
}

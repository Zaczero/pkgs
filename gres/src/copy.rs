//! Single-statement COPY admission and synchronization, shared by raw input and output. The session remains inside the transfer until PostgreSQL synchronizes or the worker retires it.
mod encode;
pub(crate) use encode::{CopyEncoder, EncodedBatch};
mod output;
mod rows;
pub(crate) use rows::RowEncoder;
mod target;
#[cfg(test)]
mod tests;
#[cfg(unix)]
use std::pin::pin;
#[cfg(unix)]
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
#[cfg(unix)]
use std::time::Duration;
use std::time::Instant;

use bytes::BytesMut;
#[cfg(unix)]
pub(crate) use output::transmit_direct;
pub(crate) use output::{CopyOutput, transmit};
use postgres_protocol::IsNull;
use postgres_protocol::message::frontend as fe;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
pub(crate) use target::CopyTarget;
use tokio::sync::{mpsc, watch};

#[cfg(unix)]
use crate::blocking;
#[cfg(unix)]
use crate::blocking::direct::{DirectWaitError, poll_blocking};
use crate::failure::Failure;
use crate::literal::LiteralChecks;
use crate::query::{self, ResultMode};
#[cfg(unix)]
use crate::supervisor::direct::{DirectLease, DirectSession, DirectState};
use crate::supervisor::{
    Next, Response, exchange, finish_exchange, request, request_blocking, request_blocking_duration,
};
use crate::wire::Wire;

enum Payload {
    Python(PyBackedBytes),
    Native(Vec<u8>),
}
impl Payload {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Python(b) => b,
            Self::Native(b) => b,
        }
    }
}
enum Input {
    Data(Payload, Response<()>),
    End(bool, Response<String>),
}

enum CopyInputKind {
    Tokio(mpsc::Sender<Input>),
    #[cfg(unix)]
    Direct(Box<parking_lot::Mutex<DirectCopyInput>>),
}

/// The producer cannot access the session. Its only capability is feeding this COPY operation.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct CopyInput(CopyInputKind);
#[pymethods]
impl CopyInput {
    async fn write(&self, data: PyBackedBytes) -> PyResult<()> {
        match &self.0 {
            CopyInputKind::Tokio(tx) => {
                request(tx, |r| Input::Data(Payload::Python(data), r), true).await
            },
            #[cfg(unix)]
            CopyInputKind::Direct(_) => Err(Failure::Interface(
                "direct COPY input cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    async fn write_batch(&self, batch: Py<EncodedBatch>) -> PyResult<()> {
        match &self.0 {
            CopyInputKind::Tokio(tx) => {
                let chunks = Python::attach(|py| batch.try_borrow_mut(py)?.take())?;
                for chunk in chunks {
                    request(tx, |r| Input::Data(Payload::Native(chunk), r), true).await?;
                }
                Ok(())
            },
            #[cfg(unix)]
            CopyInputKind::Direct(_) => Err(Failure::Interface(
                "direct COPY input cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    async fn finish(&self, abort: bool) -> PyResult<String> {
        match &self.0 {
            CopyInputKind::Tokio(tx) => request(tx, |r| Input::End(abort, r), true).await,
            #[cfg(unix)]
            CopyInputKind::Direct(_) => Err(Failure::Interface(
                "direct COPY input cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    #[pyo3(signature=(data, timeout=None))]
    fn write_sync(
        &self,
        py: Python<'_>,
        data: PyBackedBytes,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        match &self.0 {
            CopyInputKind::Tokio(tx) => request_blocking(
                py,
                tx,
                |r| Input::Data(Payload::Python(data), r),
                true,
                timeout,
                "operation",
            ),
            #[cfg(unix)]
            CopyInputKind::Direct(inner) => {
                let timeout = blocking::timeout_duration(timeout)?;
                inner.lock().write_bytes(py, &data, timeout)
            },
        }
    }
    #[pyo3(signature=(batch, timeout=None))]
    fn write_batch_sync(
        &self,
        py: Python<'_>,
        batch: &Bound<'_, EncodedBatch>,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let timeout = crate::blocking::timeout_duration(timeout)?;
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        let chunks = batch.try_borrow_mut()?.take()?;
        let mut sent_any = false;
        for chunk in chunks {
            let remaining = match deadline {
                Some(end) => {
                    let now = Instant::now();
                    if now >= end {
                        #[cfg(unix)]
                        if sent_any && let CopyInputKind::Direct(inner) = &self.0 {
                            let mut guard = inner.lock();
                            if let Some(mut lease) = guard.lease.take() {
                                lease.spawn_cancel();
                                lease.retire_and_drop();
                            }
                        }
                        return Err(crate::blocking::timeout_error(
                            py,
                            if sent_any {
                                "operation deadline expired"
                            } else {
                                "deadline expired before dispatch"
                            },
                            sent_any,
                            sent_any,
                        ));
                    }
                    Some(end.saturating_duration_since(now))
                },
                None => None,
            };
            match &self.0 {
                CopyInputKind::Tokio(tx) => {
                    request_blocking_duration(
                        py,
                        tx,
                        |r| Input::Data(Payload::Native(chunk), r),
                        true,
                        remaining,
                        "operation",
                    )?;
                },
                #[cfg(unix)]
                CopyInputKind::Direct(inner) => {
                    inner.lock().write_bytes(py, &chunk, remaining)?;
                },
            }
            sent_any = true;
        }
        Ok(())
    }
    #[pyo3(signature=(abort, timeout=None))]
    fn finish_sync(&self, py: Python<'_>, abort: bool, timeout: Option<f64>) -> PyResult<String> {
        match &self.0 {
            CopyInputKind::Tokio(tx) => {
                request_blocking(py, tx, |r| Input::End(abort, r), true, timeout, "operation")
            },
            #[cfg(unix)]
            CopyInputKind::Direct(inner) => inner.lock().finish_sync(py, abort, timeout),
        }
    }
}

pub(crate) async fn receive(
    wire: &mut Wire,
    sql: &str,
    checks: Option<&LiteralChecks>,
    ready: Response<CopyInput>,
    stop: &mut watch::Receiver<bool>,
) -> Next {
    // The producer awaits each Data reply before pulling again. A cancelled
    // write can still occupy its slot when the producer queues the abort.
    let (tx, mut input) = mpsc::channel(2);
    let mut receiving = false;
    let next = exchange(ready, stop, async {
        let mut sent = false;
        start(wire, sql, checks, Direction::In, &mut sent)
            .await
            .map_err(|e| (e, sent))?;
        receiving = true;
        Ok(CopyInput(CopyInputKind::Tokio(tx)))
    })
    .await;
    if !receiving {
        return next;
    }
    loop {
        let msg = tokio::select! {
            biased;
            _ = stop.changed() => return Next::Cancel,
            ready = wire.readable() => {
                let response=tokio::select! {
                    biased;
                    _=stop.changed()=>return Next::Cancel,
                    response=async {ready?;input_feedback(wire).await} => response,
                };
                let Err(failure)=response else {continue;};
                return deliver_rejection(failure, &mut input, stop).await;
            },
            msg = input.recv() => msg,
        };
        match msg {
            Some(Input::Data(bytes, reply)) => {
                let next = exchange(reply, stop, async {
                    // The transfer owns each immutable payload through its write acknowledgment.
                    wire.copy_data(bytes.bytes()).await.map_err(|e| (e, true))
                })
                .await;
                if !matches!(next, Next::Ready) {
                    return next;
                }
            },
            Some(Input::End(abort, reply)) => {
                return finish_exchange(reply, stop, async {
                    finish(wire, abort).await.map_err(|e| (e, true))
                })
                .await;
            },
            None => return Next::Cancel,
        }
    }
}
/// Inspect exactly one frame: PostgreSQL may reject input before the producer finishes.
async fn input_feedback(wire: &mut Wire) -> Result<(), Failure> {
    let (tag, len) = wire.raw_header().await?;
    match tag {
        b'N' => wire.notice(len).await,
        b'A' => wire.skip(len).await,
        b'S' => wire.parameter_status(len).await,
        b'E' => {
            let err = Failure::server(&wire.payload(len).await?)?;
            synchronize(wire, None).await?;
            Err(err)
        },
        _ => Err(Failure::Protocol("unexpected frame during COPY input")),
    }
}
/// Deliver rejection at the next driver boundary without pulling more input or cancelling the producer.
async fn deliver_rejection(
    mut failure: Failure,
    input: &mut mpsc::Receiver<Input>,
    stop: &mut watch::Receiver<bool>,
) -> Next {
    let next = if failure.retires() {
        Next::Retire
    } else {
        Next::Ready
    };
    loop {
        let request =
            tokio::select! {biased; _=stop.changed()=>return Next::Retire, r=input.recv()=>r};
        match request {
            Some(Input::Data(_, reply)) => {
                // Cancellation can replace the pending write with an abort.
                // Give that waiter the server result, not a closed channel.
                let Err(Err((undelivered, _))) = reply.send(Err((failure, true))) else {
                    return next;
                };
                failure = undelivered;
            },
            Some(Input::End(_, reply)) => {
                let _delivery = reply.send(Err((failure, true)));
                return next;
            },
            None => return next,
        }
    }
}

enum Direction {
    In,
    Out,
}
async fn start(
    wire: &mut Wire,
    sql: &str,
    checks: Option<&LiteralChecks>,
    direction: Direction,
    sent: &mut bool,
) -> Result<(), Failure> {
    if let Some(checks) = checks {
        checks.confirm(wire).await?;
    }
    query::describe(
        wire,
        query::Statement::Unnamed(sql),
        ResultMode::Copy,
        query::Boundary::Dependent,
    )
    .await?;
    let mut buf = BytesMut::new();
    fe::bind(
        "",
        "",
        [],
        std::iter::empty::<()>(),
        |(), _| Ok(IsNull::Yes),
        [],
        &mut buf,
    )
    .map_err(|_| Failure::Protocol("cannot frame COPY Bind"))?;
    fe::execute("", 0, &mut buf)?;
    fe::flush(&mut buf);
    *sent = true;
    wire.send_target(&buf).await?;
    loop {
        let (tag, len) = wire.header().await?;
        match tag {
            b'2' if len == 0 => {},
            b'N' => wire.notice(len).await?,
            b'A' => wire.skip(len).await?,
            b'G' | b'H'
                if matches!(
                    (&direction, tag),
                    (Direction::In, b'G') | (Direction::Out, b'H')
                ) =>
            {
                let body = wire.payload(len).await?;
                validate_format(&body)?;
                return Ok(());
            },
            b'G' => {
                wire.skip(len).await?;
                match synchronize(wire, Some(true)).await {
                    Err(Failure::Server { .. }) => {
                        return Err(Failure::Shape(
                            "expected COPY TO STDOUT; aborted unexpected input",
                        ));
                    },
                    Err(error) => return Err(error),
                    Ok(_) => {
                        return Err(Failure::Protocol("unexpected COPY input was not aborted"));
                    },
                }
            },
            b'H' | b'W' => {
                return Err(Failure::CopyStream(
                    "expected COPY FROM STDIN, received output; session closed",
                ));
            },
            b'E' => {
                let e = Failure::server(&wire.payload(len).await?)?;
                synchronize(wire, None).await?;
                return Err(e);
            },
            b'C' | b'I' => {
                if tag == b'C' {
                    wire.command_tag(len).await?;
                } else if len != 0 {
                    return Err(Failure::Protocol("invalid empty query response"));
                }
                synchronize(wire, None).await?;
                return Err(Failure::Shape("statement did not start a COPY transfer"));
            },
            _ => return Err(Failure::Protocol("unexpected COPY startup frame")),
        }
    }
}
/// Format codes describe the opaque bytes but never change their interpretation in raw mode.
fn validate_format(body: &[u8]) -> Result<(), Failure> {
    if let [0 | 1, high, low, formats @ ..] = body
        && usize::from(u16::from_be_bytes([*high, *low])) * 2 == formats.len()
        && formats
            .as_chunks::<2>()
            .0
            .iter()
            .all(|code| matches!(code, [0, 0 | 1]))
    {
        Ok(())
    } else {
        Err(Failure::Protocol("invalid COPY column format"))
    }
}
async fn finish(wire: &mut Wire, abort: bool) -> Result<String, Failure> {
    let tag = synchronize(wire, Some(abort)).await?;
    tag.ok_or(Failure::Protocol("COPY ended without command completion"))
}
async fn synchronize(wire: &mut Wire, end: Option<bool>) -> Result<Option<String>, Failure> {
    let mut buf = BytesMut::new();
    match end {
        Some(true) => fe::copy_fail("input producer stopped", &mut buf)?,
        Some(false) => fe::copy_done(&mut buf),
        None => {},
    }
    fe::sync(&mut buf);
    wire.send(&buf).await?;
    let mut command = None;
    let mut failure = None;
    loop {
        let (tag, len) = wire.header().await?;
        match tag {
            b'C' => command = Some(wire.command_tag(len).await?),
            b'N' => wire.notice(len).await?,
            b'A' => wire.skip(len).await?,
            b'E' => failure = Some(Failure::server(&wire.payload(len).await?)?),
            b'Z' => {
                wire.read_status(len).await?;
                return failure.map_or(Ok(command), Err);
            },
            _ => return Err(Failure::Protocol("unexpected COPY completion frame")),
        }
    }
}

#[cfg(unix)]
struct DirectCopyInput {
    lease: Option<DirectLease>,
}

#[cfg(unix)]
impl DirectCopyInput {
    fn write_bytes(
        &mut self,
        py: Python<'_>,
        bytes: &[u8],
        timeout: Option<Duration>,
    ) -> PyResult<()> {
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
            let fut = pin!(write_copy_data_duplex(&mut ds.session.wire, bytes));
            poll_blocking(py, &handle, &retired, fut, timeout)
        };
        match polled {
            Ok(Ok(())) => Ok(()),
            Ok(Err((err, force_retire))) => {
                let retires = force_retire || err.retires();
                if retires {
                    lease.retire_and_drop();
                } else {
                    lease.return_clean();
                }
                self.lease = None;
                Err(err.python(true, retires))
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

    fn finish_sync(
        &mut self,
        py: Python<'_>,
        abort: bool,
        timeout: Option<f64>,
    ) -> PyResult<String> {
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
            return Err(Failure::Interface("connection unavailable").python(false, true));
        };
        let retired = Arc::clone(&lease.state().retired);
        let polled = {
            let Some(ds) = lease.session_mut() else {
                return Err(Failure::Interface("connection unavailable").python(false, true));
            };
            let handle = ds.handle.clone_handle();
            let fut = pin!(async {
                while ds.session.wire.read_ready().await? {
                    input_feedback(&mut ds.session.wire).await?;
                }
                finish(&mut ds.session.wire, abort).await
            });
            poll_blocking(py, &handle, &retired, fut, timeout)
        };
        match polled {
            Ok(Ok(tag)) => {
                lease.return_clean();
                Ok(tag)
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
                    "operation deadline expired",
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

/// Write `CopyData` frames while checking for early server `ErrorResponse` whenever the socket
/// is readable or writes would block, avoiding TCP send-buffer deadlock.
#[cfg(unix)]
async fn write_copy_data_duplex(wire: &mut Wire, bytes: &[u8]) -> Result<(), (Failure, bool)> {
    const MAX_PAYLOAD: usize = i32::MAX as usize - size_of::<i32>();
    while wire.read_ready().await.map_err(|e| (e, false))? {
        input_feedback(wire).await.map_err(|e| (e, false))?;
    }
    for part in bytes.chunks(MAX_PAYLOAD) {
        let len = (part.len() as i32).wrapping_add(size_of::<i32>() as i32);
        let mut header = [0_u8; 5];
        header[0] = b'd';
        header[1..5].copy_from_slice(&len.to_be_bytes());
        let mut sent = 0_usize;
        loop {
            if wire
                .write_frame_or_readable(&header, part, &mut sent)
                .await
                .map_err(|e| (e, sent > 0))?
            {
                break;
            }
            // Server sent a frame before the write finished. If a partial CopyData frame was
            // already emitted, any server rejection must retire the session because framing
            // cannot be resynchronized mid-frame.
            if let Err(err) = input_feedback(wire).await {
                return Err((err, sent > 0));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) fn receive_direct(
    py: Python<'_>,
    state: Arc<DirectState>,
    mut ds: DirectSession,
    interrupted: &AtomicBool,
    sql: &str,
    checks: Option<&LiteralChecks>,
    timeout: Option<Duration>,
) -> PyResult<CopyInput> {
    let outcome = {
        let handle = ds.handle.clone_handle();
        let fut = pin!(async {
            if let Err(err) = ds.drain_idle().await {
                return Err((err, false));
            }
            let mut sent = false;
            start(&mut ds.session.wire, sql, checks, Direction::In, &mut sent)
                .await
                .map_err(|e| (e, sent))
        });
        poll_blocking(py, &handle, &state.retired, fut, timeout)
    };
    let (lease, ()) = DirectLease::opened(py, state, ds, interrupted, outcome)?;
    Ok(CopyInput(CopyInputKind::Direct(Box::new(
        parking_lot::Mutex::new(DirectCopyInput { lease: Some(lease) }),
    ))))
}

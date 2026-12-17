//! Single-statement COPY admission and synchronization, shared by raw input and output. The session remains inside the transfer until PostgreSQL synchronizes or the worker retires it.
mod encode;
pub(crate) use encode::{CopyEncoder, EncodedBatch};
mod output;
mod rows;
pub(crate) use rows::RowEncoder;
mod target;
#[cfg(test)]
mod tests;
use bytes::BytesMut;
pub(crate) use output::{CopyOutput, transmit};
use postgres_protocol::IsNull;
use postgres_protocol::message::frontend as fe;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
pub(crate) use target::CopyTarget;
use tokio::sync::{mpsc, watch};

use crate::failure::Failure;
use crate::literal::LiteralChecks;
use crate::query::{self, ResultMode};
use crate::supervisor::{Next, Response, exchange, finish_exchange, request};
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
/// The producer cannot access the session. Its only capability is feeding this COPY operation.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct CopyInput(mpsc::Sender<Input>);
#[pymethods]
impl CopyInput {
    async fn write(&self, data: PyBackedBytes) -> PyResult<()> {
        request(&self.0, |r| Input::Data(Payload::Python(data), r), true).await
    }
    async fn write_batch(&self, batch: Py<EncodedBatch>) -> PyResult<()> {
        let chunks = Python::attach(|py| batch.try_borrow_mut(py)?.take())?;
        for chunk in chunks {
            request(&self.0, |r| Input::Data(Payload::Native(chunk), r), true).await?;
        }
        Ok(())
    }
    async fn finish(&self, abort: bool) -> PyResult<String> {
        request(&self.0, |r| Input::End(abort, r), true).await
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
        Ok(CopyInput(tx))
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

//! Pull row batches from one Execute or resume a suspended PostgreSQL portal on demand.
use bytes::BytesMut;
use postgres_protocol::message::frontend as fe;
use pyo3::prelude::*;
use tokio::sync::{mpsc, watch};

use crate::failure::Failure;
use crate::projection::{RowBatch, RowBuffer};
use crate::pull::{self, Read, Source};
use crate::query::{Description, Query};
use crate::rows::Codec;
use crate::supervisor::{Next, Response, exchange, request};
use crate::wire::Wire;

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Portal(mpsc::Sender<Read<RowBatch>>);
#[pymethods]
impl Portal {
    async fn read(&self) -> PyResult<Option<RowBatch>> {
        request(&self.0, Read::Next, true).await
    }
    async fn close(&self) -> PyResult<()> {
        request(&self.0, Read::Close, true).await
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
            .map_err(|e| e.with_columns(&self.description.get().layout))
    }
    async fn close(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        self.next(wire, true)
            .await
            .map(|_| ())
            .map_err(|e| e.with_columns(&self.description.get().layout))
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
        Portal,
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

//! Pull-driven CopyData consumption. Python owns each delivered chunk; no total-result buffer exists.
use pyo3::prelude::*;
use tokio::sync::{mpsc, watch};

use super::{Direction, start, synchronize};
use crate::failure::Failure;
use crate::literal::LiteralChecks;
use crate::pull::{DRAIN, Read, Source};
use crate::supervisor::{Next, Response, exchange, request};
use crate::wire::Wire;

/// Transport chunks need not be rows. Limit per-read memory, not the size of a row or result.
const CHUNK: usize = 64 * 1024;
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct CopyOutput(mpsc::Sender<Read<Vec<u8>>>);
#[pymethods]
impl CopyOutput {
    async fn read(&self) -> PyResult<Option<Vec<u8>>> {
        request(&self.0, Read::Next, true).await
    }
    async fn close(&self) -> PyResult<()> {
        request(&self.0, Read::Close, true).await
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
        Ok(CopyOutput(sender))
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

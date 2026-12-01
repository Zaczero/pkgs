//! Request-driven result readers keep exclusive wire ownership until completion or bounded cleanup.
use tokio::sync::{mpsc, watch};

use crate::failure::Failure;
use crate::supervisor::{Next, Response, exchange};
use crate::wire::Wire;

/// Byte budget for draining a continuous result on early close, not a cap on normal reads.
pub(crate) const DRAIN: u64 = 8 * 1024 * 1024;
pub(crate) enum Read<T> {
    Next(Response<Option<T>>),
    Close(Response<()>),
}
pub(crate) trait Source {
    type Item;
    async fn read(&mut self, wire: &mut Wire) -> Result<Option<Self::Item>, Failure>;
    async fn close(&mut self, wire: &mut Wire) -> Result<(), Failure>;
}
pub(crate) async fn serve<S: Source>(
    mut body: S,
    wire: &mut Wire,
    mut requests: mpsc::Receiver<Read<S::Item>>,
    stop: &mut watch::Receiver<bool>,
) -> Next {
    // A local conversion error has consumed a DataRow, not ReadyForQuery. Keep
    // exclusive wire ownership for the same bounded Close used on early exit.
    let mut failed_conversion = false;
    loop {
        let req =
            tokio::select! {biased; _=stop.changed()=>return Next::Cancel, r=requests.recv()=>r};
        match req {
            Some(Read::Next(reply)) => {
                let mut terminal = false;
                let next = exchange(reply, stop, async {
                    if failed_conversion {
                        return Err((
                            Failure::Shape("result conversion failed; close the reader"),
                            true,
                        ));
                    }
                    let result = body.read(wire).await;
                    failed_conversion = result.as_ref().is_err_and(Failure::is_decoding);
                    terminal = !failed_conversion && !matches!(result, Ok(Some(_)));
                    result.map_err(|e| (e, true))
                })
                .await;
                if terminal || !matches!(next, Next::Ready) {
                    return next;
                }
            },
            Some(Read::Close(reply)) => {
                if reply.is_closed() {
                    return Next::Cancel;
                }
                return exchange(reply, stop, async {
                    body.close(wire).await.map_err(|e| (e, true))
                })
                .await;
            },
            None => return Next::Cancel,
        }
    }
}

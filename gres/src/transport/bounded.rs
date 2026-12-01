//! Limit I/O performed on a calling event loop without truncating an operation.
use std::cell::Cell;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::Transport;
pub(crate) const CALLER_BYTES: usize = 32 * 1024;
thread_local! {static REMAINING:Cell<Option<usize>>=const {Cell::new(None)};}
struct Restore(Option<usize>);
impl Drop for Restore {
    fn drop(&mut self) {
        REMAINING.set(self.0);
    }
}

/// Installed only on opted-in transports, below the existing BufStream. Count actual
/// I/O across polls of a request, including fragments that arrived in separate loop turns.
/// Yield before reading/writing a chunk that exceeds the remaining allowance. The outer
/// driver transfers the pending future; Tokio repolls it without the caller allowance.
pub(crate) struct Bounded(pub(crate) Box<dyn Transport>);
impl Bounded {
    fn fits(n: usize) -> bool {
        if REMAINING.get().is_some_and(|left| n > left) {
            REMAINING.set(Some(0));
            false
        } else {
            true
        }
    }
    fn account(n: usize) {
        if let Some(left) = REMAINING.get() {
            REMAINING.set(Some(left.wrapping_sub(n)));
        }
    }
}
impl AsyncRead for Bounded {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !Self::fits(buf.remaining()) {
            return Poll::Pending;
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.0).poll_read(cx, buf))?;
        Self::account(buf.filled().len().wrapping_sub(before));
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for Bounded {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        b: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !Self::fits(b.len()) {
            return Poll::Pending;
        }
        let n = ready!(Pin::new(&mut self.0).poll_write(cx, b))?;
        Self::account(n);
        Poll::Ready(Ok(n))
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        b: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if REMAINING.get().is_some()
            && !Self::fits(b.iter().fold(0_usize, |n, b| n.saturating_add(b.len())))
        {
            return Poll::Pending;
        }
        let n = ready!(Pin::new(&mut self.0).poll_write_vectored(cx, b))?;
        Self::account(n);
        Poll::Ready(Ok(n))
    }
    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

pub(crate) fn with_allowance<T>(budget: &mut usize, work: impl FnOnce() -> T) -> T {
    let _restore = Restore(REMAINING.replace(Some(*budget)));
    let value = work();
    *budget = REMAINING.get().expect("caller allowance");
    value
}

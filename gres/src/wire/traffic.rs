//! Optional physical-session traffic accounting below buffering and above TLS.
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::metrics::{Counters, Event};
use crate::transport::Transport;
#[cfg(unix)]
use crate::transport::direct::DirectHandle;

/// Only metered sockets acquire an extra dispatch layer. No credentials or payloads are retained.
pub(super) fn measure(socket: Box<dyn Transport>, counters: &Arc<Counters>) -> Box<dyn Transport> {
    Box::new(Metered {
        socket,
        counters: Arc::clone(counters),
    })
}
struct Metered {
    socket: Box<dyn Transport>,
    counters: Arc<Counters>,
}
impl AsyncRead for Metered {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = dst.filled().len();
        ready!(Pin::new(&mut self.socket).poll_read(cx, dst))?;
        self.counters.add(
            Event::Received,
            dst.filled().len().wrapping_sub(before) as u64,
        );
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for Metered {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.socket).poll_write(cx, src))?;
        self.counters.add(Event::Sent, n as u64);
        Poll::Ready(Ok(n))
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.socket).poll_write_vectored(cx, src))?;
        self.counters.add(Event::Sent, n as u64);
        Poll::Ready(Ok(n))
    }
    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

impl Transport for Metered {
    #[cfg(unix)]
    fn into_direct(self: Box<Self>) -> io::Result<(Box<dyn Transport>, DirectHandle)> {
        let Self { socket, counters } = *self;
        let (direct, handle) = socket.into_direct()?;
        Ok((Box::new(Self { socket: direct, counters }), handle))
    }
}

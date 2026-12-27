//! Budget and observe socket writes below buffering. HTTP/1 owns a lazy stall timer;
//! HTTP/2 consumes the progress bit in its existing connection deadline loop.
use std::fs::File;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::AsyncWrite;
use tokio::time::{Instant, Sleep, sleep};

use crate::sendfile::WriteTarget;

// Tokio budgets readiness operations, not bytes. A single nonblocking
// sendfile or writev can otherwise occupy a runtime thread for a whole file.
const WRITE_QUANTUM: usize = 4 * 1024 * 1024;

pub(crate) struct Output<W> {
    pub(crate) inner: W,
    pub(crate) timeout: Option<Duration>,
    timer: Option<Pin<Box<Sleep>>>,
    progressed: bool,
    queued: Option<i32>,
    remaining: usize,
    yielded: bool,
    turn: Option<Pin<Box<dyn Future<Output = ()> + Send + Sync>>>,
}
impl<W: WriteTarget> Output<W> {
    pub(crate) const fn new(inner: W) -> Self {
        Self {
            inner,
            timeout: None,
            timer: None,
            progressed: false,
            queued: None,
            remaining: WRITE_QUANTUM,
            yielded: false,
            turn: None,
        }
    }
    pub(crate) fn take_yield(&mut self) -> bool {
        std::mem::take(&mut self.yielded)
    }

    // Don't arm a stall timer or report socket progress for a scheduling turn.
    fn poll_budget(&mut self, cx: &mut Context<'_>) -> Poll<usize> {
        if self.remaining == 0 {
            // Defer to the reactor rather than immediately requeueing a hot
            // socket. Keep the future across polls, including select retries.
            self.yielded |= self.turn.is_none();
            let turn = self
                .turn
                .get_or_insert_with(|| Box::pin(tokio::task::yield_now()));
            std::task::ready!(turn.as_mut().poll(cx));
            self.turn = None;
            self.remaining = WRITE_QUANTUM;
        }
        Poll::Ready(self.remaining)
    }

    pub(crate) fn take_progress(&mut self) -> bool {
        self.inner
            .socket_progress()
            .unwrap_or_else(|| std::mem::take(&mut self.progressed))
    }
    // Every accepted socket write invalidates the baseline. Between samples
    // nothing was added, so a smaller queue proves forward progress.
    pub(crate) const fn reset_queue(&mut self) {
        self.queued = None;
    }

    // Delay the baseline sample so short waits never make a syscall. A full
    // send buffer can drain for minutes before the next writable notification.
    pub(crate) fn next_check(&self, timeout: Duration) -> Duration {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if self.queued.is_none() && self.inner.socket_fd().is_some() {
            return timeout
                .checked_div(8)
                .expect("fixed nonzero divisor")
                .min(Duration::from_secs(1));
        }
        timeout
    }
    pub(crate) fn queue_drained(&mut self) -> bool {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(fd) = self.inner.socket_fd() {
            // A failed probe must not keep the connection alive.
            let Some(now) = queued_bytes(fd) else {
                self.queued = Some(0);
                return false;
            };
            return self.queued.replace(now).is_some_and(|then| now < then);
        }
        false
    }
    fn observe<T>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        let Some(timeout) = self.timeout else {
            return result;
        };
        if result.is_ready() || self.take_progress() {
            self.timer = None;
            self.reset_queue();
        }
        if result.is_pending() {
            let check = self.next_check(timeout);
            let timer = self.timer.get_or_insert_with(|| Box::pin(sleep(check)));
            if timer.as_mut().poll(cx).is_ready() {
                let deadline = timer.deadline();
                let drained = self.queue_drained();
                let next = if check < timeout {
                    deadline.checked_add(timeout.saturating_sub(check))
                } else if drained {
                    Instant::now().checked_add(timeout)
                } else {
                    None
                };
                if let Some(next) = next {
                    let mut timer = self.timer.as_mut().expect("armed timer").as_mut();
                    timer.as_mut().reset(next);
                    if timer.poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                }
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "HTTP/1 response write stalled",
                )));
            }
        }
        result
    }
    fn written(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if let Poll::Ready(Ok(n)) = result {
            self.progressed |= n != 0;
            self.remaining = self
                .remaining
                .checked_sub(n)
                .expect("write fits offered bytes");
        }
        self.observe(cx, result)
    }
}
impl<W: WriteTarget> AsyncWrite for Output<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let limit = std::task::ready!(self.poll_budget(cx));
        let buf = buf.get(..limit).unwrap_or(buf);
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.written(cx, result)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut limit = std::task::ready!(self.poll_budget(cx));
        // Keep complete leading slices together. If the first nonempty
        // slice alone exceeds the budget, write only its prefix.
        let mut bufs = bufs;
        for (index, buf) in bufs.iter().enumerate() {
            let Some(left) = limit.checked_sub(buf.len()) else {
                if limit == self.remaining {
                    return self.poll_write(cx, buf);
                }
                bufs = bufs.split_at(index).0;
                break;
            };
            limit = left;
        }
        let result = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.written(cx, result)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_flush(cx);
        self.observe(cx, result)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_shutdown(cx);
        self.observe(cx, result)
    }
}
impl<W: WriteTarget> WriteTarget for Output<W> {
    const SUPPORTS_SENDFILE: bool = W::SUPPORTS_SENDFILE;
    fn poll_send_file(
        &mut self,
        file: &File,
        offset: &mut u64,
        len: usize,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        let len = len.min(std::task::ready!(self.poll_budget(cx)));
        let result = self.inner.poll_send_file(file, offset, len, cx);
        self.written(cx, result)
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn socket_fd(&self) -> Option<std::os::fd::RawFd> {
        self.inner.socket_fd()
    }
    fn socket_progress(&mut self) -> Option<bool> {
        Some(self.take_progress())
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn queued_bytes(fd: std::os::fd::RawFd) -> Option<i32> {
    let mut bytes = 0_i32;
    #[cfg(target_os = "linux")]
    // SAFETY: TIOCOUTQ writes one int to this live, aligned local.
    let status = unsafe { libc::ioctl(fd, libc::TIOCOUTQ, &raw mut bytes) };
    #[cfg(target_os = "macos")]
    let status = {
        let mut len = libc::socklen_t::try_from(size_of_val(&bytes)).ok()?;
        // SAFETY: SO_NWRITE returns an int. Both output pointers stay valid
        // for the call, and len is the exact size of the destination.
        unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_NWRITE,
                (&raw mut bytes).cast(),
                &raw mut len,
            )
        }
    };
    (status == 0 && bytes >= 0).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::task::Poll;

    use tokio::io::{AsyncWriteExt as _, BufWriter, Sink, sink};

    use super::{Output, WriteTarget};

    impl WriteTarget for Sink {
        const SUPPORTS_SENDFILE: bool = true;

        fn poll_send_file(
            &mut self,
            _file: &std::fs::File,
            offset: &mut u64,
            len: usize,
            _cx: &mut std::task::Context<'_>,
        ) -> Poll<std::io::Result<usize>> {
            *offset = offset.checked_add(len as u64).unwrap();
            Poll::Ready(Ok(len))
        }
    }

    #[tokio::test]
    async fn writable_file_transfer_returns_to_the_scheduler_before_completion() {
        let mut writer = BufWriter::new(Output::new(sink()));
        let mut file = tempfile::tempfile().unwrap();
        let mut offset = 123;
        let len = 16 << 20;
        {
            let mut transfer =
                std::pin::pin!(Output::send_file(&mut writer, &mut file, &mut offset, len));
            let pending = poll_fn(|cx| Poll::Ready(transfer.as_mut().poll(cx).is_pending())).await;
            assert!(pending);
            transfer.await.unwrap();
        }
        writer.flush().await.unwrap();
        assert_eq!(offset, 123 + len as u64);
    }

    #[tokio::test]
    async fn vectored_and_scalar_writes_share_one_turn() {
        use std::io::IoSlice;

        let mut writer = Output::new(sink());
        let bytes = vec![0; super::WRITE_QUANTUM];
        writer.write_all(b"head").await.unwrap();
        let slices = [IoSlice::new(&[]), IoSlice::new(&bytes)];
        assert_eq!(
            writer.write_vectored(&slices).await.unwrap(),
            bytes.len() - 4
        );
        let mut write = std::pin::pin!(writer.write_all(&bytes));
        assert!(poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx).is_pending())).await);
        write.await.unwrap();
    }
}

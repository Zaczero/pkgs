use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::error::Elapsed;
use tokio::time::{Instant, timeout, timeout_at};

#[cfg(test)]
pub(crate) fn instant_without_one_second_of_headroom(base: Instant) -> Instant {
    let mut fits = 0_u64;
    let mut overflows = u64::MAX;
    while fits.abs_diff(overflows) > 1 {
        let candidate = fits.midpoint(overflows);
        if base.checked_add(Duration::from_secs(candidate)).is_some() {
            fits = candidate;
        } else {
            overflows = candidate;
        }
    }
    base.checked_add(Duration::from_secs(fits))
        .expect("last whole-second instant fits")
}

const CLOSE_LINGER: Duration = Duration::from_secs(1);
const CLOSE_DISCARD_LIMIT: usize = 256 * 1024;

/// A protocol's closing handshake and the final TCP drain spend one budget.
pub(crate) struct CloseBudget {
    pub(crate) deadline: Instant,
    pub(crate) remaining: usize,
}

impl CloseBudget {
    pub(crate) fn new(grace: Duration) -> Self {
        Self {
            deadline: Instant::now()
                .checked_add(CLOSE_LINGER.min(grace))
                .expect("a linger of at most CLOSE_LINGER fits the monotonic clock"),
            remaining: CLOSE_DISCARD_LIMIT,
        }
    }
}

/// Flush final protocol output and half-close before discarding bytes still
/// arriving from the peer (RFC 9112 §9.6). An immediate drop with unread
/// bytes can reset TCP and truncate the final response. The caller retains
/// the connection's admission slot and any earlier server drain deadline.
/// `shutdown_write` must also send TLS close_notify on encrypted connections.
pub(crate) async fn linger_close<R, E>(
    reader: &mut R,
    shutdown_write: impl Future<Output = Result<(), E>>,
    budget: CloseBudget,
) -> Result<(), E>
where
    R: AsyncRead + Unpin,
    E: From<io::Error>,
{
    timeout_at(budget.deadline, shutdown_write)
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "connection closing output stalled")
        })??;
    // Discard only bytes still upstream of the protocol reader. Any bytes
    // it already buffered are out of the kernel and no longer need draining.
    // Reaching the deadline ends the drain the same way the peer's FIN does.
    timeout_at(
        budget.deadline,
        Box::pin(discard_closing_input(reader, budget.remaining)),
    )
    .await
    .unwrap_or_default();
    Ok(())
}

async fn discard_closing_input<R: AsyncRead + Unpin>(reader: &mut R, remaining: usize) {
    let mut buffer = [0; 4096];
    let mut reader = reader.take(remaining as u64);
    while let Ok(1..) = reader.read(&mut buffer).await {}
}

pub(crate) enum TryPush<T> {
    Sent,
    Full(T),
    Closed(T),
}

/// Bound a future, or leave it unbounded when no limit is configured.
///
/// Every timeout option spells "no limit" as zero, which reaches here as
/// `None`. Handing `Duration::ZERO` to `timeout` instead would expire on the
/// first poll and fail everything it was meant to protect.
pub(crate) async fn with_optional_timeout<F>(
    limit: Option<Duration>,
    future: F,
) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    match limit {
        Some(limit) => timeout(limit, future).await,
        None => Ok(future.await),
    }
}

pub(crate) fn try_push<T>(tx: &mpsc::Sender<T>, value: T) -> TryPush<T> {
    match tx.try_send(value) {
        Ok(()) => TryPush::Sent,
        Err(TrySendError::Full(value)) => TryPush::Full(value),
        Err(TrySendError::Closed(value)) => TryPush::Closed(value),
    }
}

pub(crate) async fn send_if_open<T>(tx: &mpsc::Sender<T>, value: T) -> bool {
    match try_push(tx, value) {
        TryPush::Sent => true,
        TryPush::Full(value) => tx.send(value).await.is_ok(),
        TryPush::Closed(_) => false,
    }
}

pub(crate) async fn send_best_effort<T>(tx: &mpsc::Sender<T>, value: T) {
    match try_push(tx, value) {
        TryPush::Sent | TryPush::Closed(_) => {},
        TryPush::Full(value) => {
            drop(tx.send(value).await);
        },
    }
}

/// No timer or clock access for an immediately ready operation. A pending
/// write retains its cursor; after expiry the caller must discard the connection.
pub(crate) async fn write_with_idle_limit<T>(
    idle: Option<Duration>,
    write: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    let Some(limit) = idle else {
        return write.await;
    };
    let mut write = pin!(write);
    if let Poll::Ready(result) = poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await {
        return result;
    }
    timeout(limit, write)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "transport output stalled"))?
}

/// Drive nonempty slices to completion. Only a positive write renews the
/// idle budget. Callers own framing, batching and buffered-writer flushing.
pub(crate) async fn write_all_vectored<W>(
    writer: &mut W,
    slices: &mut [IoSlice<'_>],
    idle: Option<Duration>,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut bufs = slices;
    IoSlice::advance_slices(&mut bufs, 0);
    while !bufs.is_empty() {
        let written = write_with_idle_limit(idle, writer.write_vectored(bufs)).await?;
        if written == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero));
        }
        IoSlice::advance_slices(&mut bufs, written);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod write_all_vectored_tests {
    use std::io::{self, IoSlice};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use tokio::io::AsyncWrite;

    use super::write_all_vectored;

    #[derive(Default)]
    pub(crate) struct ThrottledWriter {
        pub(crate) bytes: Vec<u8>,
        max_per_call: usize,
        pub(crate) vectored_calls: usize,
        scalar_calls: usize,
    }

    impl ThrottledWriter {
        pub(crate) fn new(max_per_call: usize) -> Self {
            Self {
                max_per_call,
                ..Self::default()
            }
        }
    }

    impl AsyncWrite for ThrottledWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let take = buf.len().min(self.max_per_call);
            self.bytes.extend_from_slice(&buf[..take]);
            self.scalar_calls = self
                .scalar_calls
                .checked_add(1)
                .expect("fixture call count fits usize");
            Poll::Ready(Ok(take))
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let mut remaining = self.max_per_call;
            let mut written = 0_usize;
            for buf in bufs {
                let take = remaining.min(buf.len());
                self.bytes.extend_from_slice(&buf[..take]);
                written = written
                    .checked_add(take)
                    .expect("fixture write stays within its budget");
                remaining = remaining
                    .checked_sub(take)
                    .expect("fixture write stays within its budget");
                if remaining == 0 {
                    break;
                }
            }
            self.vectored_calls = self
                .vectored_calls
                .checked_add(1)
                .expect("fixture call count fits usize");
            Poll::Ready(Ok(written))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn partial_progress_crosses_slice_boundaries() {
        let a = b"abcd";
        let b = b"efgh";
        let mut slices = [
            IoSlice::new(b""),
            IoSlice::new(a),
            IoSlice::new(b""),
            IoSlice::new(b),
            IoSlice::new(b""),
        ];
        let mut writer = ThrottledWriter::new(3);
        write_all_vectored(&mut writer, &mut slices, None)
            .await
            .expect("throttled writer eventually completes");
        assert_eq!(writer.bytes, b"abcdefgh");
        assert!(writer.vectored_calls > 1);
    }

    #[tokio::test]
    async fn all_empty_slices_succeed_without_write_zero() {
        let mut slices = [IoSlice::new(b""), IoSlice::new(b"")];
        let mut writer = ThrottledWriter::new(0);
        write_all_vectored(&mut writer, &mut slices, None)
            .await
            .expect("empty vectors must not call write_vectored");
        assert_eq!((writer.scalar_calls, writer.vectored_calls), (0, 0));
    }

    #[tokio::test]
    async fn zero_progress_with_remaining_bytes_is_write_zero() {
        let mut slices = [IoSlice::new(b"x")];
        let err = write_all_vectored(&mut ThrottledWriter::new(0), &mut slices, None)
            .await
            .expect_err("zero progress must fail");
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }
}

#[cfg(test)]
mod send_best_effort_tests {
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    use tokio::sync::mpsc;

    use super::send_best_effort;

    fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    #[tokio::test]
    async fn send_best_effort_ignores_close_after_backpressure() {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(0).expect("channel has one available slot");
        let mut send = std::pin::pin!(send_best_effort(&tx, 1));
        assert!(
            poll_once(send.as_mut()).is_pending(),
            "the queued item must force the best-effort send to wait"
        );

        drop(rx);
        assert!(matches!(poll_once(send.as_mut()), Poll::Ready(()),));
    }
}

//! Caller-thread `poll(2)` executor for detached `DirectTransport` sockets.
use std::io;
use std::os::fd::{BorrowedFd, RawFd};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use rustix::event::{PollFd, PollFlags, Timespec};
use rustix::io::Errno;
use tokio::runtime::Runtime;

use super::{MAIN_SIGNAL_SLICE, SendUngil, WaitError, is_main_thread};
use crate::failure::Failure;
use crate::metrics::{Counters, Event};
use crate::session::Canceller;
use crate::transaction::TransactionControl;
use crate::transport::direct::{DirectHandle, WANT_READ, WANT_WRITE};

/// Failure to complete a direct-transport wait on the caller thread.
#[derive(Debug)]
pub(crate) enum DirectWaitError {
    TimedOut,
    Retired,
    NoInterest,
    Py(PyErr),
}

/// Result of running a recoverable or control exchange on a direct session.
pub(crate) struct DirectOutcome<T> {
    /// `Ok(output)` if the exchange finished normally before timeout/interruption;
    /// `Err(wait_err)` if interrupted by timeout, signal, retirement, or missing interest.
    pub(crate) result: Result<T, DirectWaitError>,
    /// Whether the physical session must be retired after this call.
    pub(crate) retire: bool,
}

/// Session-scoped recovery parameters for an interrupted direct exchange.
#[derive(Clone, Copy)]
pub(crate) struct DirectRecovery<'a> {
    pub(crate) rt: &'a Runtime,
    pub(crate) cancel: &'a Arc<Canceller>,
    pub(crate) counters: Option<&'a Arc<Counters>>,
    pub(crate) cleanup: Duration,
}

/// Control-command receipt parameters for `COMMIT`/`ROLLBACK` direct exchanges.
#[derive(Clone, Copy)]
pub(crate) struct DirectControl<'a> {
    pub(crate) receipt: &'a TransactionControl,
    pub(crate) counters: Option<&'a Arc<Counters>>,
    pub(crate) cleanup: Duration,
}

fn interest_to_poll_flags(bits: u8) -> PollFlags {
    let mut flags = PollFlags::empty();
    if bits & WANT_READ != 0 {
        flags |= PollFlags::IN;
    }
    if bits & WANT_WRITE != 0 {
        flags |= PollFlags::OUT;
    }
    flags
}

const fn duration_to_timespec(duration: Duration) -> Timespec {
    Timespec {
        tv_sec: duration.as_secs().cast_signed(),
        tv_nsec: duration.subsec_nanos() as i64,
    }
}

/// Poll a future driving a `DirectTransport` directly on the calling thread via `poll(2)`,
/// releasing Python attachment only when the socket would block.
///
/// Uses `Waker::noop()` (zero allocations, zero atomics).
/// - `timeout == Some(Duration::ZERO)` returns `Err(DirectWaitError::TimedOut)` immediately
///   after one non-blocking poll if still pending.
/// - Worker threads sleep for the full remaining deadline (or indefinitely when `None`).
/// - The Python main thread caps each `poll(2)` slice at `MAIN_SIGNAL_SLICE` and breaks out
///   immediately on `EINTR` to run `py.check_signals()`.
pub(crate) fn poll_blocking<F>(
    py: Python<'_>,
    handle: &DirectHandle,
    retired: &AtomicBool,
    mut fut: Pin<&mut F>,
    timeout: Option<Duration>,
) -> Result<F::Output, DirectWaitError>
where
    F: Future + Send,
    F::Output: Send,
{
    if retired.load(Ordering::Acquire) {
        return Err(DirectWaitError::Retired);
    }

    let main = is_main_thread(py);
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    let zero_timeout = timeout.is_some_and(|d| d.is_zero());
    let mut first_poll = true;

    loop {
        enum Slice<T> {
            Ready(T),
            TimedOut,
            Retired,
            NoInterest,
            CheckSignals,
        }

        let fut_ref = SendUngil(fut.as_mut());
        let handle_ref = SendUngil(handle);
        let retired_ref = SendUngil(retired);
        let outcome = py.detach(move || -> SendUngil<Slice<F::Output>> {
            let mut fut_box = fut_ref;
            let handle_box = handle_ref;
            let retired_box = retired_ref;
            let mut cx = Context::from_waker(Waker::noop());

            if first_poll {
                handle_box.0.clear_interest();
                if let Poll::Ready(out) = fut_box.0.as_mut().poll(&mut cx) {
                    return SendUngil(Slice::Ready(out));
                }
                if zero_timeout {
                    return SendUngil(Slice::TimedOut);
                }
                if handle_box.0.interest() == 0 {
                    return SendUngil(Slice::NoInterest);
                }
            }

            loop {
                if retired_box.0.load(Ordering::Acquire) {
                    return SendUngil(Slice::Retired);
                }
                let bits = handle_box.0.interest();
                if bits == 0 {
                    return SendUngil(Slice::NoInterest);
                }
                let remaining = match deadline {
                    Some(end) => {
                        let now = Instant::now();
                        if now >= end {
                            return SendUngil(Slice::TimedOut);
                        }
                        Some(end.saturating_duration_since(now))
                    },
                    None => None,
                };
                let wait = if main {
                    Some(remaining.map_or(MAIN_SIGNAL_SLICE, |r| r.min(MAIN_SIGNAL_SLICE)))
                } else {
                    remaining
                };
                let ts = wait.map(duration_to_timespec);
                let poll_events = interest_to_poll_flags(bits);
                // SAFETY: `DirectHandle` soundness invariant guarantees the owning socket
                // inside `Wire` remains alive while the caller holds the `DirectSession` mutex.
                let borrowed_fd = unsafe { BorrowedFd::borrow_raw(handle_box.0.raw_fd()) };
                let mut pfds = [PollFd::from_borrowed_fd(borrowed_fd, poll_events)];
                match rustix::event::poll(&mut pfds, ts.as_ref()) {
                    Err(Errno::INTR) => {
                        if main {
                            return SendUngil(Slice::CheckSignals);
                        }
                        continue;
                    },
                    Err(_) => return SendUngil(Slice::Retired),
                    Ok(0) => {
                        if let Some(end) = deadline
                            && Instant::now() >= end
                        {
                            return SendUngil(Slice::TimedOut);
                        }
                        if main {
                            return SendUngil(Slice::CheckSignals);
                        }
                        continue;
                    },
                    Ok(_) => {},
                }
                if retired_box.0.load(Ordering::Acquire) {
                    return SendUngil(Slice::Retired);
                }
                handle_box.0.clear_interest();
                if let Poll::Ready(out) = fut_box.0.as_mut().poll(&mut cx) {
                    return SendUngil(Slice::Ready(out));
                }
            }
        });
        first_poll = false;

        match outcome.0 {
            Slice::Ready(out) => return Ok(out),
            Slice::TimedOut => return Err(DirectWaitError::TimedOut),
            Slice::Retired => return Err(DirectWaitError::Retired),
            Slice::NoInterest => return Err(DirectWaitError::NoInterest),
            Slice::CheckSignals => {
                py.check_signals().map_err(DirectWaitError::Py)?;
                if retired.load(Ordering::Acquire) {
                    return Err(DirectWaitError::Retired);
                }
            },
        }
    }
}

/// Poll a future driving a `DirectTransport` from a context already detached from Python
/// (such as Arrow C Stream `get_next` or background pool reset).
pub(crate) fn poll_detached<F: Future>(
    handle: &DirectHandle,
    retired: &AtomicBool,
    mut fut: Pin<&mut F>,
    timeout: Option<Duration>,
) -> Result<F::Output, DirectWaitError> {
    if retired.load(Ordering::Acquire) {
        return Err(DirectWaitError::Retired);
    }

    let mut cx = Context::from_waker(Waker::noop());
    handle.clear_interest();
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
        return Ok(out);
    }
    if timeout.is_some_and(|d| d.is_zero()) {
        return Err(DirectWaitError::TimedOut);
    }

    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    loop {
        if retired.load(Ordering::Acquire) {
            return Err(DirectWaitError::Retired);
        }
        let bits = handle.interest();
        if bits == 0 {
            return Err(DirectWaitError::NoInterest);
        }
        let remaining = match deadline {
            Some(end) => {
                let now = Instant::now();
                if now >= end {
                    return Err(DirectWaitError::TimedOut);
                }
                Some(end.saturating_duration_since(now))
            },
            None => None,
        };
        let ts = remaining.map(duration_to_timespec);
        let poll_events = interest_to_poll_flags(bits);
        // SAFETY: `DirectHandle` soundness invariant guarantees the owning socket
        // inside `Wire` remains alive while the caller holds the `DirectSession` mutex.
        let borrowed_fd = unsafe { BorrowedFd::borrow_raw(handle.raw_fd()) };
        let mut pfds = [PollFd::from_borrowed_fd(borrowed_fd, poll_events)];
        match rustix::event::poll(&mut pfds, ts.as_ref()) {
            Err(Errno::INTR) => continue,
            Err(_) => return Err(DirectWaitError::Retired),
            Ok(0) => {
                if let Some(end) = deadline
                    && Instant::now() >= end
                {
                    return Err(DirectWaitError::TimedOut);
                }
                continue;
            },
            Ok(_) => {},
        }
        if retired.load(Ordering::Acquire) {
            return Err(DirectWaitError::Retired);
        }
        handle.clear_interest();
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return Ok(out);
        }
    }
}

/// Non-blocking readiness check on a single file descriptor (`IN | ERR | HUP`, timeout 0).
/// Used for `SyncPool` checkout liveness checks.
pub(crate) fn poll_fd_nonblocking(fd: RawFd) -> io::Result<PollFlags> {
    // SAFETY: caller guarantees `fd` remains an open file descriptor for the duration of this call.
    let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
    let mut pfds = [PollFd::from_borrowed_fd(
        borrowed,
        PollFlags::IN | PollFlags::ERR | PollFlags::HUP,
    )];
    let zero = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    loop {
        match rustix::event::poll(&mut pfds, Some(&zero)) {
            Ok(_) => return Ok(pfds[0].revents()),
            Err(Errno::INTR) => {},
            Err(err) => return Err(io::Error::from(err)),
        }
    }
}

/// Non-blocking batch readiness check across idle file descriptors (`IN | ERR | HUP`, timeout 0).
/// Returns `(index, revents)` for every descriptor with non-empty `revents`.
pub(crate) fn poll_idle_fds(fds: &[RawFd]) -> io::Result<Vec<(usize, PollFlags)>> {
    if fds.is_empty() {
        return Ok(Vec::new());
    }
    let flags = PollFlags::IN | PollFlags::ERR | PollFlags::HUP;
    let mut pfds: Vec<PollFd<'_>> = fds
        .iter()
        .map(|&fd| {
            // SAFETY: caller guarantees every fd in `fds` remains open for the duration of this call.
            let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
            PollFd::from_borrowed_fd(borrowed, flags)
        })
        .collect();
    let zero = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    loop {
        match rustix::event::poll(&mut pfds, Some(&zero)) {
            Ok(0) => return Ok(Vec::new()),
            Ok(_) => {
                return Ok(pfds
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, pfd)| {
                        let revents = pfd.revents();
                        (!revents.is_empty()).then_some((idx, revents))
                    })
                    .collect());
            },
            Err(Errno::INTR) => {},
            Err(err) => return Err(io::Error::from(err)),
        }
    }
}

fn record_cancel(counters: Option<&Arc<Counters>>, delivered: &Result<bool, Failure>) {
    if let Some(c) = counters {
        match delivered {
            Ok(false) => {},
            Ok(true) => c.add(Event::CancelDelivered, 1),
            Err(_) => c.add(Event::CancelError, 1),
        }
    }
}

/// Run a recoverable PostgreSQL exchange on a stack-pinned future.
///
/// On `TimedOut` or `Py(_)` (e.g. `KeyboardInterrupt`), sends an out-of-band `CancelRequest`
/// on `recovery.rt`, drains the still-pinned `fut` within `recovery.cleanup` (a second
/// `KeyboardInterrupt` cleanly aborts cleanup and retires), and joins the cancel task within
/// the remaining cleanup budget so the cancel-EOF guarantee holds before session reuse.
pub(crate) fn run_recoverable<T, F>(
    py: Python<'_>,
    handle: &DirectHandle,
    retired: &AtomicBool,
    mut fut: Pin<&mut F>,
    timeout: Option<Duration>,
    recovery: &DirectRecovery<'_>,
) -> DirectOutcome<Result<T, (Failure, bool)>>
where
    F: Future<Output = Result<T, (Failure, bool)>> + Send,
    T: Send,
{
    match poll_blocking(py, handle, retired, fut.as_mut(), timeout) {
        Ok(output) => {
            let retire = output.as_ref().is_err_and(|(e, _)| e.retires());
            DirectOutcome {
                result: Ok(output),
                retire,
            }
        },
        Err(wait_err @ (DirectWaitError::Retired | DirectWaitError::NoInterest)) => DirectOutcome {
            result: Err(wait_err),
            retire: true,
        },
        Err(wait_err @ (DirectWaitError::TimedOut | DirectWaitError::Py(_))) => {
            let cleanup_deadline = Instant::now().checked_add(recovery.cleanup);
            let cancel = Arc::clone(recovery.cancel);
            let mut cancel_task = recovery.rt.spawn(async move { cancel.send().await });

            let drained = poll_blocking(py, handle, retired, fut.as_mut(), Some(recovery.cleanup));
            let drain_ok = match &drained {
                Ok(Ok(_)) => true,
                Ok(Err((e, _))) => !e.retires(),
                Err(DirectWaitError::TimedOut) => {
                    if let Some(c) = recovery.counters {
                        c.add(Event::CancelTimeout, 1);
                    }
                    false
                },
                Err(
                    DirectWaitError::Retired | DirectWaitError::NoInterest | DirectWaitError::Py(_),
                ) => false,
            };
            if !drain_ok {
                cancel_task.abort();
                return DirectOutcome {
                    result: Err(wait_err),
                    retire: true,
                };
            }

            let remaining = cleanup_deadline.map_or(Duration::ZERO, |end| {
                end.saturating_duration_since(Instant::now())
            });
            // Dropping a Tokio JoinHandle detaches the task. Keep ownership so a
            // stalled cancel EOF wait can be aborted when cleanup ends.
            let retire = match super::poll_blocking(py, &mut cancel_task, Some(remaining)) {
                Ok(Ok(delivered)) => {
                    record_cancel(recovery.counters, &delivered);
                    delivered.is_err()
                },
                Ok(Err(_join_err)) => true,
                Err(WaitError::TimedOut) => {
                    cancel_task.abort();
                    if let Some(c) = recovery.counters {
                        c.add(Event::CancelTimeout, 1);
                    }
                    true
                },
                Err(WaitError::Py(_)) => {
                    cancel_task.abort();
                    true
                },
            };
            DirectOutcome {
                result: Err(wait_err),
                retire,
            }
        },
    }
}

/// An interrupted control retires the session without a CancelRequest. Only an
/// expired work deadline leaves time to collect a late receipt. A Python signal
/// interrupts either wait; do not start a new one or swallow it during cleanup.
pub(crate) fn run_control<F>(
    py: Python<'_>,
    handle: &DirectHandle,
    retired: &AtomicBool,
    mut fut: Pin<&mut F>,
    timeout: Option<Duration>,
    control: &DirectControl<'_>,
) -> DirectOutcome<Result<(), (Failure, bool)>>
where
    F: Future<Output = Result<(), (Failure, bool)>> + Send,
{
    let mut result = poll_blocking(py, handle, retired, fut.as_mut(), timeout);
    if matches!(result, Err(DirectWaitError::TimedOut))
        && control.receipt.awaiting_commit_or_release()
        && let Err(signal @ DirectWaitError::Py(_)) =
            poll_blocking(py, handle, retired, fut, Some(control.cleanup))
    {
        result = Err(signal);
    }
    let retire = result.as_ref().map_or(true, |output| {
        output.as_ref().is_err_and(|(e, _)| e.retires())
    });
    if let Some(c) = control.counters {
        control.receipt.report(c);
    }
    DirectOutcome { result, retire }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::os::fd::AsRawFd as _;
    use std::os::unix::net::UnixStream;
    use std::pin::pin;
    use std::thread;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::transport::direct::DirectTransport;

    #[test]
    fn poll_detached_times_out_and_respects_zero_timeout() {
        let (client, _server) = UnixStream::pair().expect("unix pair");
        let (mut transport, handle) = DirectTransport::from_unix(client).expect("from_unix");
        let retired = AtomicBool::new(false);

        let mut buf = [0_u8; 1];
        let fut = pin!(transport.read_exact(&mut buf));
        assert!(matches!(
            poll_detached(&handle, &retired, fut, Some(Duration::ZERO)),
            Err(DirectWaitError::TimedOut)
        ));

        let start = Instant::now();
        let fut = pin!(transport.read_exact(&mut buf));
        assert!(matches!(
            poll_detached(&handle, &retired, fut, Some(Duration::from_millis(25))),
            Err(DirectWaitError::TimedOut)
        ));
        assert!(start.elapsed() >= Duration::from_millis(20));
    }

    #[test]
    fn poll_detached_observes_retired_flag() {
        let (client, mut server) = UnixStream::pair().expect("unix pair");
        let (mut transport, handle) = DirectTransport::from_unix(client).expect("from_unix");
        let retired = Arc::new(AtomicBool::new(true));

        let mut buf = [0_u8; 1];
        let fut = pin!(transport.read_exact(&mut buf));
        assert!(matches!(
            poll_detached(&handle, &retired, fut, Some(Duration::from_secs(1))),
            Err(DirectWaitError::Retired)
        ));

        retired.store(false, Ordering::Release);
        let retired_bg = Arc::clone(&retired);
        let bg = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            retired_bg.store(true, Ordering::Release);
            let _written = server.write(b"x");
        });
        let fut = pin!(transport.read_exact(&mut buf));
        assert!(matches!(
            poll_detached(&handle, &retired, fut, Some(Duration::from_secs(2))),
            Err(DirectWaitError::Retired)
        ));
        bg.join().expect("bg thread joined");
    }

    #[test]
    fn poll_detached_returns_no_interest_for_non_transport_pending() {
        let (client, _server) = UnixStream::pair().expect("unix pair");
        let (_transport, handle) = DirectTransport::from_unix(client).expect("from_unix");
        let retired = AtomicBool::new(false);

        let fut = pin!(std::future::pending::<()>());
        assert!(matches!(
            poll_detached(&handle, &retired, fut, Some(Duration::from_secs(1))),
            Err(DirectWaitError::NoInterest)
        ));
    }

    #[test]
    fn poll_fd_nonblocking_and_poll_idle_fds_detect_quiet_data_and_eof() {
        let (c1, mut s1) = UnixStream::pair().expect("unix pair 1");
        let (c2, s2) = UnixStream::pair().expect("unix pair 2");
        let fds = [c1.as_raw_fd(), c2.as_raw_fd()];

        assert!(poll_fd_nonblocking(fds[0]).expect("poll quiet").is_empty());
        assert!(poll_idle_fds(&fds).expect("poll idle quiet").is_empty());
        assert!(poll_idle_fds(&[]).expect("poll idle empty").is_empty());

        s1.write_all(b"hi").expect("write to s1");
        let revents1 = poll_fd_nonblocking(fds[0]).expect("poll readable");
        assert!(revents1.contains(PollFlags::IN));
        let ready = poll_idle_fds(&fds).expect("poll idle readable");
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].0, 0);
        assert!(ready[0].1.contains(PollFlags::IN));

        drop(s2);
        let revents2 = poll_fd_nonblocking(fds[1]).expect("poll eof");
        assert!(!revents2.is_empty());
        let ready = poll_idle_fds(&fds).expect("poll idle both");
        assert_eq!(ready.len(), 2);
        assert_eq!(ready[0].0, 0);
        assert_eq!(ready[1].0, 1);
    }

    #[test]
    fn poll_blocking_with_python_completes_and_times_out() {
        Python::initialize();
        Python::attach(|py| {
            let (client, mut server) = UnixStream::pair().expect("unix pair");
            let (mut transport, handle) = DirectTransport::from_unix(client).expect("from_unix");
            let retired = AtomicBool::new(false);

            let bg = thread::spawn(move || {
                let mut req = [0_u8; 4];
                std::io::Read::read_exact(&mut server, &mut req).expect("server read");
                assert_eq!(&req, b"ping");
                thread::sleep(Duration::from_millis(10));
                server.write_all(b"pong").expect("server write");
            });

            let fut = pin!(async {
                transport.write_all(b"ping").await?;
                let mut resp = [0_u8; 4];
                transport.read_exact(&mut resp).await?;
                io::Result::Ok(resp)
            });
            let resp = poll_blocking(py, &handle, &retired, fut, Some(Duration::from_secs(2)))
                .expect("poll_blocking ok")
                .expect("io ok");
            assert_eq!(&resp, b"pong");
            bg.join().expect("server thread joined");
        });
    }

    #[test]
    fn timed_out_control_retires_and_only_drains_a_pending_commit() {
        use crate::transaction::Action;
        use crate::wire::{Observation, Wire};

        Python::initialize();
        Python::attach(|py| {
            for action in [Action::Commit, Action::Begin, Action::Rollback] {
                let (client, mut server) = UnixStream::pair().expect("unix pair");
                let (transport, handle) = DirectTransport::from_unix(client).expect("from_unix");
                let mut wire =
                    Wire::new(Box::new(transport), Some(Arc::new(Observation::new(false))));
                let retired = AtomicBool::new(false);
                let receipt = py
                    .get_type::<TransactionControl>()
                    .call0()
                    .expect("TransactionControl()")
                    .cast_into::<TransactionControl>()
                    .expect("cast TransactionControl");
                let control = DirectControl {
                    receipt: receipt.get(),
                    counters: None,
                    cleanup: Duration::from_secs(1),
                };
                let mut exchange = pin!(receipt.get().execute(&mut wire, action));
                let mut polls = 0;
                let outcome = {
                    let fut = pin!(std::future::poll_fn(|cx| {
                        polls += 1;
                        let state = exchange.as_mut().poll(cx);
                        if polls == 1 {
                            // No reply on the initial poll. A second poll can read the
                            // late COMMIT acknowledgement without a timing race.
                            assert!(state.is_pending());
                            server
                                .write_all(b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I")
                                .expect("server write");
                        }
                        state
                    }));
                    run_control(py, &handle, &retired, fut, Some(Duration::ZERO), &control)
                };
                assert!(matches!(outcome.result, Err(DirectWaitError::TimedOut)));
                assert!(outcome.retire);
                let result = receipt
                    .getattr("outcome")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap();
                if matches!(action, Action::Commit) {
                    assert_eq!(result.as_deref(), Some("committed"));
                } else {
                    assert_eq!(polls, 1);
                    assert_eq!(result, None);
                }
            }
        });
    }
}

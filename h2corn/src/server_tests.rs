use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::iter::repeat_with;
use std::os::fd::{AsRawFd as _, OwnedFd};
use std::os::unix::net::UnixListener;
use std::pin::Pin;
use std::process::Command;
use std::task::Poll;
use std::time::Duration;

use bytes::BytesMut;
use rustix::fs::{OFlags, fcntl_setfl};
use rustix::io::{FdFlags, fcntl_getfd};
use rustix::net::sockopt::{set_socket_recv_buffer_size, set_socket_send_buffer_size};
use rustix::pipe::pipe;
use tokio::io::{AsyncReadExt as _, AsyncWrite as _, AsyncWriteExt as _, duplex};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::{
    ListenerFd, OwnFdsError, PrefixedIo, adopt_all, adopt_listeners, close_invalid_h2_preface,
    format_failure, own_serve_fds,
};
use crate::async_util::write_all_vectored;
use crate::config::BindTarget;
use crate::error::{ErrorKind, H2CornError, ProxyError};
use crate::h2::frame::{BufferedConnectionReader, ErrorCode, encode_goaway_frame};

/// Pipe write ends to hand to the code under test, paired with their read ends.
///
/// Closure is observed on the *read* end (a pipe reports EOF once its last
/// writer is gone), not by probing the raw descriptor number: numbers are
/// recycled process-wide, so a sibling test thread opening a file between the
/// close and the check would make a descriptor-number oracle report failure.
fn owned_pipe_writes(count: usize) -> (Box<[ListenerFd]>, Vec<OwnedFd>) {
    let mut writes = Vec::with_capacity(count);
    let mut reads = Vec::with_capacity(count);
    for _ in 0..count {
        let (read, write) = pipe().expect("pipe creation succeeds");
        // Non-blocking, so a leaked writer fails the assertion instead of
        // hanging the suite.
        fcntl_setfl(&read, OFlags::NONBLOCK).expect("read end accepts O_NONBLOCK");
        reads.push(read);
        writes.push(write);
    }
    (writes.into_boxed_slice(), reads)
}

fn assert_closed(reads: &[OwnedFd]) {
    for read in reads {
        let mut buffer = [0_u8; 1];
        assert_eq!(
            rustix::io::read(read, &mut buffer),
            Ok(0),
            "the write end is still open, so the handle was not released"
        );
    }
}

fn binds(count: usize) -> Vec<BindTarget> {
    repeat_with(|| BindTarget::Tcp {
        host: Box::from("127.0.0.1"),
        port: 0,
    })
    .take(count)
    .collect()
}

fn assert_pipe_eof(read: &OwnedFd) {
    let mut byte = [0_u8; 1];
    loop {
        match rustix::io::read(read, &mut byte) {
            Ok(0) => return,
            Ok(_) => {},
            Err(error) => unreachable!("unexpected pipe read error: {error}"),
        }
    }
}

fn invalid_fd_outside_rlimit() -> Option<i64> {
    let mut limit = std::mem::MaybeUninit::uninit();
    // SAFETY: `limit` is a valid output pointer and the resource selector is
    // supported on Unix targets running this test module.
    let result = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, limit.as_mut_ptr()) };
    if result != 0 {
        return None;
    }
    // SAFETY: the preceding successful getrlimit initialized the rlimit value.
    let limit = unsafe { limit.assume_init() }.rlim_cur;
    if limit == libc::RLIM_INFINITY {
        return None;
    }
    i64::try_from(limit)
        .ok()
        .filter(|fd| *fd <= i64::from(i32::MAX))
}

#[test]
fn serve_fd_duplicates_are_independent_of_sources() {
    let (read, source) = pipe().expect("pipe creation succeeds");
    let (duplicates, _) = own_serve_fds(vec![i64::from(source.as_raw_fd())], None).unwrap();
    drop(duplicates);
    rustix::io::write(&source, b"source").expect("source remains usable");
    drop(source);
    assert_pipe_eof(&read);

    let (read, source) = pipe().expect("pipe creation succeeds");
    let (duplicates, _) = own_serve_fds(vec![i64::from(source.as_raw_fd())], None).unwrap();
    drop(source);
    rustix::io::write(&duplicates[0], b"duplicate").expect("duplicate remains usable");
    drop(duplicates);
    assert_pipe_eof(&read);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot query process resource limits")]
fn listener_duplication_failure_is_atomic_and_keeps_sources_open() {
    let Some(invalid_fd) = invalid_fd_outside_rlimit() else {
        eprintln!("skipping: RLIMIT_NOFILE is infinite or not representable as an fd");
        return;
    };
    let (read, source) = pipe().expect("pipe creation succeeds");
    let error = own_serve_fds(vec![i64::from(source.as_raw_fd()), invalid_fd], None)
        .expect_err("closed descriptor must fail duplication");
    assert!(matches!(error, OwnFdsError::Io(_)));
    rustix::io::write(&source, b"still open").expect("source remains open");
    drop(source);
    assert_pipe_eof(&read);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot query process resource limits")]
fn quiesce_duplication_failure_is_atomic_and_keeps_sources_open() {
    let Some(invalid_fd) = invalid_fd_outside_rlimit() else {
        eprintln!("skipping: RLIMIT_NOFILE is infinite or not representable as an fd");
        return;
    };
    let (read, source) = pipe().expect("pipe creation succeeds");
    let error = own_serve_fds(vec![i64::from(source.as_raw_fd())], Some(invalid_fd))
        .expect_err("closed quiesce descriptor must fail duplication");
    assert!(matches!(error, OwnFdsError::Io(_)));
    rustix::io::write(&source, b"still open").expect("source remains open");
    drop(source);
    assert_pipe_eof(&read);
}

#[test]
fn duplicated_descriptors_are_cloexec_without_changing_sources() {
    let (read, source) = pipe().expect("pipe creation succeeds");
    let source_flags = fcntl_getfd(&source).expect("source flags readable");
    let (duplicates, _) = own_serve_fds(vec![i64::from(source.as_raw_fd())], None).unwrap();
    let duplicate_flags = fcntl_getfd(&duplicates[0]).expect("duplicate flags readable");
    assert_eq!(source_flags, fcntl_getfd(&source).unwrap());
    assert!(duplicate_flags.contains(FdFlags::CLOEXEC));
    drop(duplicates);
    drop(source);
    assert_pipe_eof(&read);
}

#[test]
fn structural_collisions_fail_before_any_duplication() {
    let (read, source) = pipe().expect("pipe creation succeeds");
    let number = i64::from(source.as_raw_fd());
    assert!(matches!(
        own_serve_fds(vec![number], Some(number)),
        Err(OwnFdsError::Structural(_))
    ));
    rustix::io::write(&source, b"still open").expect("source remains open");
    drop(source);
    assert_pipe_eof(&read);
}

#[test]
fn count_mismatch_closes_every_unadopted_handle() {
    let (fds, raw) = owned_pipe_writes(2);
    let result = adopt_all(&binds(1), fds, |_, fd| Ok::<_, io::Error>(fd));
    drop(result.unwrap_err());
    assert_closed(&raw);
}

#[test]
fn mid_adoption_failure_closes_prior_current_and_remaining_handles() {
    let (fds, raw) = owned_pipe_writes(3);
    let mut index = 0;
    let result = adopt_all(&binds(3), fds, |_, fd| {
        let current = index;
        index += 1;
        if current == 1 {
            return Err(io::Error::other("injected adoption failure"));
        }
        Ok(fd)
    });
    drop(result.unwrap_err());
    assert_closed(&raw);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot bind Unix listeners")]
fn tls_adoption_rejects_unix_listeners_at_the_ownership_boundary() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("listener.sock");
    let listener = UnixListener::bind(&path).expect("temporary Unix listener binds");
    let fd: OwnedFd = listener.into();
    let binds = [BindTarget::Fd];

    let Err(error) = adopt_listeners(&binds, vec![fd].into_boxed_slice(), true) else {
        panic!("TLS must not adopt a Unix listener");
    };
    assert!(
        error
            .to_string()
            .contains("TLS is supported only on TCP listeners")
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn application_failures_keep_the_python_traceback() {
    pyo3::Python::initialize();
    pyo3::Python::attach(|py| {
        let err = py
            .run(
                pyo3::ffi::c_str!("def crash():\n    1 / 0\ncrash()"),
                None,
                None,
            )
            .expect_err("the Python application crashes");
        let message = format_failure(&H2CornError::from(err));

        assert!(
            message.starts_with("Traceback (most recent call last):"),
            "{message}"
        );
        assert!(message.contains("line 2, in crash"));
        assert!(message.contains("ZeroDivisionError: division by zero"));
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot spawn subprocesses")]
fn normal_connection_join_reports_panics_and_keeps_cancellation_silent() {
    const CHILD: &str = "H2CORN_CONNECTION_JOIN_CHILD";
    const TEST: &str =
        "server::tests::normal_connection_join_reports_panics_and_keeps_cancellation_silent";
    if std::env::var_os(CHILD).is_some() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("current-thread runtime builds")
            .block_on(async {
                let mut tasks = tokio::task::JoinSet::new();
                tasks.spawn(std::future::pending::<()>());
                tasks.abort_all();
                super::join_connection_task(&mut tasks, crate::config::LogFormat::Text).await;

                tasks.spawn(async {
                    panic!("injected connection task panic");
                });
                super::join_connection_task(&mut tasks, crate::config::LogFormat::Text).await;
            });
        return;
    }

    let output = Command::new(std::env::current_exe().expect("test executable path"))
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD, "1")
        .output()
        .expect("child test process starts");
    assert!(
        output.status.success(),
        "child failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(stderr.matches("connection task panicked:").count(), 1);
    assert!(stderr.contains("injected connection task panic"));
}

#[tokio::test]
async fn invalid_h2_preface_close_preserves_protocol_error_after_linger() {
    let mut reader = BufferedConnectionReader::new(&b"queued input"[..]);
    let (mut writer, mut peer) = duplex(64);
    let error = close_invalid_h2_preface(
        &mut reader,
        &mut writer,
        Duration::from_secs(1),
        ProxyError::InvalidHttp2Preface.into(),
    )
    .await;
    assert!(matches!(
        error.kind(),
        ErrorKind::Proxy(ProxyError::InvalidHttp2Preface)
    ));
    assert!(reader.into_parts().0.is_empty());

    let mut sent = Vec::new();
    timeout(Duration::from_secs(1), peer.read_to_end(&mut sent))
        .await
        .expect("cleanup half-closes the output")
        .expect("peer reads the closing frame");
    assert_eq!(sent, encode_goaway_frame(None, ErrorCode::PROTOCOL_ERROR));
}

#[tokio::test]
async fn invalid_h2_preface_close_reports_a_failed_goaway_write() {
    let input = b"queued input";
    let mut reader = BufferedConnectionReader::new(&input[..]);
    let (mut writer, peer) = duplex(64);
    drop(peer);
    let error = close_invalid_h2_preface(
        &mut reader,
        &mut writer,
        Duration::from_secs(1),
        ProxyError::InvalidHttp2Preface.into(),
    )
    .await;
    assert!(
        matches!(error.kind(), ErrorKind::Io(error) if error.kind() == io::ErrorKind::BrokenPipe)
    );
    assert_eq!(reader.into_parts().0, input);
}

#[tokio::test]
async fn invalid_h2_preface_close_leaves_other_errors_and_io_untouched() {
    let input = b"queued input";
    let mut reader = BufferedConnectionReader::new(&input[..]);
    let (mut writer, mut peer) = duplex(64);
    let error = close_invalid_h2_preface(
        &mut reader,
        &mut writer,
        Duration::from_secs(1),
        ProxyError::ClosedBeforeHttp2Preface.into(),
    )
    .await;
    assert!(matches!(
        error.kind(),
        ErrorKind::Proxy(ProxyError::ClosedBeforeHttp2Preface)
    ));
    assert_eq!(reader.into_parts().0, input);

    writer.write_all(b"test").await.unwrap();
    writer.shutdown().await.unwrap();
    let mut sent = Vec::new();
    peer.read_to_end(&mut sent).await.unwrap();
    assert_eq!(sent, b"test");
}

#[tokio::test]
#[cfg_attr(miri, ignore = "Miri does not support SO_RCVBUF socket configuration")]
async fn prefixed_io_forwards_vectored_tcp_write_progress_and_errors() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let writer_stream = TcpStream::connect(listener.local_addr().expect("listener has an address"))
        .await
        .expect("loopback connection opens");
    let (mut peer, _) = listener
        .accept()
        .await
        .expect("loopback connection is accepted");
    // Keep the writer small enough to stall, but give the reader room to
    // drain the remaining vector without repeated tiny TCP window updates.
    set_socket_recv_buffer_size(&peer, 32 * 1024).expect("peer accepts its receive buffer");
    set_socket_send_buffer_size(&writer_stream, 4_096).expect("socket accepts a small send buffer");
    let mut writer = PrefixedIo::new(writer_stream, BytesMut::new());
    assert!(writer.is_write_vectored());

    let first = vec![b'a'];
    let second = vec![b'b'; 128 * 1024];
    let total = first.len() + second.len();
    let mut slices = [IoSlice::new(&first), IoSlice::new(&second)];
    let mut remaining_slices = slices.as_mut_slice();
    let written = writer
        .write_vectored(remaining_slices)
        .await
        .expect("first vectored write succeeds");
    assert!(written > 0);
    assert!(
        written < total,
        "the small socket buffer must limit this write"
    );
    assert!(
        written > first.len(),
        "one vectored write must cross into the second slice"
    );
    let mut total_written = written;
    IoSlice::advance_slices(&mut remaining_slices, written);

    while total_written < total {
        match poll_fn(|cx| {
            Poll::Ready(Pin::new(&mut writer).poll_write_vectored(cx, remaining_slices))
        })
        .await
        {
            Poll::Pending => break,
            Poll::Ready(Ok(written)) => {
                assert_ne!(written, 0, "a nonempty vector must make progress");
                total_written += written;
                IoSlice::advance_slices(&mut remaining_slices, written);
            },
            Poll::Ready(Err(error)) => panic!("vectored write failed: {error}"),
        }
    }
    assert!(
        total_written < total,
        "the peer must stop TCP write progress"
    );

    let (resume_reader, wait_for_resume) = oneshot::channel();
    let reader = tokio::spawn(async move {
        wait_for_resume
            .await
            .expect("writer reaches its pending state");
        let mut received = vec![0; total];
        tokio::time::timeout(Duration::from_secs(5), peer.read_exact(&mut received))
            .await
            .expect("vectored output resumes")
            .expect("peer receives the complete vector");
        received
    });
    resume_reader.send(()).expect("reader is waiting");
    tokio::time::timeout(
        Duration::from_secs(5),
        write_all_vectored(&mut writer, remaining_slices, None),
    )
    .await
    .expect("writer resumes after peer reads")
    .expect("remaining vector is written");
    writer.shutdown().await.expect("write half shuts down");

    let error = writer
        .write_vectored(&[IoSlice::new(b"after shutdown")])
        .await
        .expect_err("writes after shutdown return the transport error");
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);

    let received = reader.await.expect("reader task completes");
    assert_eq!(received, [first, second].concat());
}

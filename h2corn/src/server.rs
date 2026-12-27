#[cfg(all(test, unix))]
#[path = "server_tests.rs"]
mod tests;

#[cfg(all(test, windows))]
mod tests {
    use super::{OwnFdsError, own_serve_fds};

    #[test]
    fn negative_socket_handle_is_structural() {
        assert!(matches!(
            own_serve_fds(vec![-1], None),
            Err(OwnFdsError::Structural(_))
        ));
    }

    #[cfg(target_pointer_width = "32")]
    #[test]
    fn socket_handle_above_platform_range_is_structural() {
        assert!(matches!(
            own_serve_fds(vec![i64::from(u32::MAX) + 1], None),
            Err(OwnFdsError::Structural(_))
        ));
    }
}

use std::collections::HashSet;
use std::future::{pending, poll_fn};
use std::io::{self, IoSlice};
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::num::NonZeroU16;
std::cfg_select! {
    unix => {
        use std::os::fd::{FromRawFd as _, OwnedFd};
        use std::os::unix::net::UnixListener as StdUnixListener;
    },
    windows => {
        use std::os::windows::io::{FromRawSocket, OwnedSocket, RawSocket};
    },
}
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf as _, BytesMut};
use pyo3::prelude::*;
#[cfg(target_os = "linux")]
use rustix::net::sockopt::set_tcp_quickack;
#[cfg(unix)]
use rustix::net::{AddressFamily, getsockname};
#[cfg(unix)]
use tokio::io::AsyncReadExt as _;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, ReadBuf, ReadHalf, WriteHalf, split};
use tokio::net::{TcpListener, TcpStream};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream, unix::pipe::Receiver as QuiesceReceiver};
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

use crate::async_util::{CloseBudget, linger_close, with_optional_timeout};
use crate::config::{BindTarget, ServerConfig};
use crate::error::{
    ErrorKind, FailureDomain, H2CornError, H2Error, Http1Error, ProxyError, unexpected_join_error,
};
use crate::h2::frame::{self, BufferedConnectionReader, ErrorCode};
use crate::proxy_protocol::{
    ConnectionInfo, ConnectionPeer, ConnectionStart, DetectedProtocol, ProxyInfo,
    ProxyProtocolMode, ServerAddr, ServerEndpoint, TrustedPeer, read_h2_preface,
    read_preamble_protocol, read_proxy_v1, read_proxy_v2,
};
use crate::pyloop::{LoopAction, Shard, call_on_loop};
use crate::runtime::{
    AppRuntimeHandle, ConnectionContext, ConnectionShared, ShutdownKind, ShutdownState,
};
use crate::sendfile::WriteTarget;
use crate::tls::{ConnectionSecurity, TlsSessionInfo};
use crate::{h1, h2, log, tls};

std::cfg_select! {
    unix => {
        pub(crate) type ListenerFd = OwnedFd;
    },
    windows => {
        pub(crate) type ListenerFd = OwnedSocket;
    },
}
std::cfg_select! {
    unix => {
        pub(crate) type QuiesceFd = OwnedFd;
    },
    _ => {
        pub(crate) struct QuiesceFd;
        type QuiesceReceiver = QuiesceFd;
    },
}
struct TlsWriteHalf {
    // The write half keeps the unsplit TLS transport alive.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fd: std::os::fd::RawFd,
    writer: WriteHalf<TlsStream<PrefixedIo>>,
    progress: Arc<AtomicBool>,
}
impl AsyncWrite for TlsWriteHalf {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.writer).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}
type TlsReadHalf = ReadHalf<TlsStream<PrefixedIo>>;
type NegotiatedTlsConnection = (
    Option<ProxyInfo>,
    DetectedProtocol,
    BufferedConnectionReader<TlsReadHalf>,
    TlsWriteHalf,
    TlsSessionInfo,
);

struct PrefixedIo {
    stream: TcpStream,
    prefix: Option<BytesMut>,
    progress: Arc<AtomicBool>,
}

struct ConnectionArgs {
    app: AppRuntimeHandle,
    config: Arc<ServerConfig>,
    actual_peer: ConnectionPeer,
    actual_server: Option<ServerEndpoint>,
    shutdown: watch::Receiver<ShutdownState>,
}

impl PrefixedIo {
    fn new(stream: TcpStream, prefix: BytesMut) -> Self {
        let prefix = (!prefix.is_empty()).then_some(prefix);
        Self {
            stream,
            prefix,
            progress: Arc::default(),
        }
    }
}

impl AsyncRead for PrefixedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Some(prefix) = self.prefix.as_mut() {
            let len = buf.remaining().min(prefix.len());
            buf.put_slice(prefix.get(..len).expect("length is bounded by the prefix"));
            prefix.advance(len);
            if prefix.is_empty() {
                self.prefix = None;
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for PrefixedIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        if matches!(result,Poll::Ready(Ok(n)) if n>0) {
            self.progress.store(true, Ordering::Relaxed);
        }
        result
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        if matches!(result,Poll::Ready(Ok(n)) if n>0) {
            self.progress.store(true, Ordering::Relaxed);
        }
        result
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

impl WriteTarget for TlsWriteHalf {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn socket_fd(&self) -> Option<std::os::fd::RawFd> {
        Some(self.fd)
    }
    fn socket_progress(&mut self) -> Option<bool> {
        Some(self.progress.swap(false, Ordering::Relaxed))
    }
    const SUPPORTS_SENDFILE: bool = false;
}

enum ListenerSource {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix {
        listener: UnixListener,
        path: Option<Arc<str>>,
    },
}

enum AcceptedConnection {
    Tcp(TcpStream, SocketAddr),
    #[cfg(unix)]
    Unix {
        stream: UnixStream,
        path: Option<Arc<str>>,
    },
}

impl ListenerSource {
    fn poll_accept_item(&self, cx: &mut Context<'_>) -> Poll<io::Result<AcceptedConnection>> {
        match self {
            Self::Tcp(listener) => match listener.poll_accept(cx) {
                Poll::Ready(Ok((stream, peer))) => {
                    Poll::Ready(Ok(AcceptedConnection::Tcp(stream, peer)))
                },
                Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
                Poll::Pending => Poll::Pending,
            },
            #[cfg(unix)]
            Self::Unix { listener, path } => match listener.poll_accept(cx) {
                Poll::Ready(Ok((stream, _))) => Poll::Ready(Ok(AcceptedConnection::Unix {
                    stream,
                    path: path.clone(),
                })),
                Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

#[derive(Debug)]
pub(crate) enum OwnFdsError {
    Structural(&'static str),
    Io(io::Error),
}

pub(crate) type PythonRawHandle = i64;

/// Consume whatever PROXY-protocol preamble `mode` promises is there.
async fn read_proxy_preamble<R>(
    mode: ProxyProtocolMode,
    reader: &mut BufferedConnectionReader<R>,
    actual_peer: &ConnectionPeer,
    trusted: &[TrustedPeer],
) -> Result<Option<ProxyInfo>, H2CornError>
where
    R: AsyncRead + Unpin + Send,
{
    match mode {
        ProxyProtocolMode::Off => Ok(None),
        ProxyProtocolMode::V1 => read_proxy_v1(reader, actual_peer, trusted).await,
        ProxyProtocolMode::V2 => read_proxy_v2(reader, actual_peer, trusted).await,
    }
}

pub(crate) fn own_serve_fds(
    fds: Vec<i64>,
    quiesce_fd: Option<i64>,
) -> Result<(Box<[ListenerFd]>, Option<QuiesceFd>), OwnFdsError> {
    std::cfg_select! {
        unix => {
            let mut unique = HashSet::with_capacity(
                fds.len()
                    .checked_add(usize::from(quiesce_fd.is_some()))
                    .expect("descriptor slice and optional quiesce slot fit usize"),
            );
            let mut validated = Vec::with_capacity(fds.len());
            for fd in fds {
                let fd = i32::try_from(fd).map_err(|_| {
                    OwnFdsError::Structural("file descriptor is outside the i32 range")
                })?;
                if fd < 0 {
                    return Err(OwnFdsError::Structural(
                        "file descriptors must be nonnegative",
                    ));
                }
                if !unique.insert(fd) {
                    return Err(OwnFdsError::Structural(
                        "file descriptors must be globally unique",
                    ));
                }
                validated.push(fd);
            }
            let quiesce_fd = quiesce_fd
                .map(|fd| {
                    let fd = i32::try_from(fd).map_err(|_| {
                        OwnFdsError::Structural("quiesce FD is outside the i32 range")
                    })?;
                    if fd < 0 {
                        return Err(OwnFdsError::Structural("quiesce FD must be nonnegative"));
                    }
                    if !unique.insert(fd) {
                        return Err(OwnFdsError::Structural(
                            "file descriptors must be globally unique",
                        ));
                    }
                    Ok(fd)
                })
                .transpose()?;
            let duplicate = |fd: i32| dup_raw_fd_cloexec(fd).map_err(OwnFdsError::Io);
            let fds = validated
                .into_iter()
                .map(duplicate)
                .collect::<Result<Vec<_>, _>>()?
                .into_boxed_slice();
            let quiesce_fd = quiesce_fd.map(duplicate).transpose()?;
            Ok((fds, quiesce_fd))
        },
        windows => {
            if quiesce_fd.is_some() {
                return Err(OwnFdsError::Structural(
                    "quiesce pipes are only supported on Unix",
                ));
            }
            let mut unique = HashSet::with_capacity(fds.len());
            let mut validated = Vec::with_capacity(fds.len());
            for fd in fds {
                let fd = usize::try_from(fd).map_err(|_| {
                    OwnFdsError::Structural(
                        "socket handles must be nonnegative and fit the platform handle range",
                    )
                })?;
                let fd = RawSocket::try_from(fd).map_err(|_| {
                    OwnFdsError::Structural("socket handle is outside the platform handle range")
                })?;
                if !unique.insert(fd) {
                    return Err(OwnFdsError::Structural(
                        "socket handles must be globally unique",
                    ));
                }
                validated.push(fd);
            }
            let fds = validated
                .into_iter()
                .map(|fd| {
                    let mut info = std::mem::MaybeUninit::zeroed();
                    // SAFETY: `fd` is a validated socket handle and `info` is valid
                    // writable storage for WSAPROTOCOL_INFOW.
                    let result = unsafe {
                        windows_sys::Win32::Networking::WinSock::WSADuplicateSocketW(
                            fd as _,
                            windows_sys::Win32::System::Threading::GetCurrentProcessId(),
                            info.as_mut_ptr(),
                        )
                    };
                    if result != 0 {
                        // SAFETY: WSAGetLastError has no preconditions and returns the
                        // current thread's socket error after a failed WinSock call.
                        return Err(OwnFdsError::Io(io::Error::from_raw_os_error(unsafe {
                            windows_sys::Win32::Networking::WinSock::WSAGetLastError()
                        })));
                    }
                    // SAFETY: a successful WSADuplicateSocketW initialized `info`.
                    let info = unsafe { info.assume_init() };
                    // SAFETY: `info` came from WSADuplicateSocketW for this process and
                    // the requested flags create a new overlapped, non-inheritable socket.
                    let duplicated = unsafe {
                        windows_sys::Win32::Networking::WinSock::WSASocketW(
                            windows_sys::Win32::Networking::WinSock::FROM_PROTOCOL_INFO,
                            windows_sys::Win32::Networking::WinSock::FROM_PROTOCOL_INFO,
                            windows_sys::Win32::Networking::WinSock::FROM_PROTOCOL_INFO,
                            &info,
                            0,
                            windows_sys::Win32::Networking::WinSock::WSA_FLAG_OVERLAPPED
                                | windows_sys::Win32::Networking::WinSock::WSA_FLAG_NO_HANDLE_INHERIT,
                        )
                    };
                    if duplicated == windows_sys::Win32::Networking::WinSock::INVALID_SOCKET {
                        // SAFETY: WSAGetLastError has no preconditions and returns the
                        // current thread's socket error after a failed WinSock call.
                        return Err(OwnFdsError::Io(io::Error::from_raw_os_error(unsafe {
                            windows_sys::Win32::Networking::WinSock::WSAGetLastError()
                        })));
                    }
                    // SAFETY: WSASocketW returned a fresh socket owned by this call.
                    Ok(unsafe { OwnedSocket::from_raw_socket(duplicated as _) })
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_boxed_slice();
            Ok((fds, None))
        },
    }
}

/// Duplicate an arbitrary integer file descriptor with `FD_CLOEXEC` atomically.
///
/// Every typed `rustix`/`std` entry point requires a `BorrowedFd` first, whose
/// safety contract cannot be honoured for an unvalidated caller-chosen integer.
/// Raw `fcntl(F_DUPFD_CLOEXEC)` accepts any integer, answers `EBADF` when it
/// does not name an open file, and returns a fresh uniquely-owned descriptor.
#[cfg(unix)]
pub(crate) fn dup_raw_fd_cloexec(raw: i32) -> io::Result<OwnedFd> {
    // SAFETY: `fcntl` accepts an arbitrary raw descriptor number and reports
    // EBADF without constructing a typed borrow of the caller's descriptor.
    let duplicated = unsafe { libc::fcntl(raw, libc::F_DUPFD_CLOEXEC, 0) };
    if duplicated < 0 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: `fcntl` returned a fresh descriptor uniquely owned by this call.
        Ok(unsafe { OwnedFd::from_raw_fd(duplicated) })
    }
}

/// Stop accepting on a Python shutdown request or a secondary lifespan
/// failure. Only an embedded server with zero grace needs the loop to
/// signal an overrun at the cancellation boundary.
pub(crate) struct Shutdown<'a> {
    pub trigger: Py<PyAny>,
    pub failure: &'a Notify,
    pub overrun: Option<&'a Arc<Notify>>,
}

pub(crate) async fn serve_from_fds(
    app: AppRuntimeHandle,
    fds: Box<[ListenerFd]>,
    config: Arc<ServerConfig>,
    shutdown: Shutdown<'_>,
    ready_trigger: Option<Py<PyAny>>,
    quiesce_fd: Option<QuiesceFd>,
) -> Result<(), H2CornError> {
    let listeners = adopt_listeners(&config.binds, fds, config.tls.is_some())?;
    let quiesce = std::cfg_select! {
        unix => quiesce_fd.map(QuiesceReceiver::from_owned_fd).transpose()?,
        _ => quiesce_fd,
    };
    if config.access_log {
        // Started here, not lazily on the first request: this runs in the
        // worker process, after any supervisor fork, so the buffer and the
        // thread that drains it always belong to the same process.
        log::start_log_sink()?;
    }
    if let Some(trigger) = ready_trigger {
        // Through the pump, not `Python::attach`: this runs on a tokio thread,
        // and attaching there creates and tears down a thread state (costly on
        // free-threaded builds, and the one rule the pump exists to keep).
        call_on_loop(app.main_shard(), move |py, _| {
            trigger.bind(py).call1((py.None(),))?;
            Ok(LoopAction::Complete)
        })
        .await?;
    }
    serve_listeners(listeners, app, config, shutdown, quiesce).await
}

#[cfg(unix)]
fn adopt_unix_listener(fd: ListenerFd) -> io::Result<UnixListener> {
    let listener = StdUnixListener::from(fd);
    // Tokio requires a non-blocking listener, and `serve_fds` accepts
    // descriptors from an embedding host, so establish that here rather than
    // trusting what we were handed. A blocking listener parks the runtime
    // thread in `accept`, and shutdown, quiesce and request cancellation all
    // stop being polled.
    //
    // This is a backstop, not the guarantee: `O_NONBLOCK` belongs to the open
    // file description, which every process holding a copy shares, so a sibling
    // can still clear it after we adopt. Keeping it unbroken is `_socket.py`'s
    // job -- see `_InheritedListener`. One fcntl at startup, nothing per request.
    listener.set_nonblocking(true)?;
    UnixListener::from_std(listener)
}

fn adopt_tcp_listener(fd: ListenerFd) -> io::Result<TcpListener> {
    let listener = StdTcpListener::from(fd);
    // See `adopt_unix_listener`: a backstop for a requirement that is ours to
    // establish, not the caller's to have satisfied.
    listener.set_nonblocking(true)?;
    TcpListener::from_std(listener)
}

fn configure_tcp_stream(stream: &TcpStream) {
    drop(stream.set_nodelay(true));
    #[cfg(target_os = "linux")]
    let _quickack_result = set_tcp_quickack(stream, true);
}

/// Report a connection failure an operator can act on, and stay quiet about
/// the rest.
///
/// A public listener sees malformed requests and half-closed sockets all day;
/// logging those would bury the ones that matter. An application contract
/// breach, a broken internal invariant or a configuration fault is somebody's
/// bug, and used to vanish entirely.
pub(crate) fn report_failure(
    format: crate::config::LogFormat,
    subject: &str,
    result: Result<(), H2CornError>,
) {
    if let Err(mut error) = result {
        report_error(format, subject, &mut error);
    }
}

pub(crate) fn report_error(
    format: crate::config::LogFormat,
    subject: &str,
    error: &mut H2CornError,
) {
    if !error.claim_report() {
        return;
    }
    match error.failure_domain() {
        FailureDomain::PeerProtocol | FailureDomain::TransportIo => {},
        FailureDomain::AppContract
        | FailureDomain::InternalInvariant
        | FailureDomain::Configuration => {
            let detail = format_failure(error);
            log::Event::Failed.emit(format, format_args!("{subject} failed: {detail}"), |f| {
                f.str("subject", subject);
                f.str("detail", &detail);
            });
        },
    }
}

fn format_failure(error: &H2CornError) -> String {
    let ErrorKind::Python(error) = error.kind() else {
        return error.to_string();
    };
    Python::attach(|py| {
        py.import("traceback")
            .and_then(|module| {
                // `value` lacks the traceback before Python 3.12; `into_value` attaches it.
                let exception = error.clone_ref(py).into_value(py);
                module.call_method1("format_exception", (exception,))
            })
            .and_then(|lines| lines.extract::<Vec<String>>())
            .map_or_else(|_| error.to_string(), |lines| lines.concat())
    })
}

fn report_connection_failure(format: crate::config::LogFormat, result: Result<(), H2CornError>) {
    report_failure(format, "connection", result);
}

/// An H2 request keeps the connection alive after a stream-local failure, so
/// its task cannot return the error to the connection owner. Apply the same
/// operator-facing failure policy at that task boundary instead.
pub(crate) fn report_request_failure(
    format: crate::config::LogFormat,
    result: Result<(), H2CornError>,
) {
    report_failure(format, "request", result);
}

pub(crate) fn report_request_error(format: crate::config::LogFormat, error: &mut H2CornError) {
    report_error(format, "request", error);
}

fn report_connection_join(
    format: crate::config::LogFormat,
    joined: Result<(), tokio::task::JoinError>,
) {
    if let Err(join_error) = joined
        && let Some(join_error) = unexpected_join_error(join_error)
    {
        log::Event::ConnectionPanicked.emit(
            format,
            format_args!("connection task panicked: {join_error}"),
            |f| f.text("detail", &join_error),
        );
    }
}

async fn join_connection_task(tasks: &mut JoinSet<()>, format: crate::config::LogFormat) {
    if let Some(joined) = tasks.join_next().await {
        report_connection_join(format, joined);
    }
}

/// Dropping connection futures queues cancellation on their owning loops.
/// Join each native owner before teardown, including on an accept failure.
async fn abort_connections(tasks: &mut JoinSet<()>, format: crate::config::LogFormat) {
    tasks.abort_all();
    while !tasks.is_empty() {
        join_connection_task(tasks, format).await;
    }
}

fn spawn_connection(
    tasks: &mut JoinSet<()>,
    app: AppRuntimeHandle,
    config: Arc<ServerConfig>,
    accepted: AcceptedConnection,
    shutdown: watch::Receiver<ShutdownState>,
) {
    let format = config.log_format;
    match accepted {
        AcceptedConnection::Tcp(stream, peer) => {
            configure_tcp_stream(&stream);
            let actual_server = stream.local_addr().ok().and_then(|addr| {
                NonZeroU16::new(addr.port()).map(|port| {
                    ServerEndpoint::Tcp(ServerAddr {
                        ip: addr.ip(),
                        port: Some(port),
                    })
                })
            });
            if let Some(tls) = config
                .tls
                .as_ref()
                .map(|tls| (tls.acceptor.clone(), Arc::clone(&tls.server_certificate)))
            {
                tasks.spawn(async move {
                    report_connection_failure(
                        format,
                        serve_tls_connection(stream, tls, ConnectionArgs {
                            app,
                            config,
                            actual_peer: ConnectionPeer::Tcp(peer),
                            actual_server,
                            shutdown,
                        })
                        .await,
                    );
                });
            } else {
                let (reader, writer) = stream.into_split();
                tasks.spawn(async move {
                    report_connection_failure(
                        format,
                        serve_connection(reader, writer, ConnectionArgs {
                            app,
                            config,
                            actual_peer: ConnectionPeer::Tcp(peer),
                            actual_server,
                            shutdown,
                        })
                        .await,
                    );
                });
            }
        },
        #[cfg(unix)]
        AcceptedConnection::Unix { stream, path } => {
            let actual_server = path.map(ServerEndpoint::Unix);
            let (reader, writer) = stream.into_split();
            tasks.spawn(async move {
                report_connection_failure(
                    format,
                    serve_connection(reader, writer, ConnectionArgs {
                        app,
                        config,
                        actual_peer: ConnectionPeer::Unix,
                        actual_server,
                        shutdown,
                    })
                    .await,
                );
            });
        },
    }
}

async fn accept_one(
    listeners: &[ListenerSource],
    start_index: usize,
) -> io::Result<(usize, AcceptedConnection)> {
    poll_fn(|cx| {
        for (index, listener) in listeners
            .iter()
            .enumerate()
            .skip(start_index)
            .chain(listeners.iter().enumerate().take(start_index))
        {
            match listener.poll_accept_item(cx) {
                Poll::Ready(Ok(connection)) => {
                    let next = index
                        .checked_add(1)
                        .expect("accepted listener index is within the listener slice");
                    return Poll::Ready(Ok((
                        if next == listeners.len() { 0 } else { next },
                        connection,
                    )));
                },
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => {},
            }
        }
        Poll::Pending
    })
    .await
}

/// Take immediately available connections before the last close discards
/// the accept queue. A Tokio readiness event can still be in transit, so
/// check the nonblocking socket itself. Never wait for new arrivals.
fn finish_accepting(
    listener: ListenerSource,
    attempts: usize,
    deadline: tokio::time::Instant,
    mut serve: impl FnMut(AcceptedConnection),
) -> io::Result<()> {
    let mut drain = |accept: &mut dyn FnMut() -> io::Result<AcceptedConnection>| {
        for _ in 0..attempts {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            match accept() {
                Ok(connection) => serve(connection),
                Err(err) if err.kind() == io::ErrorKind::ConnectionAborted => {},
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) => return Err(err),
            }
        }
        Ok(())
    };
    match listener {
        ListenerSource::Tcp(listener) => {
            let listener = listener.into_std()?;
            drain(&mut || {
                let (stream, peer) = listener.accept()?;
                stream.set_nonblocking(true)?;
                Ok(AcceptedConnection::Tcp(TcpStream::from_std(stream)?, peer))
            })
        },
        #[cfg(unix)]
        ListenerSource::Unix { listener, path } => {
            let listener = listener.into_std()?;
            drain(&mut || {
                let (stream, _) = listener.accept()?;
                stream.set_nonblocking(true)?;
                Ok(AcceptedConnection::Unix {
                    stream: UnixStream::from_std(stream)?,
                    path: path.clone(),
                })
            })
        },
    }
}

async fn serve_listeners(
    listeners: Box<[ListenerSource]>,
    app: AppRuntimeHandle,
    config: Arc<ServerConfig>,
    shutdown: Shutdown<'_>,
    quiesce: Option<QuiesceReceiver>,
) -> Result<(), H2CornError> {
    let mut accept_start = 0;
    let Shutdown {
        trigger,
        failure,
        overrun,
    } = shutdown;
    let shutdown = async {
        tokio::select! {
            biased;
            () = failure.notified() => None,
            kind = shutdown_future(trigger, app.main_shard()) => Some(kind),
        }
    };
    tokio::pin!(shutdown);
    let quiesce = quiesce_future(quiesce);
    tokio::pin!(quiesce);
    let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownState::Running);
    let mut tasks = JoinSet::new();
    let shutdown_kind = loop {
        let accepted = tokio::select! {
            biased;
            kind = &mut quiesce => break Some(kind),
            kind = &mut shutdown => break kind,
            () = join_connection_task(&mut tasks, config.log_format), if !tasks.is_empty() => {
                continue;
            }
            accepted = accept_one(&listeners, accept_start),
                if config.limit_connections.is_none_or(|limit| tasks.len() < limit.get()) => accepted,
        };
        let (next_accept_start, accepted) = match accepted {
            Ok(accepted) => accepted,
            Err(err) => {
                // No new request may enter the settlement set during teardown.
                drop(listeners);
                app.end_request_grace(None);
                abort_connections(&mut tasks, config.log_format).await;
                return Err(err.into());
            },
        };
        accept_start = next_accept_start;
        spawn_connection(
            &mut tasks,
            Arc::clone(&app),
            Arc::clone(&config),
            accepted,
            shutdown_rx.clone(),
        );
    };

    // Only actual quiescence starts the grace period. A request to replace
    // this worker can still fail while it continues serving.
    let deadline = tokio::time::sleep(config.timeout_graceful_shutdown);
    tokio::pin!(deadline);
    // Drop every listener before broadcasting drain. On replacement the
    // successor owns the same queue, as does the caller of an fd:// bind.
    for (listener, bind) in listeners.into_vec().into_iter().zip(&config.binds) {
        if shutdown_kind == Some(ShutdownKind::Stop) && !matches!(bind, BindTarget::Fd) {
            let slots = config
                .limit_connections
                .map_or(usize::MAX, |limit| limit.get().saturating_sub(tasks.len()));
            // Linux can queue backlog + 1. Never chase a refilling queue
            // past one full backlog, the connection limit or the deadline.
            let result = finish_accepting(
                listener,
                slots.min(config.backlog.saturating_add(1)),
                deadline.deadline(),
                |connection| {
                    spawn_connection(
                        &mut tasks,
                        Arc::clone(&app),
                        Arc::clone(&config),
                        connection,
                        shutdown_rx.clone(),
                    );
                },
            );
            report_failure(
                config.log_format,
                "final accept",
                result.map_err(Into::into),
            );
        }
    }
    for shard in &app.shards {
        shard.notify_drain();
    }
    // At zero grace, order the cutoff before *any* connection receives
    // shutdown. One loop can drain many batches of cancellations while the
    // native tasks are joining. Each task gets the same cancellation turn.
    let immediate = config.timeout_graceful_shutdown.is_zero();
    if immediate {
        app.end_request_grace(overrun);
    }
    let _shutdown_result =
        shutdown_tx.send(ShutdownState::Graceful(shutdown_kind.unwrap_or_default()));
    while !tasks.is_empty() {
        tokio::select! {
            biased;
            () = &mut deadline => {
                abort_connections(&mut tasks, config.log_format).await;
                break;
            }
            () = join_connection_task(&mut tasks, config.log_format) => {}
        }
    }
    // A disconnected application may still own admission after the last
    // connection joined. Share the original deadline, never a second grace.
    if !immediate {
        if !deadline.is_elapsed() {
            let _settled =
                tokio::time::timeout_at(deadline.deadline(), app.wait_for_scoped_owners()).await;
        }
        app.end_request_grace(None);
    }
    Ok(())
}

async fn quiesce_future(quiesce: Option<QuiesceReceiver>) -> ShutdownKind {
    std::cfg_select! {
        unix => {
            let Some(mut quiesce) = quiesce else {
                return pending().await;
            };
            let mut message = [0_u8; 1];
            match quiesce.read_exact(&mut message).await {
                Ok(_) if message[0] == b'R' => ShutdownKind::Restart,
                // EOF, malformed input, and I/O failure all fail closed: stop
                // accepting and drain with ordinary shutdown semantics.
                _ => ShutdownKind::Stop,
            }
        },
        _ => {
            let _ = quiesce;
            pending().await
        },
    }
}

fn adopt_listeners(
    binds: &[BindTarget],
    fds: Box<[ListenerFd]>,
    tls_enabled: bool,
) -> io::Result<Box<[ListenerSource]>> {
    adopt_all(binds, fds, |bind, fd| {
        let is_unix = listener_is_unix(&fd)?;
        if tls_enabled && is_unix {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TLS is supported only on TCP listeners",
            ));
        }
        match bind {
            BindTarget::Tcp { .. } if is_unix => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "configured TCP bind received a Unix listener",
            )),
            BindTarget::Tcp { .. } => Ok(ListenerSource::Tcp(adopt_tcp_listener(fd)?)),
            #[cfg(unix)]
            BindTarget::Unix { path } if is_unix => Ok(ListenerSource::Unix {
                listener: adopt_unix_listener(fd)?,
                path: Some(Arc::from(path.as_ref())),
            }),
            #[cfg(unix)]
            BindTarget::Fd if is_unix => Ok(ListenerSource::Unix {
                listener: adopt_unix_listener(fd)?,
                path: None,
            }),
            BindTarget::Fd => Ok(ListenerSource::Tcp(adopt_tcp_listener(fd)?)),
            BindTarget::Unix { .. } => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "configured Unix bind received a TCP listener",
            )),
        }
    })
}

fn listener_is_unix(fd: &ListenerFd) -> io::Result<bool> {
    std::cfg_select! {
        unix => match getsockname(fd)?.address_family() {
            AddressFamily::UNIX => Ok(true),
            AddressFamily::INET | AddressFamily::INET6 => Ok(false),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "listener has an unsupported address family",
            )),
        },
        _ => {
            let _ = fd;
            Ok(false)
        },
    }
}

fn adopt_all<T>(
    binds: &[BindTarget],
    fds: Box<[ListenerFd]>,
    mut adopt: impl FnMut(&BindTarget, ListenerFd) -> io::Result<T>,
) -> io::Result<Box<[T]>> {
    if binds.len() != fds.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "listener FD count does not match configured binds",
        ));
    }
    let mut listeners = Vec::with_capacity(binds.len());
    for (bind, fd) in binds.iter().zip(fds.into_vec()) {
        listeners.push(adopt(bind, fd)?);
    }
    Ok(listeners.into_boxed_slice())
}

/// Allow two 125 ms round trips for a queued TLS handshake and request.
/// The server deadline still wins. Only an incomplete read registers a
/// watch waiter, and only shutdown starts a timer.
async fn idle_drain(shutdown: &watch::Receiver<ShutdownState>) {
    const FIRST_BYTE_GRACE: Duration = Duration::from_millis(250);
    if shutdown.clone().changed().await.is_ok() {
        tokio::time::sleep(FIRST_BYTE_GRACE).await;
    }
}

async fn serve_connection<R, W>(
    reader: R,
    mut writer: W,
    args: ConnectionArgs,
) -> Result<(), H2CornError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static + WriteTarget,
{
    let ConnectionArgs {
        app,
        config,
        actual_peer,
        actual_server,
        shutdown,
    } = args;
    let mut reader = BufferedConnectionReader::new(reader);
    let mut info = ConnectionInfo::from_peer(actual_peer, actual_server, &config.proxy);
    let preamble = config.proxy.protocol;
    let http1 = config.http1.enabled;

    let connection_start = with_optional_timeout(config.timeout_handshake, async {
        let proxy = tokio::select! {
            biased;
            proxy = async {
                let proxy = read_proxy_preamble(
                    preamble,
                    &mut reader,
                    &actual_peer,
                    &config.proxy.trusted_peers,
                )
                .await?;
                if !reader.read_at_least(1).await? {
                    return Err(H2CornError::from(ProxyError::ClosedBeforeAnyRequestBytes));
                }
                Ok(proxy)
            } => proxy?,
            () = idle_drain(&shutdown) => return Ok(None),
        };
        let protocol = read_preamble_protocol(&mut reader, http1).await?;
        Ok::<_, H2CornError>(Some(ConnectionStart { proxy, protocol }))
    })
    .await
    .map_err(|_| H2Error::PlaintextHandshakeTimedOut)?;
    let connection_start = match connection_start {
        Ok(None) => return Ok(()),
        Ok(Some(start)) => start,
        Err(err) if matches!(err.kind(), ErrorKind::Proxy(ProxyError::TlsOnPlaintext)) => {
            // Some clients use the HTTP/ prefix to distinguish plaintext
            // listeners from TLS handshake failures. No ASGI request or log.
            const RESPONSE: &[u8] = b"HTTP/1.1 400 Bad Request\r\n\
                Connection: close\r\nContent-Type: text/plain\r\n\r\n\
                Client sent an HTTPS request to an HTTP server.\n";
            return linger_close(
                reader.inner_mut(),
                async {
                    writer.write_all(RESPONSE).await?;
                    writer.shutdown().await.map_err(H2CornError::from)
                },
                CloseBudget::new(config.timeout_graceful_shutdown),
            )
            .await;
        },
        Err(error) => {
            return Err(close_invalid_h2_preface(
                &mut reader,
                &mut writer,
                config.timeout_graceful_shutdown,
                error,
            )
            .await);
        },
    };
    if let Some(proxy) = connection_start.proxy {
        info.apply_proxy_info(proxy);
    }
    // Plaintext: the ASGI TLS extension must be absent, not empty.
    let connection_ctx = ConnectionShared::new(app, config, info, ConnectionSecurity::Plaintext);

    serve_detected_connection(
        reader,
        writer,
        connection_start.protocol,
        connection_ctx,
        shutdown,
    )
    .await
}

async fn serve_tls_connection(
    stream: TcpStream,
    (acceptor, server_certificate): (TlsAcceptor, Arc<str>),
    args: ConnectionArgs,
) -> Result<(), H2CornError> {
    let ConnectionArgs {
        app,
        config,
        actual_peer,
        actual_server,
        shutdown,
    } = args;
    let mut info = ConnectionInfo::from_peer(actual_peer, actual_server, &config.proxy);

    let negotiation: Pin<
        Box<dyn Future<Output = Result<Option<NegotiatedTlsConnection>, H2CornError>> + Send + '_>,
    > = Box::pin(negotiate_tls_connection(
        stream,
        acceptor,
        server_certificate,
        &config,
        actual_peer,
    ));
    // TLS may select HTTP/1 without receiving any application data. Share
    // one idle drain window across handshake and first header read.
    let (proxy, protocol, reader, writer, session) = {
        let mut idle = std::pin::pin!(idle_drain(&shutdown));
        let connection_start = tokio::select! {
            biased;
            result = with_optional_timeout(config.timeout_handshake, negotiation) =>
                result.map_err(|_| H2Error::TlsHandshakeTimedOut)?,
            () = &mut idle => return Ok(()),
        };
        let Some((proxy, protocol, mut reader, mut writer, session)) = connection_start? else {
            return Ok(());
        };
        if protocol == DetectedProtocol::Http1 {
            let cap = config
                .http1
                .limit_request_head_size
                .map_or(frame::READ_BUFFER_INITIAL_CAPACITY, |size| {
                    size.get().min(frame::READ_BUFFER_INITIAL_CAPACITY)
                });
            tokio::select! {
                biased;
                result = with_optional_timeout(config.timeout_request_header, reader.read_more_capped(cap)) => {
                    if !result.map_err(|_| Http1Error::RequestHeadTimedOut)?? {
                        writer.shutdown().await?;
                        return Ok(());
                    }
                },
                () = &mut idle => {
                    writer.shutdown().await?;
                    return Ok(());
                },
            }
        }
        (proxy, protocol, reader, writer, session)
    };
    if let Some(proxy) = proxy {
        info.apply_proxy_info(proxy);
    }
    let connection_ctx = ConnectionShared::new(app, config, info, ConnectionSecurity::Tls(session));

    serve_detected_connection(reader, writer, protocol, connection_ctx, shutdown).await
}

/// TLS negotiation is a cold, once-per-connection phase with a large rustls
/// state machine. Keep it behind one connection-scoped box so the long-lived
/// connection task and its hot poll frame retain only a pointer after accept.
async fn negotiate_tls_connection(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    server_certificate: Arc<str>,
    config: &ServerConfig,
    actual_peer: ConnectionPeer,
) -> Result<Option<NegotiatedTlsConnection>, H2CornError> {
    let preamble = config.proxy.protocol;
    let http1 = config.http1.enabled;
    let mut reader = BufferedConnectionReader::with_buffer(stream, BytesMut::new());
    let proxy = read_proxy_preamble(
        preamble,
        &mut reader,
        &actual_peer,
        &config.proxy.trusted_peers,
    )
    .await?;
    let (stream, buffer) = reader.into_parts();
    let stream = PrefixedIo::new(stream, buffer);
    let tls_stream = acceptor.accept(stream).await?;
    // Read everything the session has to say before splitting the stream:
    // the halves keep the cipher state, not the handshake outcome.
    let session = TlsSessionInfo::from_session(tls_stream.get_ref().1, server_certificate)?;
    let protocol = match tls_stream.get_ref().1.alpn_protocol() {
        Some(protocol) if protocol == tls::ALPN_H2 => DetectedProtocol::Http2,
        Some(protocol) if protocol == tls::ALPN_HTTP1 && http1 => DetectedProtocol::Http1,
        None if http1 => DetectedProtocol::Http1,
        _ => return Ok(None),
    };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let fd = std::os::fd::AsRawFd::as_raw_fd(&tls_stream.get_ref().0.stream);
    let progress = Arc::clone(&tls_stream.get_ref().0.progress);
    let (reader, writer) = split(tls_stream);
    let mut writer = TlsWriteHalf {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        fd,
        writer,
        progress,
    };
    let mut reader = BufferedConnectionReader::new(reader);
    if protocol == DetectedProtocol::Http2
        && let Err(error) = read_h2_preface(&mut reader).await
    {
        return Err(close_invalid_h2_preface(
            &mut reader,
            &mut writer,
            config.timeout_graceful_shutdown,
            error,
        )
        .await);
    }
    Ok(Some((proxy, protocol, reader, writer, session)))
}

async fn serve_detected_connection<R, W>(
    reader: BufferedConnectionReader<R>,
    writer: W,
    protocol: DetectedProtocol,
    connection_ctx: ConnectionContext,
    shutdown: watch::Receiver<ShutdownState>,
) -> Result<(), H2CornError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static + WriteTarget,
{
    match protocol {
        DetectedProtocol::Http2 => {
            h2::serve_connection(reader, writer, connection_ctx, shutdown).await
        },
        DetectedProtocol::Http1 => {
            let (reader, buffer) = reader.into_parts();
            h1::serve_connection(reader, buffer, writer, connection_ctx, shutdown).await
        },
    }
}

/// Send GOAWAY and linger only for a malformed HTTP/2 preface. Report a
/// failure to send or shut down in preference to the original error.
pub(crate) async fn close_invalid_h2_preface<R, W>(
    reader: &mut BufferedConnectionReader<R>,
    writer: &mut W,
    grace: Duration,
    error: H2CornError,
) -> H2CornError
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    if !matches!(
        error.kind(),
        ErrorKind::Proxy(ProxyError::InvalidHttp2Preface)
    ) {
        return error;
    }
    match linger_close(
        reader.inner_mut(),
        async {
            let frame = frame::encode_goaway_frame(None, ErrorCode::PROTOCOL_ERROR);
            writer.write_all(&frame).await?;
            writer.shutdown().await
        },
        CloseBudget::new(grace),
    )
    .await
    {
        Ok(()) => error,
        Err(close_error) => close_error.into(),
    }
}

async fn shutdown_future(trigger: Py<PyAny>, shard: Shard) -> ShutdownKind {
    if let Ok(value) = call_on_loop(shard, move |_, _| Ok(LoopAction::Future(trigger))).await {
        // Once per server shutdown, so the thread-state cost the pump exists
        // to avoid does not apply; the alternative is a bespoke pump event
        // for a single string conversion.
        return Python::attach(|py| {
            value
                .bind(py)
                .extract::<&str>()
                .ok()
                .and_then(ShutdownKind::from_wire)
                .unwrap_or_default()
        });
    }
    ShutdownKind::default()
}

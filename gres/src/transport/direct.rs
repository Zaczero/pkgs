//! Non-blocking caller-thread direct transports (Unix, TCP, and post-handshake TLS).
use std::io::{self, ErrorKind, IoSlice, Read as _, Write as _};
use std::net::{Shutdown, TcpStream};
use std::os::fd::{AsRawFd as _, RawFd};
use std::os::unix::net::UnixStream;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use rustls::ClientConnection;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::Transport;

/// Readiness bit indicating the transport returned `WouldBlock` on a read.
pub(crate) const WANT_READ: u8 = 1;
/// Readiness bit indicating the transport returned `WouldBlock` on a write.
pub(crate) const WANT_WRITE: u8 = 2;

/// Interrupt a blocked owner without closing its descriptor or keeping the socket alive.
#[derive(Clone)]
pub(crate) enum SocketInterrupt {
    Unix(Weak<UnixStream>),
    Tcp(Weak<TcpStream>),
}

impl SocketInterrupt {
    pub(crate) fn shutdown(&self) {
        match self {
            Self::Unix(socket) => {
                if let Some(socket) = socket.upgrade() {
                    let _shutdown = socket.shutdown(Shutdown::Both);
                }
            },
            Self::Tcp(socket) => {
                if let Some(socket) = socket.upgrade() {
                    let _shutdown = socket.shutdown(Shutdown::Both);
                }
            },
        }
    }
}

/// Handle to a detached non-blocking socket's file descriptor and readiness interest bitmask.
///
/// # Soundness invariant
/// `DirectHandle` is private to `DirectSession` and does not own the file descriptor.
/// `BorrowedFd::borrow_raw(self.raw_fd())` must ONLY be constructed while holding the
/// owning `DirectSession` mutex, guaranteeing the underlying socket inside `Wire` cannot
/// be dropped or closed concurrently.
pub(crate) struct DirectHandle {
    fd: RawFd,
    pub(crate) interrupt: SocketInterrupt,
    interest: Arc<AtomicU8>,
}

impl DirectHandle {
    pub(crate) fn clear_interest(&self) {
        self.interest.store(0, Ordering::Relaxed);
    }

    pub(crate) fn interest(&self) -> u8 {
        self.interest.load(Ordering::Relaxed)
    }

    pub(crate) const fn raw_fd(&self) -> RawFd {
        self.fd
    }

    pub(crate) fn clone_handle(&self) -> Self {
        Self {
            fd: self.fd,
            interrupt: self.interrupt.clone(),
            interest: Arc::clone(&self.interest),
        }
    }
}

/// Post-handshake TLS transport over a non-blocking `std::net::TcpStream`.
pub(crate) struct DirectTls {
    stream: Arc<TcpStream>,
    conn: ClientConnection,
    interest: Arc<AtomicU8>,
    shutdown_sent: bool,
}

impl DirectTls {
    fn drain_tls_write(&mut self) -> Poll<io::Result<()>> {
        while self.conn.wants_write() {
            match self.conn.write_tls(&mut self.stream.as_ref()) {
                Ok(0) => {
                    return Poll::Ready(Err(io::Error::from(ErrorKind::WriteZero)));
                },
                Ok(_) => {},
                Err(err) if err.kind() == ErrorKind::Interrupted => {},
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    self.interest.fetch_or(WANT_WRITE, Ordering::Relaxed);
                    return Poll::Pending;
                },
                Err(err) => return Poll::Ready(Err(err)),
            }
        }
        Poll::Ready(Ok(()))
    }

    fn poll_read_tls(&mut self, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            match self.conn.reader().read(buf.initialize_unfilled()) {
                Ok(n) => {
                    buf.advance(n);
                    return Poll::Ready(Ok(()));
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => {},
                Err(err) => return Poll::Ready(Err(err)),
            }

            if self.conn.wants_write()
                && let Poll::Ready(Err(err)) = self.drain_tls_write()
            {
                return Poll::Ready(Err(err));
            }

            match self.conn.read_tls(&mut self.stream.as_ref()) {
                Ok(0) => {
                    if let Err(err) = self.conn.process_new_packets() {
                        return Poll::Ready(Err(io::Error::other(err)));
                    }
                    match self.conn.reader().read(buf.initialize_unfilled()) {
                        Ok(n) => {
                            buf.advance(n);
                            return Poll::Ready(Ok(()));
                        },
                        Err(err) if err.kind() == ErrorKind::WouldBlock => {
                            return Poll::Ready(Err(io::Error::from(ErrorKind::UnexpectedEof)));
                        },
                        Err(err) => return Poll::Ready(Err(err)),
                    }
                },
                Ok(_) => {
                    if let Err(err) = self.conn.process_new_packets() {
                        return Poll::Ready(Err(io::Error::other(err)));
                    }
                    if self.conn.wants_write()
                        && let Poll::Ready(Err(err)) = self.drain_tls_write()
                    {
                        return Poll::Ready(Err(err));
                    }
                },
                Err(err) if err.kind() == ErrorKind::Interrupted => {},
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    self.interest.fetch_or(WANT_READ, Ordering::Relaxed);
                    return Poll::Pending;
                },
                Err(err) => return Poll::Ready(Err(err)),
            }
        }
    }

    fn poll_write_tls(&mut self, src: &[u8]) -> Poll<io::Result<usize>> {
        if self.conn.wants_write() {
            match self.drain_tls_write() {
                Poll::Ready(Ok(())) => {},
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => return Poll::Pending,
            }
        }
        let n = match self.conn.writer().write(src) {
            Ok(n) => n,
            Err(err) => return Poll::Ready(Err(err)),
        };
        match self.drain_tls_write() {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(n)),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => {
                if n > 0 {
                    Poll::Ready(Ok(n))
                } else {
                    Poll::Pending
                }
            },
        }
    }

    fn poll_shutdown_tls(&mut self) -> Poll<io::Result<()>> {
        if !self.shutdown_sent {
            self.conn.send_close_notify();
            self.shutdown_sent = true;
        }
        match self.drain_tls_write() {
            Poll::Ready(Ok(())) => {},
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Pending => return Poll::Pending,
        }
        shutdown_write_ignore_not_connected(|| self.stream.shutdown(Shutdown::Write))
    }
}

/// Detached non-blocking socket driven directly by the caller thread via `poll(2)`.
pub(crate) enum DirectTransport {
    Unix {
        stream: Arc<UnixStream>,
        interest: Arc<AtomicU8>,
    },
    Tcp {
        stream: Arc<TcpStream>,
        interest: Arc<AtomicU8>,
    },
    Tls(Box<DirectTls>),
}

impl DirectTransport {
    pub(crate) fn from_unix(stream: UnixStream) -> io::Result<(Self, DirectHandle)> {
        stream.set_nonblocking(true)?;
        let stream = Arc::new(stream);
        let interrupt = SocketInterrupt::Unix(Arc::downgrade(&stream));
        let fd = stream.as_raw_fd();
        let interest = Arc::new(AtomicU8::new(0));
        Ok((
            Self::Unix {
                stream,
                interest: Arc::clone(&interest),
            },
            DirectHandle {
                fd,
                interrupt,
                interest,
            },
        ))
    }

    pub(crate) fn from_tcp(stream: TcpStream) -> io::Result<(Self, DirectHandle)> {
        stream.set_nonblocking(true)?;
        let stream = Arc::new(stream);
        let interrupt = SocketInterrupt::Tcp(Arc::downgrade(&stream));
        let fd = stream.as_raw_fd();
        let interest = Arc::new(AtomicU8::new(0));
        Ok((
            Self::Tcp {
                stream,
                interest: Arc::clone(&interest),
            },
            DirectHandle {
                fd,
                interrupt,
                interest,
            },
        ))
    }

    pub(crate) fn from_tls(
        stream: TcpStream,
        conn: ClientConnection,
    ) -> io::Result<(Self, DirectHandle)> {
        stream.set_nonblocking(true)?;
        let stream = Arc::new(stream);
        let interrupt = SocketInterrupt::Tcp(Arc::downgrade(&stream));
        let fd = stream.as_raw_fd();
        let interest = Arc::new(AtomicU8::new(0));
        Ok((
            Self::Tls(Box::new(DirectTls {
                stream,
                conn,
                interest: Arc::clone(&interest),
                shutdown_sent: false,
            })),
            DirectHandle {
                fd,
                interrupt,
                interest,
            },
        ))
    }
}

fn poll_read_raw(
    stream: &mut impl io::Read,
    interest: &AtomicU8,
    buf: &mut ReadBuf<'_>,
) -> Poll<io::Result<()>> {
    loop {
        match stream.read(buf.initialize_unfilled()) {
            Ok(n) => {
                buf.advance(n);
                return Poll::Ready(Ok(()));
            },
            Err(err) if err.kind() == ErrorKind::Interrupted => {},
            Err(err) if err.kind() == ErrorKind::WouldBlock => {
                interest.fetch_or(WANT_READ, Ordering::Relaxed);
                return Poll::Pending;
            },
            Err(err) => return Poll::Ready(Err(err)),
        }
    }
}

fn poll_write_raw(
    stream: &mut impl io::Write,
    interest: &AtomicU8,
    src: &[u8],
) -> Poll<io::Result<usize>> {
    loop {
        match stream.write(src) {
            Ok(n) => return Poll::Ready(Ok(n)),
            Err(err) if err.kind() == ErrorKind::Interrupted => {},
            Err(err) if err.kind() == ErrorKind::WouldBlock => {
                interest.fetch_or(WANT_WRITE, Ordering::Relaxed);
                return Poll::Pending;
            },
            Err(err) => return Poll::Ready(Err(err)),
        }
    }
}

fn poll_write_vectored_raw(
    stream: &mut impl io::Write,
    interest: &AtomicU8,
    bufs: &[IoSlice<'_>],
) -> Poll<io::Result<usize>> {
    loop {
        match stream.write_vectored(bufs) {
            Ok(n) => return Poll::Ready(Ok(n)),
            Err(err) if err.kind() == ErrorKind::Interrupted => {},
            Err(err) if err.kind() == ErrorKind::WouldBlock => {
                interest.fetch_or(WANT_WRITE, Ordering::Relaxed);
                return Poll::Pending;
            },
            Err(err) => return Poll::Ready(Err(err)),
        }
    }
}

fn shutdown_write_ignore_not_connected(f: impl FnOnce() -> io::Result<()>) -> Poll<io::Result<()>> {
    match f() {
        Ok(()) => Poll::Ready(Ok(())),
        Err(err) if err.kind() == ErrorKind::NotConnected => Poll::Ready(Ok(())),
        Err(err) => Poll::Ready(Err(err)),
    }
}

impl AsyncRead for DirectTransport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Unix { stream, interest } => poll_read_raw(&mut stream.as_ref(), interest, buf),
            Self::Tcp { stream, interest } => poll_read_raw(&mut stream.as_ref(), interest, buf),
            Self::Tls(tls) => tls.poll_read_tls(buf),
        }
    }
}

impl AsyncWrite for DirectTransport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Unix { stream, interest } => poll_write_raw(&mut stream.as_ref(), interest, src),
            Self::Tcp { stream, interest } => poll_write_raw(&mut stream.as_ref(), interest, src),
            Self::Tls(tls) => tls.poll_write_tls(src),
        }
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Unix { stream, interest } => {
                poll_write_vectored_raw(&mut stream.as_ref(), interest, bufs)
            },
            Self::Tcp { stream, interest } => {
                poll_write_vectored_raw(&mut stream.as_ref(), interest, bufs)
            },
            Self::Tls(tls) => {
                let first = bufs
                    .iter()
                    .find(|b| !b.is_empty())
                    .map_or(&[][..], |b| &**b);
                tls.poll_write_tls(first)
            },
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Unix { .. } | Self::Tcp { .. } => true,
            Self::Tls(_) => false,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Unix { .. } | Self::Tcp { .. } => Poll::Ready(Ok(())),
            Self::Tls(tls) => tls.drain_tls_write(),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Unix { stream, .. } => {
                shutdown_write_ignore_not_connected(|| stream.shutdown(Shutdown::Write))
            },
            Self::Tcp { stream, .. } => {
                shutdown_write_ignore_not_connected(|| stream.shutdown(Shutdown::Write))
            },
            Self::Tls(tls) => tls.poll_shutdown_tls(),
        }
    }
}

impl Transport for DirectTransport {}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::pin::pin;
    use std::sync::atomic::AtomicBool;
    use std::thread;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::blocking::direct::poll_detached;
    use crate::wire::{Observation, Wire, packet};

    #[test]
    fn unix_stream_direct_round_trip_and_vectored_write() {
        let (client, mut server) = UnixStream::pair().expect("unix pair");
        let (mut transport, handle) = DirectTransport::from_unix(client).expect("from_unix");
        let retired = AtomicBool::new(false);

        let server_thread = thread::spawn(move || {
            let mut buf = [0_u8; 11];
            server.read_exact(&mut buf).expect("server read");
            assert_eq!(&buf, b"hello world");
            server.write_all(b"reply!").expect("server write");
            let mut eof = [0_u8; 1];
            assert_eq!(server.read(&mut eof).expect("server eof"), 0);
        });

        let fut = pin!(async {
            let bufs = [IoSlice::new(b"hello "), IoSlice::new(b"world")];
            let mut written = 0;
            while written < 11 {
                let n = if written == 0 {
                    transport.write_vectored(&bufs).await?
                } else {
                    transport.write(&b"hello world"[written..]).await?
                };
                written += n;
            }
            transport.flush().await?;
            let mut resp = [0_u8; 6];
            transport.read_exact(&mut resp).await?;
            assert_eq!(&resp, b"reply!");
            transport.shutdown().await?;
            io::Result::Ok(())
        });
        poll_detached(&handle, &retired, fut, Some(Duration::from_secs(2)))
            .expect("poll_detached ok")
            .expect("io ok");
        server_thread.join().expect("server thread joined");
    }

    #[test]
    fn tcp_wire_detach_direct_preserves_metered_and_buffered_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let frame1 = packet(Some(b'C'), &[b"SELECT 1\0"]).expect("frame1");
        let frame2 = packet(Some(b'Z'), &[b"I"]).expect("frame2");
        let frame3 = packet(Some(b'Z'), &[b"T"]).expect("frame3");
        let initial_bytes = [frame1.as_slice(), frame2.as_slice()].concat();
        let expected_rx = (initial_bytes.len() + frame3.len()) as u64;

        let initial_for_server = initial_bytes;
        let frame3_for_server = frame3;
        let server_thread = thread::spawn(move || {
            let (mut server, _) = listener.accept().expect("accept");
            // Send two PostgreSQL frames back-to-back so BufStream buffers both.
            server
                .write_all(&initial_for_server)
                .expect("server write 1");
            let mut req = [0_u8; 4];
            server.read_exact(&mut req).expect("server read");
            assert_eq!(&req, b"DONE");
            server
                .write_all(&frame3_for_server)
                .expect("server write 2");
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .expect("runtime");

        let obs = Arc::new(Observation::new(true));
        let counters = Arc::clone(obs.counters.as_ref().expect("metered counters"));
        let (mut wire, handle) = rt.block_on(async {
            let tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
            let mut wire = Wire::new(Box::new(tcp), Some(obs));
            // Read first frame on Tokio; second frame remains in BufStream's read buffer.
            let (tag, len) = wire.header().await.expect("header 1");
            assert_eq!(tag, b'C');
            assert_eq!(wire.read_command_tag(len).await.expect("tag 1"), "SELECT 1");
            let handle = wire.detach_direct().expect("detach_direct");
            (wire, handle)
        });

        let retired = AtomicBool::new(false);
        let fut = pin!(async {
            let (tag, len) = wire.header().await?;
            assert_eq!(tag, b'Z');
            assert_eq!(wire.read_status(len).await?, b'I');
            wire.send(b"DONE").await?;
            let (tag, len) = wire.header().await?;
            assert_eq!(tag, b'Z');
            assert_eq!(wire.read_status(len).await?, b'T');
            Ok::<(), crate::failure::Failure>(())
        });
        poll_detached(&handle, &retired, fut, Some(Duration::from_secs(2)))
            .expect("poll_detached ok")
            .expect("io ok");
        server_thread.join().expect("server thread joined");

        let drained = counters.take();
        let received = drained
            .iter()
            .find(|(_, label, _)| *label == "receive")
            .map_or(0, |(_, _, n)| *n);
        let sent = drained
            .iter()
            .find(|(_, label, _)| *label == "transmit")
            .map_or(0, |(_, _, n)| *n);
        assert_eq!(received, expected_rx);
        assert_eq!(sent, 4);
    }

    #[test]
    fn simultaneous_duplex_want_read_and_want_write_no_deadlock() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let payload_len = 512 * 1024;
        let client_payload: Vec<u8> = (0..payload_len).map(|i| (i % 251) as u8).collect();
        let server_payload: Vec<u8> = (0..payload_len).map(|i| ((i * 7) % 251) as u8).collect();
        let expected_from_server = server_payload.clone();
        let expected_from_client = client_payload.clone();

        let server_thread = thread::spawn(move || {
            let (mut server, _) = listener.accept().expect("accept");
            let mut reader = server.try_clone().expect("clone tcp");
            let read_thread = thread::spawn(move || {
                let mut got = vec![0_u8; payload_len];
                reader.read_exact(&mut got).expect("server read exact");
                assert_eq!(got, expected_from_client);
            });
            server
                .write_all(&server_payload)
                .expect("server write exact");
            read_thread.join().expect("server read thread");
        });

        let client = TcpStream::connect(addr).expect("connect");
        let (transport, handle) = DirectTransport::from_tcp(client).expect("from_tcp");
        let (mut rd, mut wr) = tokio::io::split(transport);
        let retired = AtomicBool::new(false);

        let fut = pin!(async {
            let read_fut = async {
                let mut got = vec![0_u8; payload_len];
                rd.read_exact(&mut got).await?;
                io::Result::Ok(got)
            };
            let write_fut = async {
                wr.write_all(&client_payload).await?;
                wr.flush().await?;
                io::Result::Ok(())
            };
            tokio::try_join!(read_fut, write_fut)
        });
        let (got, ()) = poll_detached(&handle, &retired, fut, Some(Duration::from_secs(5)))
            .expect("duplex poll_detached ok")
            .expect("duplex io ok");
        assert_eq!(got, expected_from_server);
        server_thread.join().expect("server thread joined");
    }
}

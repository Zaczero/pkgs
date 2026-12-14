use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use std::{io, mem};

use bytes::BytesMut;
use smallvec::SmallVec;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufWriter};

use crate::async_util::{CloseBudget, linger_close, write_all_vectored, write_with_idle_limit};
use crate::config::ServerConfig;
use crate::error::H2CornError;
use crate::h1::http::{H1ResponseState, append_header_lines, write_empty_response};
use crate::http::header::apply_default_response_headers;
use crate::http::response::{HttpResponseTransport, ResponseAction};
use crate::http::types::{HttpStatusCode, ResponseHeaders, status_code};
use crate::sendfile::WriteTarget;
use crate::websocket::session::{
    AcceptedWebSocketState, AcceptedWebSocketTransport, EncodedWebSocketFrame, FrameFlushMode,
    TransportRead, WebSocketContext, WebSocketHandshakeTransport, append_ws_accept_headers,
    run_websocket, take_pending_close_frame,
};
use crate::websocket::{WEBSOCKET_KEY_LEN, WebSocketCodec, WebSocketKey, websocket_accept};

const INITIAL_FRAME_BUF_CAPACITY: usize = 256;
/// Target capacity of the rolling WebSocket read slab.
const READ_BUF_CAPACITY: usize = 4096;
/// Refill threshold before reading into the rolling slab. Leaving headroom
/// allows multiple frames to carve disjoint mutable slices from one slab and
/// rewinds back to offset 0 without allocating once earlier frames drop.
const READ_BUF_MIN_SPARE: usize = 1024;
const HANDSHAKE_BUF_CAPACITY: usize = 512;

type HandshakeBuf = SmallVec<[u8; HANDSHAKE_BUF_CAPACITY]>;

struct H1WebSocketTransport<R, W> {
    config: Arc<ServerConfig>,
    key: WebSocketKey,
    reader: R,
    buffer: BytesMut,
    frame_buf: BytesMut,
    pending_frames: SmallVec<[EncodedWebSocketFrame; 4]>,
    write_idle: Option<Duration>,
    response: H1ResponseState,
    writer: BufWriter<W>,
    closed: bool,
}

impl<R, W> WebSocketHandshakeTransport for H1WebSocketTransport<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: WriteTarget,
{
    async fn watch_handshake_peer(
        &mut self,
        _signal: &crate::bridge::RequestInputShared,
    ) -> std::io::Error {
        super::watch_peer(&mut self.reader, &mut self.buffer).await
    }

    fn accept_status(&self) -> HttpStatusCode {
        status_code::SWITCHING_PROTOCOLS
    }

    async fn send_empty_response(&mut self, status: HttpStatusCode) -> Result<(), H2CornError> {
        write_empty_response(&mut self.writer, &self.config, status, true).await
    }

    async fn send_accept(
        &mut self,
        subprotocol: Option<&str>,
        headers: ResponseHeaders,
        per_message_deflate: bool,
    ) -> Result<(), H2CornError> {
        write_websocket_accept(
            &mut self.writer,
            &self.config,
            &self.key,
            subprotocol,
            headers,
            per_message_deflate,
        )
        .await
    }
}

impl<R, W> HttpResponseTransport for H1WebSocketTransport<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: WriteTarget,
{
    fn log_format(&self) -> crate::config::LogFormat {
        self.config.log_format
    }

    async fn apply_response_action(&mut self, action: ResponseAction) -> Result<(), H2CornError> {
        self.response
            .apply_response_action(&mut self.writer, &self.config, action)
            .await
    }

    async fn flush_buffered(&mut self) -> Result<(), H2CornError> {
        self.response.flush_buffered(&mut self.writer).await
    }
}

impl<R, W> AcceptedWebSocketTransport for H1WebSocketTransport<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    fn websocket_codec(&mut self, max_message_size: Option<NonZeroUsize>) -> WebSocketCodec {
        let mut codec = WebSocketCodec::with_options(max_message_size);
        codec.push_mutable_segment(mem::take(&mut self.buffer));
        codec
    }

    async fn send_frame(
        &mut self,
        frame: EncodedWebSocketFrame,
        flush: FrameFlushMode,
    ) -> Result<(), H2CornError> {
        self.pending_frames.push(frame);
        if flush == FrameFlushMode::Immediate {
            self.flush_buffered_frames().await?;
        }
        Ok(())
    }

    async fn flush_buffered_frames(&mut self) -> Result<(), H2CornError> {
        if self.pending_frames.is_empty() {
            return Ok(());
        }
        write_websocket_frames_vectored(&mut self.writer, &self.pending_frames, self.write_idle)
            .await?;
        self.pending_frames.clear();
        Ok(())
    }

    fn frame_buf(&mut self) -> &mut BytesMut {
        &mut self.frame_buf
    }

    async fn read_into_codec(
        &mut self,
        codec: &mut WebSocketCodec,
    ) -> Result<TransportRead, H2CornError> {
        Ok(read_frame_bytes(&mut self.reader, &mut self.buffer, codec).await?)
    }

    async fn read_closing_input(
        &mut self,
        codec: &mut WebSocketCodec,
        remaining: usize,
    ) -> Result<TransportRead, H2CornError> {
        // As in the final TCP drain, a peer that has already gone away
        // (including TLS EOF without close_notify) ends the read phase.
        read_frame_bytes(
            &mut (&mut self.reader).take(remaining as u64),
            &mut self.buffer,
            codec,
        )
        .await
        .or(Ok(TransportRead::PeerGone))
    }

    async fn finish_session(
        &mut self,
        state: &mut AcceptedWebSocketState,
    ) -> Result<(), H2CornError> {
        let Some(frame) = take_pending_close_frame(state, self.frame_buf())? else {
            debug_assert!(!state.has_queued_close());
            return Ok(());
        };
        self.send_frame(
            EncodedWebSocketFrame::Contiguous(frame),
            FrameFlushMode::Immediate,
        )
        .await?;
        Ok(())
    }

    async fn end_after_close(&mut self, budget: CloseBudget) -> Result<(), H2CornError> {
        self.closed = true;
        // A cancelled Pong write can leave a strict prefix on the wire.
        // Never try to flush or append another frame after that point.
        if !self.pending_frames.is_empty() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "closing Pong stalled").into());
        }
        linger_close(&mut self.reader, self.writer.shutdown(), budget).await?;
        Ok(())
    }
}

async fn read_frame_bytes(
    reader: &mut (impl AsyncRead + Unpin),
    buffer: &mut BytesMut,
    codec: &mut WebSocketCodec,
) -> io::Result<TransportRead> {
    if buffer.capacity() < READ_BUF_MIN_SPARE {
        buffer.reserve(READ_BUF_CAPACITY);
    }
    if reader.read_buf(buffer).await? == 0 {
        return Ok(TransportRead::PeerGone);
    }
    hand_read_buffer_to_codec(buffer, codec);
    Ok(TransportRead::Progress)
}

/// Hand the accumulated read bytes to the codec as a disjoint mutable segment.
///
/// Keeping the segment as `BytesMut` via `split()` lets the codec unmask both
/// single frames and coalesced multi-frame reads in place without copying,
/// while retaining the remaining slab capacity for subsequent reads.
fn hand_read_buffer_to_codec(buffer: &mut BytesMut, codec: &mut WebSocketCodec) {
    codec.push_mutable_segment(buffer.split());
}

pub(super) async fn handle_request<R, W>(
    context: WebSocketContext,
    key: WebSocketKey,
    reader: R,
    buffer: BytesMut,
    writer: BufWriter<W>,
) -> Result<(), H2CornError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: WriteTarget,
{
    let mut transport = H1WebSocketTransport {
        config: Arc::clone(&context.request.connection.config),
        key,
        reader,
        buffer,
        frame_buf: BytesMut::with_capacity(INITIAL_FRAME_BUF_CAPACITY),
        pending_frames: SmallVec::new(),
        // An inline H1 write can prevent the next keepalive probe. Bound
        // *inactivity* by one probe window, not the size or duration of a
        // message. Neither pings nor a timeout alone enable this limit.
        write_idle: context
            .request
            .connection
            .config
            .websocket
            .keep_alive
            .and_then(|ping| ping.interval.checked_add(ping.timeout?)),
        response: H1ResponseState::new(true),
        writer,
        closed: false,
    };
    let result = run_websocket(&mut transport, context).await;
    if transport.closed || !transport.pending_frames.is_empty() {
        return result;
    }
    super::close_connection(
        &mut transport.reader,
        &mut transport.writer,
        &transport.config,
        result,
    )
    .await
}

/// A timed-out batch may have sent a partial frame. Propagate the I/O
/// error directly: neither linger nor a Close write can safely follow it.
async fn write_websocket_frames_vectored<W>(
    writer: &mut BufWriter<W>,
    frames: &[EncodedWebSocketFrame],
    idle: Option<Duration>,
) -> Result<(), H2CornError>
where
    W: AsyncWrite + Unpin,
{
    write_with_idle_limit(idle, writer.flush()).await?;
    let mut slices = SmallVec::<[io::IoSlice<'_>; 8]>::new();
    for frame in frames {
        let (header, payload) = frame.segments();
        slices.push(io::IoSlice::new(header));
        if let Some(payload) = payload.filter(|payload| !payload.is_empty()) {
            slices.push(io::IoSlice::new(payload));
        }
    }
    write_all_vectored(writer.get_mut(), slices.as_mut_slice(), idle).await?;
    write_with_idle_limit(idle, writer.get_mut().flush()).await?;
    Ok(())
}

async fn write_websocket_accept<W>(
    writer: &mut BufWriter<W>,
    config: &ServerConfig,
    key: &[u8; WEBSOCKET_KEY_LEN],
    subprotocol: Option<&str>,
    mut headers: ResponseHeaders,
    per_message_deflate: bool,
) -> Result<(), H2CornError>
where
    W: AsyncWrite + Unpin,
{
    let mut out = HandshakeBuf::new();
    out.extend_from_slice(b"HTTP/1.1 101 Switching Protocols\r\n");
    out.extend_from_slice(b"Connection: Upgrade\r\n");
    out.extend_from_slice(b"Upgrade: websocket\r\n");
    out.extend_from_slice(b"Sec-WebSocket-Accept: ");
    out.extend_from_slice(&websocket_accept(key));
    out.extend_from_slice(b"\r\n");
    append_ws_accept_headers(&mut headers, subprotocol, per_message_deflate);
    apply_default_response_headers(&mut headers, config);
    append_header_lines(&mut out, &headers);
    out.extend_from_slice(b"\r\n");
    writer.write_all(out.as_slice()).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use bytes::Bytes;
    use tokio::io::{AsyncWrite, BufWriter};

    use super::write_websocket_frames_vectored;
    use crate::bridge::PayloadBytes;
    use crate::websocket::session::EncodedWebSocketFrame;

    #[derive(Default)]
    struct PartialVectoredWriter {
        bytes: Vec<u8>,
        vectored_calls: usize,
    }

    impl AsyncWrite for PartialVectoredWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let written = buf.len().min(3);
            self.bytes.extend_from_slice(&buf[..written]);
            Poll::Ready(Ok(written))
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            self.vectored_calls = self
                .vectored_calls
                .checked_add(1)
                .expect("fixture call count fits usize");
            let mut remaining = 3;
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

    /// The read loop hands the codec a mutable segment that unmasks in place
    /// while preserving the rolling slab's remaining capacity for later reads.
    #[test]
    fn the_read_loop_hands_the_codec_an_in_place_unmaskable_buffer() {
        let mut buffer = bytes::BytesMut::with_capacity(super::READ_BUF_CAPACITY);
        buffer.extend_from_slice(&[0x82, 0x81, 1, 2, 3, 4, 5]);
        let mut codec = crate::websocket::WebSocketCodec::default();

        super::hand_read_buffer_to_codec(&mut buffer, &mut codec);

        assert!(buffer.capacity() >= super::READ_BUF_MIN_SPARE);
        assert_eq!(
            codec.front_segment_unmasks_in_place(),
            Some(true),
            "handed segment must remain unmaskable in place"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_partial_frame_stops_at_keep_alive_deadline() {
        let (writer, mut reader) = tokio::io::duplex(1);
        let frames = [EncodedWebSocketFrame::Contiguous(Bytes::from_static(
            b"\x89\x00",
        ))];
        let deadline = tokio::time::Instant::now()
            .checked_add(std::time::Duration::from_secs(2))
            .unwrap();
        let mut writer = BufWriter::new(writer);
        let error = write_websocket_frames_vectored(
            &mut writer,
            &frames,
            Some(std::time::Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error.kind(), crate::error::ErrorKind::Io(e) if e.kind() == io::ErrorKind::TimedOut)
        );
        assert_eq!(tokio::time::Instant::now(), deadline);
        drop(writer);
        let mut bytes = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, b"\x89");
    }

    #[tokio::test(start_paused = true)]
    async fn a_reading_peer_can_take_longer_than_one_probe_window() {
        use tokio::io::AsyncReadExt as _;
        let (writer, mut reader) = tokio::io::duplex(1);
        let mut writer = BufWriter::new(writer);
        let frames = [EncodedWebSocketFrame::Contiguous(Bytes::from_static(
            b"\x82\x02ab",
        ))];
        let (sent, received) = tokio::join!(
            write_websocket_frames_vectored(
                &mut writer,
                &frames,
                Some(std::time::Duration::from_secs(2))
            ),
            async {
                let mut bytes = [0; 4];
                for byte in &mut bytes {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    *byte = reader.read_u8().await.unwrap();
                }
                bytes
            }
        );
        sent.unwrap();
        assert_eq!(&received, b"\x82\x02ab");
    }

    #[tokio::test]
    async fn h1_vectored_frames_preserve_segments_and_handle_partial_writes() {
        let payload = Bytes::from_static(b"payload");
        let payload_ptr = payload.as_ptr();
        let frames = [
            EncodedWebSocketFrame::Contiguous(Bytes::from_static(b"\x89\x00")),
            EncodedWebSocketFrame::segmented(
                crate::websocket::FrameOpcode::Binary,
                PayloadBytes::from(payload),
                false,
            ),
        ];
        assert_eq!(frames[1].segments().1.unwrap().as_ptr(), payload_ptr);

        let mut writer = BufWriter::new(PartialVectoredWriter::default());
        write_websocket_frames_vectored(&mut writer, &frames, None)
            .await
            .unwrap();

        assert_eq!(writer.get_ref().bytes, b"\x89\x00\x82\x07payload");
        assert!(writer.get_ref().vectored_calls > 1);
    }
}

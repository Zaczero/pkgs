mod connection;
mod header_encode;
mod ingress;
mod stream_state;
mod wire;

#[cfg(test)]
pub(super) use connection::tests::GatedWriter;
use smallvec::SmallVec;
use tokio::sync::oneshot;

use crate::bridge::PayloadBytes;
use crate::h2::frame::{ErrorCode, StreamId, WindowIncrement};
pub(super) use crate::h2::writer::connection::{
    H2WriterHandle, WindowOverflow, WriterState, init_writer,
};
use crate::http::response::{FileSegment, ResponseBytePermit};
use crate::http::types::{EarlyHintLinks, HttpStatusCode, ResponseHeaders, ResponseTrailers};
use crate::inline_fifo::InlineFifo;
use crate::websocket::EncodedFrameHeader;

// A two-byte empty message still owns a queue item and can own a split
// frame descriptor. Bound metadata as well as payload behind a closed window.
pub(super) const WEBSOCKET_FRAME_MIN_CHARGE: usize =
    size_of::<stream_state::BodyItem>() + size_of::<WebSocketData>();

const WRITER_CHANNEL_CAPACITY: usize = 64;
const ENCODED_HEADER_BLOCK_CAPACITY: usize = 1024;
const FRAME_BUFFER_CAPACITY: usize = 64;
const H2_WRITER_BUFFER_CAPACITY: usize = 32 * 1024;
const H2_OUTBOUND_DATA_FRAME_SIZE_TARGET: usize = 64 * 1024;
/// Per-connection payload retention limit for HTTP response bodies. One
/// oversized ASGI body may occupy the full budget; all later sends wait until
/// bytes are written or the response is dropped.
const H2_OUTBOUND_RESPONSE_BYTE_CAPACITY: u32 = 2 * 1024 * 1024;

type ResponseCloseBatch = SmallVec<[(ResponseClose, StreamId); 8]>;
pub(super) type WriterCommandBatch = InlineFifo<WriterCommand, 3>;

/// A response lifecycle transition observed by the connection owner.
///
/// Clean completion follows the transport flush. A producer failure leaves the
/// response-driving task to settle its known error; a transport abort also
/// requires connection-owned application cancellation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ResponseClose {
    Clean,
    Abort,
    ProducerFailed,
}

/// One WebSocket frame carried as a single H2 DATA payload: frame header plus
/// application bytes. `END_STREAM` is never set for this shape.
#[derive(Debug)]
pub(super) struct WebSocketData {
    header: EncodedFrameHeader,
    payload: PayloadBytes,
}

impl WebSocketData {
    pub(super) const fn new(header: EncodedFrameHeader, payload: PayloadBytes) -> Self {
        Self { header, payload }
    }

    pub(super) fn header(&self) -> &[u8] {
        self.header.as_slice()
    }

    pub(super) fn payload(&self) -> &[u8] {
        self.payload.as_ref()
    }

    pub(super) fn len(&self) -> usize {
        self.header()
            .len()
            .checked_add(self.payload.len())
            .expect("queued WebSocket frame extent fits usize")
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum WindowTarget {
    Connection,
    Stream(StreamId),
}

/// Informational blocks never end a stream or carry final response defaults.
#[derive(Debug)]
pub(super) enum Informational {
    Continue,
    EarlyHint(EarlyHintLinks),
}

#[derive(Debug)]
pub(super) enum WriterCommand {
    SendHeaders {
        stream_id: StreamId,
        status: HttpStatusCode,
        headers: ResponseHeaders,
        end_stream: bool,
    },
    SendFinal {
        stream_id: StreamId,
        status: HttpStatusCode,
        headers: ResponseHeaders,
        data: PayloadBytes,
        credit: Option<ResponseBytePermit>,
    },
    SendTrailers {
        stream_id: StreamId,
        headers: ResponseTrailers,
    },
    SendInformational {
        stream_id: StreamId,
        response: Informational,
    },
    SendData {
        stream_id: StreamId,
        data: PayloadBytes,
        credit: Option<ResponseBytePermit>,
        end_stream: bool,
    },
    SendWebSocketData {
        stream_id: StreamId,
        data: Box<WebSocketData>,
        credit: Option<ResponseBytePermit>,
    },
    BeginFile {
        stream_id: StreamId,
        written: oneshot::Sender<()>,
    },
    SendFile {
        stream_id: StreamId,
        segment: FileSegment,
        end_stream: bool,
    },
    SendReset {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    ResetStream {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    ExpandInput(StreamId),
    SendSettingsAck,
    StopRequest(StreamId),
    SendWindowUpdate {
        target: WindowTarget,
        increment: WindowIncrement,
    },
    PingAck([u8; 8]),
    Goaway {
        last_stream_id: Option<StreamId>,
        error_code: ErrorCode,
        debug: Vec<u8>,
    },
}

impl WriterCommand {
    const fn response_stream_id(&self) -> Option<StreamId> {
        match self {
            Self::ExpandInput(stream_id)
            | Self::SendHeaders { stream_id, .. }
            | Self::SendFinal { stream_id, .. }
            | Self::SendTrailers { stream_id, .. }
            | Self::SendInformational { stream_id, .. }
            | Self::SendData { stream_id, .. }
            | Self::SendWebSocketData { stream_id, .. }
            | Self::BeginFile { stream_id, .. }
            | Self::SendFile { stream_id, .. }
            | Self::ResetStream { stream_id, .. } => Some(*stream_id),
            Self::SendReset { .. }
            | Self::SendSettingsAck
            | Self::StopRequest(_)
            | Self::SendWindowUpdate { .. }
            | Self::PingAck(_)
            | Self::Goaway { .. } => None,
        }
    }
}

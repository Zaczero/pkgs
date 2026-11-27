use std::collections::VecDeque;
use std::mem;

use tokio::time::Instant;

use crate::bridge::PayloadBytes;
use crate::error::{ErrorExt as _, H2CornError, H2Error};
use crate::h2::frame::StreamId;
use crate::h2::writer::WebSocketData;
use crate::h2::{StreamMap, new_stream_map};
use crate::http::pathsend::FileStreamer;
use crate::http::response::ResponseBytePermit;
use crate::http::types::ResponseTrailers;
use crate::inline_fifo::InlineFifo;

#[derive(Debug)]
pub(super) struct PendingChunk {
    data: PendingChunkData,
    credit: Option<ResponseBytePermit>,
    offset: usize,
    pub(super) end_stream: bool,
}

#[derive(Debug)]
enum PendingChunkData {
    Plain(PayloadBytes),
    WebSocket(Box<WebSocketData>),
}

/// One item of a response body, in the order the application produced it.
///
/// Buffered chunks and file segments share a queue because
/// `http.response.zerocopysend` may be sent repeatedly and interleaved with
/// `http.response.body`: order is the contract, so a body cannot be modelled as
/// "either some chunks or one file" without losing it.
///
/// Both arms are stored inline. `FileStreamer` holds only a cursor and the
/// state of one rolling read -- its buffer is behind its own pointer -- so it is
/// *smaller* than a chunk descriptor, so it does not need a separate allocation.
#[derive(Debug)]
pub(super) enum BodyItem {
    Chunk(PendingChunk),
    File(FileStreamer),
}

// This type is stored inline two deep in every open stream. The file arm is
// *not* boxed: boxing the `FileStreamer` arm would recover only the enum
// discriminant word, at the cost of one heap allocation per segment.
//
// The queued item is one word wider than a chunk, and deliberately: it carries
// the admission credit that bounds how many descriptors a flow-controlled
// client can make an application queue. Sixteen bytes per open stream is the
// price of turning an unbounded descriptor leak into backpressure.
pub(super) type PendingBody = InlineFifo<BodyItem, 2>;

#[derive(Debug)]
pub(super) struct StreamWriteStates {
    first: Option<(StreamId, StreamWriteState)>,
    others: StreamMap<StreamWriteState>,
}

impl StreamWriteStates {
    pub(super) fn new() -> Self {
        Self {
            first: None,
            others: new_stream_map(),
        }
    }

    pub(super) fn get(&self, id: StreamId) -> Option<&StreamWriteState> {
        if let Some((first, stream)) = &self.first
            && *first == id
        {
            return Some(stream);
        }
        self.others.get(&id)
    }

    pub(super) fn get_mut(&mut self, id: StreamId) -> Option<&mut StreamWriteState> {
        if let Some((first, stream)) = &mut self.first
            && *first == id
        {
            return Some(stream);
        }
        self.others.get_mut(&id)
    }

    pub(super) fn contains_key(&self, id: StreamId) -> bool {
        self.get(id).is_some()
    }

    pub(super) fn get_or_insert_with(
        &mut self,
        id: StreamId,
        create: impl FnOnce() -> StreamWriteState,
    ) -> &mut StreamWriteState {
        if self.first.is_none() && !self.others.contains_key(&id) {
            self.first = Some((id, create()));
            return &mut self.first.as_mut().expect("stream was inserted").1;
        }
        if let Some((first, stream)) = &mut self.first
            && *first == id
        {
            return stream;
        }
        self.others.entry(id).or_insert_with(create)
    }

    pub(super) fn remove(&mut self, id: StreamId) -> Option<StreamWriteState> {
        if self.first.as_ref().is_some_and(|(first, _)| *first == id) {
            return self.first.take().map(|(_, stream)| stream);
        }
        self.others.remove(&id)
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &StreamId> {
        self.first
            .iter()
            .map(|(id, _)| id)
            .chain(self.others.keys())
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &StreamWriteState> {
        self.first
            .iter()
            .map(|(_, stream)| stream)
            .chain(self.others.values())
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut StreamWriteState> {
        self.first
            .iter_mut()
            .map(|(_, stream)| stream)
            .chain(self.others.values_mut())
    }

    pub(super) fn drain(&mut self) -> impl Iterator<Item = (StreamId, StreamWriteState)> {
        self.first.take().into_iter().chain(self.others.drain())
    }

    #[cfg(test)]
    pub(super) fn insert(&mut self, id: StreamId, value: StreamWriteState) {
        if let Some(existing) = self.get_mut(id) {
            *existing = value;
        } else {
            self.get_or_insert_with(id, || value);
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.first.is_none() && self.others.is_empty()
    }
}

#[derive(Debug)]
pub(super) struct ReadyStreamQueue {
    queue: VecDeque<StreamId>,
    unexamined: usize,
}

impl ReadyStreamQueue {
    pub(super) const fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            unexamined: 0,
        }
    }

    pub(super) fn begin_scan(&mut self) -> usize {
        if self.unexamined == 0 {
            self.restart_scan();
        }
        self.unexamined
    }

    #[expect(
        clippy::missing_const_for_fn,
        reason = "Kani 0.68's standard library lacks const VecDeque queries"
    )]
    pub(super) fn restart_scan(&mut self) {
        self.unexamined = self.queue.len();
    }

    pub(super) const fn has_unexamined(&self) -> bool {
        self.unexamined != 0
    }

    #[expect(
        clippy::missing_const_for_fn,
        reason = "Kani 0.68's standard library lacks const VecDeque queries"
    )]
    pub(super) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub(super) fn schedule(
        &mut self,
        stream: &mut StreamWriteState,
        stream_id: StreamId,
        front: bool,
    ) {
        if stream.scheduled {
            self.restart_scan();
            return;
        }
        stream.scheduled = true;
        if front {
            self.queue.push_front(stream_id);
        } else {
            self.queue.push_back(stream_id);
        }
        self.restart_scan();
    }

    pub(super) fn defer(&mut self, stream: &mut StreamWriteState, stream_id: StreamId) {
        debug_assert!(!stream.scheduled);
        stream.scheduled = true;
        self.queue.push_back(stream_id);
    }

    pub(super) fn pop_scheduled(&mut self, streams: &mut StreamWriteStates) -> Option<StreamId> {
        while self.unexamined != 0 {
            let Some(stream_id) = self.queue.pop_front() else {
                self.unexamined = 0;
                break;
            };
            self.unexamined = self
                .unexamined
                .checked_sub(1)
                .expect("ready scan has unexamined streams");
            let Some(stream) = streams.get_mut(stream_id) else {
                continue;
            };
            debug_assert!(
                stream.scheduled,
                "ready queue contains only scheduled streams"
            );
            stream.scheduled = false;
            return Some(stream_id);
        }
        None
    }

    #[cfg(test)]
    pub(super) fn iter(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.queue.iter().copied()
    }
}

#[derive(Debug)]
pub(super) enum StreamBodyState {
    Idle,
    Body(PendingBody),
}

// `Open` carries everything and the other two variants carry nothing, so
// `clippy::large_enum_variant` would flag this — but its only remedy is to box
// `body`, which puts the inline chunk queue above behind a pointer and adds a
// malloc per response.
#[expect(
    clippy::large_enum_variant,
    reason = "boxing `Open` would put the inline body queue behind a pointer and add a malloc per response"
)]
#[derive(Debug)]
pub(super) enum ResponseWriteState {
    AwaitingHeaders,
    Open {
        body: StreamBodyState,
        trailers: Option<ResponseTrailers>,
        pending_body_since: Option<Instant>,
    },
    Closed,
}

#[derive(Debug)]
pub(super) struct StreamWriteState {
    pub(super) send_window: i32,
    pub(super) timeout_response_stall: Option<std::time::Duration>,
    pub(super) scheduled: bool,
    response: ResponseWriteState,
}

impl StreamWriteState {
    pub(super) fn new(initial_window: i64) -> Self {
        Self {
            send_window: i32::try_from(initial_window)
                .expect("HTTP/2 stream send windows fit the signed 31-bit domain"),
            timeout_response_stall: None,
            scheduled: false,
            response: ResponseWriteState::AwaitingHeaders,
        }
    }

    pub(super) fn open_response(&mut self, end_stream: bool) -> Result<(), H2CornError> {
        if !matches!(self.response, ResponseWriteState::AwaitingHeaders) {
            return H2Error::ResponseHeadersAlreadySent.err();
        }
        self.response = if end_stream {
            ResponseWriteState::Closed
        } else {
            ResponseWriteState::Open {
                body: StreamBodyState::Idle,
                trailers: None,
                pending_body_since: None,
            }
        };
        Ok(())
    }

    pub(super) const fn is_closed(&self) -> bool {
        matches!(self.response, ResponseWriteState::Closed)
    }

    pub(super) fn has_pending_output(&self) -> bool {
        match &self.response {
            ResponseWriteState::Open { body, trailers, .. } => {
                body.has_pending_output() || trailers.is_some()
            },
            ResponseWriteState::AwaitingHeaders | ResponseWriteState::Closed => false,
        }
    }

    pub(super) fn can_write_without_window(&self) -> bool {
        match &self.response {
            ResponseWriteState::Open {
                body: StreamBodyState::Body(queue),
                ..
            } => match queue.front() {
                Some(BodyItem::Chunk(chunk)) => chunk.remaining_len() == 0,
                Some(BodyItem::File(file)) => file.is_drained(),
                None => false,
            },
            ResponseWriteState::AwaitingHeaders
            | ResponseWriteState::Closed
            | ResponseWriteState::Open {
                body: StreamBodyState::Idle,
                ..
            } => false,
        }
    }

    pub(super) fn take_body(&mut self) -> StreamBodyState {
        match &mut self.response {
            ResponseWriteState::Open { body, .. } if body.has_pending_output() => {
                mem::replace(body, StreamBodyState::Idle)
            },
            ResponseWriteState::Open { .. }
            | ResponseWriteState::AwaitingHeaders
            | ResponseWriteState::Closed => StreamBodyState::Idle,
        }
    }

    pub(super) fn restore_body(&mut self, body: StreamBodyState) {
        match &mut self.response {
            ResponseWriteState::Open {
                body: current,
                pending_body_since,
                ..
            } => {
                *current = body.normalized();
                if current.is_idle() {
                    *pending_body_since = None;
                } else if pending_body_since.is_none() {
                    *pending_body_since = Some(Instant::now());
                }
            },
            ResponseWriteState::AwaitingHeaders | ResponseWriteState::Closed => {},
        }
    }

    pub(super) const fn pending_body_since(&self) -> Option<Instant> {
        match &self.response {
            ResponseWriteState::Open {
                pending_body_since, ..
            } => *pending_body_since,
            ResponseWriteState::AwaitingHeaders | ResponseWriteState::Closed => None,
        }
    }

    pub(super) fn note_body_progress(&mut self, now: Instant) {
        if let ResponseWriteState::Open {
            body,
            trailers,
            pending_body_since,
        } = &mut self.response
        {
            *pending_body_since = (body.has_pending_output() || trailers.is_some()).then_some(now);
        }
    }

    pub(super) const fn take_trailers_if_body_idle(&mut self) -> Option<ResponseTrailers> {
        match &mut self.response {
            ResponseWriteState::Open { body, trailers, .. } if body.is_idle() => trailers.take(),
            ResponseWriteState::Open { .. }
            | ResponseWriteState::AwaitingHeaders
            | ResponseWriteState::Closed => None,
        }
    }

    pub(super) fn queue_trailers(&mut self, headers: ResponseTrailers) -> Result<(), H2CornError> {
        match &mut self.response {
            ResponseWriteState::AwaitingHeaders | ResponseWriteState::Closed => {
                return H2Error::ResponseTrailersOnClosedOrUnopenedStream.err();
            },
            ResponseWriteState::Open { trailers, .. } => {
                if trailers.is_some() {
                    return H2Error::ResponseTrailersAlreadySent.err();
                }
                *trailers = Some(headers);
            },
        }
        Ok(())
    }

    pub(super) fn queue_data(
        &mut self,
        data: PayloadBytes,
        credit: Option<ResponseBytePermit>,
        end_stream: bool,
    ) -> Result<(), H2CornError> {
        self.queue_chunk(PendingChunk {
            data: PendingChunkData::Plain(data),
            credit,
            offset: 0,
            end_stream,
        })
    }

    pub(super) fn queue_websocket_data(
        &mut self,
        data: Box<WebSocketData>,
        credit: Option<ResponseBytePermit>,
    ) -> Result<(), H2CornError> {
        self.queue_chunk(PendingChunk {
            data: PendingChunkData::WebSocket(data),
            credit,
            offset: 0,
            // WebSocket DATA never closes the stream; the close frame and
            // session teardown own stream end separately.
            end_stream: false,
        })
    }

    fn queue_chunk(&mut self, chunk: PendingChunk) -> Result<(), H2CornError> {
        self.queue_body_item(
            BodyItem::Chunk(chunk),
            H2Error::DataBeforeResponseHeaders,
            H2Error::DataOnClosedStream,
        )
    }

    pub(super) fn queue_file(&mut self, streamer: FileStreamer) -> Result<(), H2CornError> {
        self.queue_body_item(
            BodyItem::File(streamer),
            H2Error::PathDataBeforeResponseHeaders,
            H2Error::PathDataOnClosedStream,
        )
    }

    /// Append one item to the response body, preserving application order.
    ///
    /// There is deliberately no "already has a body" rejection here. Mixing a
    /// file with buffered chunks is exactly what `http.response.zerocopysend`
    /// is for; pathsend's own terminality is a rule about the *ASGI messages*
    /// and is enforced where those are admitted
    /// (`ResponseController::handle_pathsend`), not a second time against this
    /// server's own trusted queue.
    fn queue_body_item(
        &mut self,
        item: BodyItem,
        before_headers: H2Error,
        on_closed: H2Error,
    ) -> Result<(), H2CornError> {
        match &mut self.response {
            ResponseWriteState::AwaitingHeaders => before_headers.err(),
            ResponseWriteState::Closed => on_closed.err(),
            ResponseWriteState::Open {
                body,
                pending_body_since,
                ..
            } => {
                let was_idle = body.is_idle();
                match body {
                    StreamBodyState::Idle => {
                        let mut queue = PendingBody::new();
                        queue.push_back(item);
                        *body = StreamBodyState::Body(queue);
                    },
                    StreamBodyState::Body(queue) => queue.push_back(item),
                }
                if was_idle {
                    *pending_body_since = Some(Instant::now());
                }
                Ok(())
            },
        }
    }
}

impl StreamBodyState {
    pub(super) const fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }

    pub(super) fn has_pending_output(&self) -> bool {
        match self {
            Self::Idle => false,
            Self::Body(queue) => !queue.is_empty(),
        }
    }

    fn normalized(self) -> Self {
        match self {
            Self::Body(queue) if queue.is_empty() => Self::Idle,
            other @ (Self::Idle | Self::Body(_)) => other,
        }
    }
}

impl PendingChunk {
    pub(super) fn remaining_len(&self) -> usize {
        self.len()
            .checked_sub(self.offset)
            .expect("chunk cursor stays within its payload")
    }

    fn len(&self) -> usize {
        match &self.data {
            PendingChunkData::Plain(bytes) => bytes.len(),
            PendingChunkData::WebSocket(data) => data.len(),
        }
    }

    pub(super) fn remaining_slices(&self, additional_offset: usize, len: usize) -> (&[u8], &[u8]) {
        let offset = self
            .offset
            .checked_add(additional_offset)
            .expect("prepared offset fits chunk");
        let (first, second): (&[u8], &[u8]) = match &self.data {
            PendingChunkData::Plain(bytes) => (bytes.as_ref(), &[]),
            PendingChunkData::WebSocket(data) => (data.header(), data.payload()),
        };
        if let Some(second_offset) = offset.checked_sub(first.len()) {
            let remaining = second
                .get(second_offset..)
                .expect("chunk offset fits its two buffers");
            return (remaining.split_at(len).0, &[]);
        }
        let remaining = first.get(offset..).expect("offset is inside first buffer");
        let first_len = len.min(remaining.len());
        (
            remaining.split_at(first_len).0,
            second
                .split_at(
                    len.checked_sub(first_len)
                        .expect("first slice is bounded by requested length"),
                )
                .0,
        )
    }

    pub(super) fn consume(&mut self, len: usize) {
        debug_assert!(len <= self.remaining_len());
        self.offset = self
            .offset
            .checked_add(len)
            .expect("consumed bytes fit chunk");
        if let Some(credit) = &mut self.credit {
            credit.release_written(len);
        }
    }
}

pub(super) fn writer_stream(
    streams: &mut StreamWriteStates,
    stream_id: StreamId,
    initial_stream_send_window: i64,
) -> &mut StreamWriteState {
    streams.get_or_insert_with(stream_id, || {
        StreamWriteState::new(initial_stream_send_window)
    })
}

#[cfg(test)]
mod tests {
    use super::{ReadyStreamQueue, StreamWriteState, StreamWriteStates};
    use crate::h2::frame::StreamId;

    #[test]
    fn ready_queue_owns_schedule_membership_transitions() {
        let stream_id = StreamId::new(1).expect("test stream id is valid");
        let mut streams = StreamWriteStates::new();
        streams.insert(stream_id, StreamWriteState::new(0xFFFF));
        let mut ready = ReadyStreamQueue::new();

        ready.schedule(
            streams.get_mut(stream_id).expect("stream exists"),
            stream_id,
            false,
        );
        ready.schedule(
            streams.get_mut(stream_id).expect("stream exists"),
            stream_id,
            true,
        );
        assert_eq!(ready.iter().collect::<Vec<_>>(), [stream_id]);

        assert_eq!(ready.pop_scheduled(&mut streams), Some(stream_id));
        assert!(!streams.get(stream_id).expect("stream exists").scheduled);
        assert!(ready.is_empty());
    }
}

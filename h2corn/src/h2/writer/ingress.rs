use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore};

use crate::bridge::RequestInputShared;
use crate::error::{ErrorExt as _, H2CornError, H2Error};
use crate::h2::frame::StreamId;
use crate::h2::stream_map::InlineStreamMap;
use crate::h2::writer::{
    Informational, WRITER_CHANNEL_CAPACITY, WriterCommand, WriterCommandBatch,
};
use crate::http::app::{HttpSendBuffer, HttpSendGate, HttpSendState};
use crate::http::response::ResponseByteBudget;
use crate::inline_fifo::InlineFifo;
use crate::runtime::ApplicationFailure;

#[repr(u8)]
enum StreamGateState {
    Open = 0,
    Aborting = 1,
    Closed = 2,
}

#[derive(Debug)]
pub(super) struct StreamGate {
    stream_id: StreamId,
    state: AtomicU8,
    closed: Notify,
    ingress: Weak<WriterIngress>,
}

impl crate::runtime::InputDemand for StreamGate {
    fn start_reading(&self) {
        if let Some(ingress) = self.ingress.upgrade() {
            ingress.enqueue_once(WriterCommand::ExpandInput(self.stream_id));
        }
    }
}

impl StreamGate {
    fn is_open(&self) -> bool {
        self.state.load(Ordering::Acquire) == StreamGateState::Open as u8
    }

    fn close(&self) {
        self.state
            .store(StreamGateState::Closed as u8, Ordering::Release);
        self.closed.notify_waiters();
    }

    pub(super) fn complete(&self) -> bool {
        let complete = self
            .state
            .compare_exchange(
                StreamGateState::Open as u8,
                StreamGateState::Closed as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if complete {
            self.closed.notify_waiters();
        }
        complete
    }
}

impl ApplicationFailure for StreamGate {
    fn application_failed(&self) {
        if self
            .state
            .compare_exchange(
                StreamGateState::Open as u8,
                StreamGateState::Aborting as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return;
        }
        self.closed.notify_waiters();
        if let Some(ingress) = self.ingress.upgrade() {
            let mut queue = ingress.queue.lock();
            let WriterIngressQueue::Open(open) = &mut *queue else {
                return;
            };
            let Some(stream) = open.streams.get_mut(self.stream_id) else {
                return;
            };
            // A response-controller abort can precede driver teardown too.
            let http = stream.http.as_ref().and_then(Weak::upgrade);
            let discarded = std::mem::take(&mut stream.commands);
            open.discard_ready(self.stream_id, &discarded);
            open.aborts.push_back(self.stream_id);
            ingress.aborted.store(true, Ordering::Release);
            drop(queue);
            if let Some(http) = http {
                http.retire();
            }
            ingress.release_permits(WriterIngress::queued_permits(&discarded));
            drop(discarded);
            ingress.notify.notify_one();
        }
    }
}

#[derive(Debug)]
pub(super) struct QueuedCommandBatch {
    pub(super) commands: WriterCommandBatch,
    pub(super) permit_count: u32,
}

pub(super) type QueuedStreamCommands = InlineFifo<QueuedCommandBatch, 1>;
pub(super) type DrainedEntries = Vec<(StreamId, QueuedStreamCommands)>;

/// Drained app-write batches paired with their owning `WriterIngress` so any
/// dropped entries (on teardown, stream retirement, or error) automatically
/// return their semaphore permits.
pub(super) struct DrainedIngressWrites {
    ingress: Arc<WriterIngress>,
    entries: DrainedEntries,
}

impl DrainedIngressWrites {
    pub(super) const fn new(ingress: Arc<WriterIngress>) -> Self {
        Self {
            ingress,
            entries: Vec::new(),
        }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn take_entries(&mut self) -> DrainedEntries {
        std::mem::take(&mut self.entries)
    }

    pub(super) fn set_entries(&mut self, entries: DrainedEntries) {
        debug_assert!(self.entries.is_empty());
        self.entries = entries;
    }

    pub(super) fn clear(&mut self) {
        self.ingress.release_drained(&mut self.entries);
    }

    pub(super) fn remove_stream(&mut self, stream_id: StreamId) {
        let released: usize = self
            .entries
            .extract_if(.., |(id, _)| *id == stream_id)
            .map(|(_, commands)| WriterIngress::queued_permits(&commands))
            .sum();
        self.ingress.release_permits(released);
    }
}

impl Drop for DrainedIngressWrites {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Debug)]
struct PendingAppWrites {
    commands: QueuedStreamCommands,
    gate: Arc<StreamGate>,
    http: Option<Weak<dyn HttpSendGate>>,
}

impl PendingAppWrites {
    // Only on abort. A successful flush can precede application completion
    // (for example, trailers suppressed on the wire).
    fn abort(&self) {
        if let Some(http) = self.http.as_ref().and_then(Weak::upgrade) {
            http.retire();
        }
        self.gate.close();
    }
}

struct OpenWriterIngressQueue {
    ready_streams: VecDeque<StreamId>,
    streams: InlineStreamMap<PendingAppWrites>,
    aborts: VecDeque<StreamId>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Open lives inline inside the single connection-scoped Arc<WriterIngress>; boxing it would add an extra heap allocation per connection"
)]
enum WriterIngressQueue {
    Open(OpenWriterIngressQueue),
    Closed,
}

pub(super) struct WriterIngress {
    queue: Mutex<WriterIngressQueue>,
    pub(super) notify: Notify,
    permits: Semaphore,
    aborted: AtomicBool,
}

impl OpenWriterIngressQueue {
    // A reset can free admission while the writer is still blocked.
    // Don't accumulate one ready entry per cancelled upload.
    fn discard_ready(&mut self, stream_id: StreamId, discarded: &QueuedStreamCommands) {
        if !discarded.is_empty() {
            self.ready_streams.retain(|&id| id != stream_id);
        }
    }

    fn enqueue_batch(
        &mut self,
        stream_id: StreamId,
        batch: QueuedCommandBatch,
    ) -> Result<(), H2CornError> {
        let Some(stream) = self
            .streams
            .get_mut(stream_id)
            .filter(|stream| stream.gate.is_open())
        else {
            return H2Error::StreamChannelClosed.err();
        };
        let newly_enqueued = stream.commands.is_empty();
        stream.commands.push_back(batch);
        if newly_enqueued {
            self.ready_streams.push_back(stream_id);
        }
        Ok(())
    }

    fn drain_ready_into(&mut self, drained: &mut DrainedEntries) {
        drained.clear();
        drained.reserve(self.ready_streams.len());

        while let Some(stream_id) = self.ready_streams.pop_front() {
            let Some(stream) = self.streams.get_mut(stream_id) else {
                continue;
            };
            if stream.commands.is_empty() {
                continue;
            }
            drained.push((stream_id, std::mem::take(&mut stream.commands)));
        }
    }

    #[cfg(test)]
    const fn has_pending(&self) -> bool {
        !self.ready_streams.is_empty()
    }
}

impl WriterIngressQueue {
    #[cfg(test)]
    const fn has_pending(&self) -> bool {
        match self {
            Self::Open(queue) => queue.has_pending(),
            Self::Closed => false,
        }
    }
}

impl WriterIngress {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(WriterIngressQueue::Open(OpenWriterIngressQueue {
                ready_streams: VecDeque::new(),
                streams: InlineStreamMap::new(),
                aborts: VecDeque::new(),
            })),
            notify: Notify::new(),
            permits: Semaphore::new(WRITER_CHANNEL_CAPACITY),
            aborted: AtomicBool::new(false),
        })
    }

    fn queued_permits(commands: &QueuedStreamCommands) -> usize {
        commands
            .iter()
            .map(|batch| batch.permit_count as usize)
            .sum()
    }

    pub(super) fn release_permits(&self, count: usize) {
        if count != 0 {
            self.permits.add_permits(count);
        }
    }

    fn release_drained(&self, drained: &mut DrainedEntries) {
        let released = drained
            .drain(..)
            .map(|(_, commands)| Self::queued_permits(&commands))
            .sum();
        self.release_permits(released);
    }

    pub(super) fn register(self: &Arc<Self>, stream_id: StreamId) {
        let mut guard = self.queue.lock();
        if let WriterIngressQueue::Open(queue) = &mut *guard {
            queue
                .streams
                .get_or_insert_with(stream_id, || PendingAppWrites {
                    commands: QueuedStreamCommands::new(),
                    gate: Arc::new(StreamGate {
                        stream_id,
                        state: AtomicU8::new(StreamGateState::Open as u8),
                        closed: Notify::new(),
                        ingress: Arc::downgrade(self),
                    }),
                    http: None,
                });
        }
        drop(guard);
    }

    /// Bind both directions under the same lock as retirement. A request
    /// first polled after a reset must not start with a fresh open sender.
    pub(super) fn http_send_state(
        &self,
        stream_id: StreamId,
        input: Option<Arc<RequestInputShared>>,
        budget: ResponseByteBudget,
    ) -> (HttpSendState, HttpSendBuffer) {
        let mut guard = self.queue.lock();
        if let WriterIngressQueue::Open(queue) = &mut *guard
            && let Some(stream) = queue.streams.get_mut(stream_id)
            && stream.gate.is_open()
        {
            let (send, buffer) = HttpSendState::with_control(
                input,
                Some(budget),
                Some(Arc::clone(&stream.gate) as Arc<dyn ApplicationFailure>),
            );
            stream.http = Some(buffer.send_gate());
            return (send, buffer);
        }
        drop(guard);
        let (send, buffer) = HttpSendState::with_control(input, None, None);
        buffer.retire();
        (send, buffer)
    }

    pub(super) fn gate(&self, stream_id: StreamId) -> Option<Arc<StreamGate>> {
        match &*self.queue.lock() {
            WriterIngressQueue::Open(queue) => queue
                .streams
                .get(stream_id)
                .map(|stream| Arc::clone(&stream.gate)),
            WriterIngressQueue::Closed => None,
        }
    }

    pub(super) fn complete_stream(&self, stream_id: StreamId) -> bool {
        let mut guard = self.queue.lock();
        let WriterIngressQueue::Open(queue) = &mut *guard else {
            return false;
        };
        if !queue
            .streams
            .get(stream_id)
            .is_some_and(|stream| stream.gate.complete())
        {
            return false;
        }
        let stream = queue
            .streams
            .remove(stream_id)
            .expect("completed stream holds the queue lock");
        queue.discard_ready(stream_id, &stream.commands);
        drop(guard);
        if let Some(http) = stream.http.and_then(|gate| gate.upgrade()) {
            http.response_flushed();
        }
        let released = Self::queued_permits(&stream.commands);
        self.release_permits(released);
        true
    }

    pub(super) fn take_aborts(&self) -> VecDeque<StreamId> {
        if !self.aborted.load(Ordering::Acquire) {
            return VecDeque::new();
        }
        let mut queue = self.queue.lock();
        self.aborted.store(false, Ordering::Release);
        match &mut *queue {
            WriterIngressQueue::Open(queue) => std::mem::take(&mut queue.aborts),
            WriterIngressQueue::Closed => VecDeque::new(),
        }
    }

    /// Only contended requests need a gate lookup. A retired stream cannot
    /// wait on credit held by a sibling: teardown may itself await its reader.
    pub(super) async fn while_open<T>(
        &self,
        stream_id: StreamId,
        admission: impl Future<Output = Result<T, tokio::sync::AcquireError>>,
    ) -> Result<T, H2CornError> {
        let gate = self.gate(stream_id).ok_or(H2Error::StreamChannelClosed)?;
        let closed = gate.closed.notified();
        tokio::pin!(closed);
        closed.as_mut().enable();
        if !gate.is_open() {
            return H2Error::StreamChannelClosed.err();
        }
        tokio::select! {
            biased;
            () = &mut closed => H2Error::StreamChannelClosed.err(),
            permit = admission => permit.map_err(|_| H2Error::ConnectionWriterClosed.into()),
        }
    }

    pub(super) fn send_continue(&self, stream_id: StreamId) {
        self.enqueue_once(WriterCommand::SendInformational {
            stream_id,
            response: Informational::Continue,
        });
    }

    /// Admission and the first body read can each publish one command per
    /// stream, ordered with its app writes. Stream admission bounds these
    /// even when the socket stalls; neither needs a shared control slot or
    /// an app permit. Retirement makes a late notification obsolete.
    fn enqueue_once(&self, command: WriterCommand) {
        let stream_id = command.response_stream_id().expect("stream notification");
        let mut commands = WriterCommandBatch::new();
        commands.push_back(command);
        if self.publish(stream_id, &mut commands, 0).is_ok() {
            self.notify.notify_one();
        }
    }

    fn publish(
        &self,
        stream_id: StreamId,
        commands: &mut WriterCommandBatch,
        permit_count: u32,
    ) -> Result<(), H2CornError> {
        match &mut *self.queue.lock() {
            WriterIngressQueue::Open(queue) => queue.enqueue_batch(stream_id, QueuedCommandBatch {
                commands: std::mem::take(commands),
                permit_count,
            }),
            WriterIngressQueue::Closed => H2Error::ConnectionWriterClosed.err(),
        }
    }

    pub(super) async fn enqueue(
        &self,
        stream_id: StreamId,
        command: WriterCommand,
    ) -> Result<(), H2CornError> {
        let mut commands = WriterCommandBatch::new();
        commands.push_back(command);
        self.enqueue_batch(stream_id, &mut commands).await
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "only transfer permits after publication; a refused write must return them"
    )]
    pub(super) async fn enqueue_batch(
        &self,
        stream_id: StreamId,
        commands: &mut WriterCommandBatch,
    ) -> Result<(), H2CornError> {
        if commands.is_empty() {
            return Ok(());
        }

        let count = u32::try_from(commands.len()).expect("writer command batch length fits in u32");
        let permit = if let Ok(permit) = self.permits.try_acquire_many(count) {
            permit
        } else {
            self.while_open(stream_id, self.permits.acquire_many(count))
                .await?
        };

        self.publish(stream_id, commands, count)?;
        permit.forget();
        self.notify.notify_one();
        Ok(())
    }

    pub(super) fn drain_into(&self, drained: &mut DrainedEntries) {
        let mut queue = self.queue.lock();
        match &mut *queue {
            WriterIngressQueue::Open(queue) => queue.drain_ready_into(drained),
            WriterIngressQueue::Closed => drained.clear(),
        }
        drop(queue);
    }

    #[cfg(test)]
    pub(super) fn has_pending(&self) -> bool {
        self.queue.lock().has_pending()
    }

    pub(super) fn drop_stream(&self, stream_id: StreamId) -> bool {
        let mut guard = self.queue.lock();
        let WriterIngressQueue::Open(queue) = &mut *guard else {
            return false;
        };
        let Some(stream) = queue.streams.remove(stream_id) else {
            return false;
        };
        queue.discard_ready(stream_id, &stream.commands);
        drop(guard);
        stream.abort();
        self.release_permits(Self::queued_permits(&stream.commands));
        true
    }

    pub(super) fn close(&self) -> bool {
        let old = std::mem::replace(&mut *self.queue.lock(), WriterIngressQueue::Closed);
        if let WriterIngressQueue::Open(queue) = old {
            // Wake senders outside the ingress lock. Close every gate before
            // dropping any batch can release credit to a sibling.
            let mut released = 0_usize;
            for stream in queue.streams.values() {
                stream.abort();
                released = released
                    .checked_add(Self::queued_permits(&stream.commands))
                    .expect("released ingress permits fit usize");
            }
            self.release_permits(released);
            return true;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::task::Poll;

    use tokio::task::yield_now;

    use super::{WRITER_CHANNEL_CAPACITY, WriterIngress};
    use crate::h2::frame::StreamId;
    use crate::h2::writer::{WriterCommand, WriterCommandBatch};
    use crate::http::response::ResponseByteBudget;

    #[tokio::test]
    async fn closed_typestate_rejects_new_commands() {
        let ingress = WriterIngress::new();
        ingress.close();

        assert!(
            ingress
                .enqueue(
                    StreamId::new(1).expect("non-zero stream id"),
                    WriterCommand::StopRequest(StreamId::new(1).unwrap()),
                )
                .await
                .is_err()
        );
        assert!(!ingress.has_pending());
        drop(ingress);
    }

    #[tokio::test]
    async fn command_capacity_backpressures_and_close_releases_waiters() {
        let ingress = WriterIngress::new();
        let stream_id = StreamId::new(1).expect("non-zero stream id");
        ingress.register(stream_id);

        for _ in 0..WRITER_CHANNEL_CAPACITY {
            ingress
                .enqueue(stream_id, WriterCommand::StopRequest(stream_id))
                .await
                .expect("capacity command accepted");
        }
        assert_eq!(ingress.permits.available_permits(), 0);

        let blocked_ingress = Arc::clone(&ingress);
        let blocked = tokio::spawn(async move {
            blocked_ingress
                .enqueue(stream_id, WriterCommand::StopRequest(stream_id))
                .await
        });
        yield_now().await;
        assert!(!blocked.is_finished(), "command 65 must wait for capacity");

        ingress.close();
        assert!(
            blocked
                .await
                .expect("blocked producer task completed")
                .is_err(),
            "shutdown must reject rather than strand a blocked producer"
        );
        assert_eq!(ingress.permits.available_permits(), WRITER_CHANNEL_CAPACITY);
        assert!(!ingress.has_pending());
        drop(ingress);
    }

    #[tokio::test]
    async fn cancelling_batch_admission_preserves_the_callers_payload() {
        let ingress = WriterIngress::new();
        let stream_id = StreamId::new(1).unwrap();
        ingress.register(stream_id);
        for _ in 0..WRITER_CHANNEL_CAPACITY {
            ingress
                .enqueue(stream_id, WriterCommand::StopRequest(stream_id))
                .await
                .unwrap();
        }
        let budget = ResponseByteBudget::new(8);
        let mut commands = WriterCommandBatch::new();
        commands.push_back(WriterCommand::SendData {
            stream_id,
            data: bytes::Bytes::from_static(b"retained").into(),
            credit: budget.acquire(8).await.unwrap(),
            end_stream: true,
        });
        {
            let mut admission = std::pin::pin!(ingress.enqueue_batch(stream_id, &mut commands));
            let polled = std::future::poll_fn(|cx| {
                Poll::Ready(std::future::Future::poll(admission.as_mut(), cx))
            })
            .await;
            assert!(polled.is_pending());
        }
        assert_eq!(commands.len(), 1);
        budget.try_acquire(8).unwrap_err();
        assert_eq!(ingress.permits.available_permits(), 0);
        drop(commands);
        budget.try_acquire(8).unwrap();
        ingress.close();
        assert_eq!(ingress.permits.available_permits(), WRITER_CHANNEL_CAPACITY);
        drop(ingress);
    }

    #[tokio::test]
    async fn application_abort_bypasses_full_command_admission_and_wakes_sender() {
        use crate::runtime::ApplicationFailure as _;
        let ingress = WriterIngress::new();
        let stream_id = StreamId::new(1).unwrap();
        ingress.register(stream_id);
        for _ in 0..WRITER_CHANNEL_CAPACITY {
            ingress
                .enqueue(stream_id, WriterCommand::StopRequest(stream_id))
                .await
                .unwrap();
        }
        let waiting = tokio::spawn({
            let ingress = Arc::clone(&ingress);
            async move {
                ingress
                    .enqueue(stream_id, WriterCommand::StopRequest(stream_id))
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        let failure = ingress.gate(stream_id).unwrap();
        failure.application_failed();
        failure.application_failed();
        drop(failure);
        assert!(waiting.await.unwrap().is_err());
        assert_eq!(ingress.permits.available_permits(), WRITER_CHANNEL_CAPACITY);
        assert_eq!(ingress.take_aborts().into_iter().collect::<Vec<_>>(), vec![
            stream_id
        ]);
        assert!(ingress.take_aborts().is_empty());
        drop(ingress);
    }
}

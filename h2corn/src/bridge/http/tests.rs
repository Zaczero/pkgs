use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use bytes::{Bytes, BytesMut};
use pyo3::ffi::c_str;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use tokio::sync::{Mutex, mpsc};

use super::{
    HttpInboundEvent, HttpReceiveState, PyHttpReceive, ReceiveResolve, RequestInputShared,
    build_http_inbound_event,
};
use crate::h2::frame::{ErrorCode, StreamId};
use crate::http::app::HttpSendState;
use crate::pyloop::{ResolveOp as _, ShardHandle};
use crate::runtime::{H2InputCreditQueue, StreamInput};

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn finished_http_receive_does_not_need_a_live_pump() {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        // A transient shard owner can outlive the reader detached at shutdown.
        let shard = ShardHandle::test_stub(py);
        let (send, buffer) = HttpSendState::new();
        let receive = PyHttpReceive::new_buffered(&shard, Bytes::new(), send);
        drop(buffer);
        let globals = PyDict::new(py);
        globals.set_item("receive", Py::new(py, receive)?)?;
        py.run(
            c_str!(
                r#"
import asyncio

async def check():
    for _ in range(2):
        assert await receive() == {'type': 'http.disconnect'}

asyncio.run(check())
"#
            ),
            Some(&globals),
            None,
        )
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn http_request_event_omits_default_body_and_more_body() {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let event = build_http_inbound_event(py, HttpInboundEvent::Request {
            body: Bytes::new(),
            more_body: false,
            credit: None,
        })?
        .bind(py)
        .clone()
        .cast_into::<PyDict>()?;

        assert!(event.get_item("type")?.is_some());
        assert!(event.get_item("body")?.is_none());
        assert!(event.get_item("more_body")?.is_none());
        Ok(())
    })
    .unwrap();
}

#[rstest::rstest]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn batched_http_request_materializes_one_contiguous_python_body(
    #[values(true, false)] more_body: bool,
) {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let event = build_http_inbound_event(py, HttpInboundEvent::RequestBatch {
            bodies: vec![
                Bytes::from_static(b"segmented-"),
                Bytes::from_static(b"body"),
            ],
            body_bytes: b"segmented-body".len(),
            more_body,
            credit: None,
        })?
        .bind(py)
        .clone()
        .cast_into::<PyDict>()?;

        assert_eq!(
            event
                .get_item("body")?
                .expect("body is present")
                .extract::<Vec<u8>>()?,
            b"segmented-body"
        );
        assert_eq!(
            event
                .get_item("more_body")?
                .map(|value| value.extract::<bool>())
                .transpose()?,
            more_body.then_some(true)
        );
        Ok(())
    })
    .unwrap();
}

fn receive_state(rx: mpsc::Receiver<StreamInput>) -> HttpReceiveState {
    let disconnect = Arc::new(RequestInputShared::default());
    disconnect.bind_input(rx);
    HttpReceiveState { disconnect }
}

fn assert_released(flow: &H2InputCreditQueue, stream_id: StreamId, bytes: u32) {
    assert!(flow.has_pending(), "release must notify the connection");
    let mut released = Vec::new();
    flow.drain_into(&mut released);
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].stream_id, stream_id);
    assert_eq!(released[0].bytes.get(), bytes);
}

#[derive(Default)]
struct Observer(AtomicBool);
impl Wake for Observer {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[rstest::rstest]
#[case::still_waiting(false)]
#[case::data_received(true)]
fn response_finish_wakes_only_a_pending_receive(#[case] data_received: bool) {
    let (tx, rx) = mpsc::channel(1);
    let state = receive_state(rx);
    let signal = Arc::clone(&state.disconnect);
    let observer = Arc::new(Observer::default());
    let waker = Waker::from(Arc::clone(&observer));
    let mut cx = Context::from_waker(&waker);
    let mut pull = std::pin::pin!(state.pull());
    assert!(
        pull.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(pull.as_mut().poll(&mut cx).is_pending());
    if data_received {
        tx.try_send(StreamInput::data(Bytes::from_static(b"x")))
            .unwrap();
        assert!(observer.0.swap(false, Ordering::Relaxed));
        assert!(matches!(
            pull.as_mut().poll(&mut cx),
            Poll::Ready(HttpInboundEvent::Request { .. })
        ));
    }
    signal.finish_response();
    assert_eq!(observer.0.load(Ordering::Relaxed), !data_received);
    if !data_received {
        assert!(matches!(
            pull.as_mut().poll(&mut cx),
            Poll::Ready(HttpInboundEvent::HttpDisconnect)
        ));
    }
}

#[test]
fn response_wait_survives_receive_drop_and_releases_the_observer() {
    let input = RequestInputShared::default();
    let observer = Arc::new(Observer::default());
    let waker = Waker::from(Arc::clone(&observer));
    let cx = Context::from_waker(&waker);
    assert!(input.poll_response_finished(&cx).is_pending());
    input.retire();
    assert!(!observer.0.load(Ordering::Relaxed));
    assert!(!input.response_finished());
    input.finish_response();
    input.retire();
    assert!(observer.0.load(Ordering::Relaxed));
    assert!(input.poll_response_finished(&cx).is_ready());
    drop(waker);
    assert_eq!(Arc::strong_count(&observer), 1);
}

#[tokio::test]
async fn cancellation_of_a_later_receive_does_not_retire_the_first() {
    let signal = Arc::new(RequestInputShared::default());
    let first = signal.begin_wait().unwrap();
    let later = signal.begin_wait().unwrap();
    drop(later);
    let pending = signal.seal_receives().expect("first is still waiting");
    assert!(signal.begin_wait().is_none());
    drop(first);
    pending.wait().await;
    assert!(signal.seal_receives().is_none());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn queued_receive_counts_before_the_preceding_delivery_unlocks() {
    Python::initialize();
    Python::attach(|py| {
        let shard = ShardHandle::test_stub(py);
        let (_tx, rx) = mpsc::channel(1);
        let signal = Arc::new(RequestInputShared::default());
        let receive = PyHttpReceive::new_stream(&shard, rx, Arc::clone(&signal));
        let super::HttpReceiveKind::Stream(driver) = &receive.kind else {
            unreachable!();
        };
        // Pause the worker with an earlier event on its way to the pump.
        // Its wait guard has been released but the source lock travels with it.
        driver.shared.waiter.lock().worker_running = true;
        let delivery = driver.shared.source.try_lock().unwrap();
        let queued = receive.__call__(py).unwrap();
        signal.finish_response();
        let mut barrier = std::pin::pin!(signal.seal_receives().expect("queued receive").wait());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(barrier.as_mut().poll(&mut cx).is_pending());
        assert!(queued.call_method0("cancel").unwrap().is_truthy().unwrap());
        assert!(barrier.as_mut().poll(&mut cx).is_ready());
        drop(delivery);
        drop(receive);
    });
}

#[rstest::rstest]
#[case::peer_loss(false)]
#[case::response_finished(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn retirement_publishes_all_queued_disconnects_before_the_pump_runs(#[case] response: bool) {
    Python::initialize();
    Python::attach(|py| {
        let asyncio = py.import("asyncio").unwrap();
        let event_loop = asyncio.call_method0("new_event_loop").unwrap();
        let shard = ShardHandle::from_event_loop(py, &event_loop, crate::config::LogFormat::Text)
            .expect("test shard");
        let (tx, rx) = mpsc::channel(2);
        let signal = Arc::new(RequestInputShared::default());
        let receive = PyHttpReceive::new_stream(&shard, rx, Arc::clone(&signal));
        let super::HttpReceiveKind::Stream(driver) = &receive.kind else {
            unreachable!()
        };
        // Drive the real worker by hand, but leave the loop stopped until the
        // cancellation barrier releases. The first body is still in the pump.
        driver.shared.waiter.lock().worker_running = true;
        let mut worker = std::pin::pin!(super::run_receive_worker(Arc::clone(&driver.shared)));
        let observer = Arc::new(Observer::default());
        let waker = Waker::from(Arc::clone(&observer));
        let mut cx = Context::from_waker(&waker);
        let first = receive.__call__(py).unwrap();
        assert!(worker.as_mut().poll(&mut cx).is_pending());
        let second = receive.__call__(py).unwrap();
        let third = receive.__call__(py).unwrap();
        tx.try_send(StreamInput::data(Bytes::from_static(b"final")))
            .unwrap();
        tx.try_send(StreamInput::EndStream).unwrap();
        assert!(worker.as_mut().poll(&mut cx).is_pending());
        driver
            .shared
            .source
            .try_lock()
            .expect_err("unpublished body owns the source");
        observer.0.store(false, Ordering::Relaxed);
        if response {
            signal.finish_response();
        } else {
            signal.retire();
        }
        assert!(
            observer.0.load(Ordering::Relaxed),
            "retirement must wake the blocked worker"
        );
        let mut barrier = std::pin::pin!(signal.seal_receives().expect("queued receives").wait());
        assert!(barrier.as_mut().poll(&mut cx).is_pending());
        assert!(worker.as_mut().poll(&mut cx).is_pending());
        assert!(barrier.as_mut().poll(&mut cx).is_ready());
        let turn = asyncio.call_method1("sleep", (0,)).unwrap();
        event_loop
            .call_method1("run_until_complete", (turn,))
            .unwrap();
        for future in [first, second, third] {
            let event = future.call_method0("result").unwrap();
            assert_eq!(
                event.get_item("type").unwrap().extract::<String>().unwrap(),
                "http.disconnect"
            );
        }
        drop(receive);
        assert!(worker.as_mut().poll(&mut cx).is_ready());
        shard.detach(py);
        drop(shard);
        event_loop.call_method0("close").unwrap();
    });
}

#[test]
fn buffered_h2_input_maps_without_releasing_credit_early() {
    let flow = Arc::new(H2InputCreditQueue::default());
    let stream_id = StreamId::new(1).expect("non-zero stream id");
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(StreamInput::BufferedData {
        body: BytesMut::from(&b"coalesced-body"[..]),
        credit: Some(flow.credit(stream_id, NonZeroU32::new(14).unwrap())),
    })
    .unwrap();
    let state = receive_state(rx);

    let Some(HttpInboundEvent::Request {
        body,
        more_body: true,
        credit,
    }) = state.try_pull()
    else {
        panic!("buffered data must map to one ordinary request event");
    };
    assert_eq!(body.as_ref(), b"coalesced-body");
    assert!(!flow.has_pending(), "mapping retains the receive credit");
    drop(credit);
    assert_released(&flow, stream_id, 14);
}

#[test]
fn batched_h2_input_preserves_body_length_and_credit() {
    let flow = Arc::new(H2InputCreditQueue::default());
    let stream_id = StreamId::new(1).expect("non-zero stream id");
    let (tx, rx) = mpsc::channel(2);
    tx.try_send(StreamInput::DataBatch {
        bodies: vec![
            Bytes::from_static(b"segmented-"),
            Bytes::from_static(b"body"),
        ],
        body_bytes: b"segmented-body".len(),
        credit: Some(flow.credit(stream_id, NonZeroU32::new(14).unwrap())),
    })
    .unwrap();
    tx.try_send(StreamInput::EndStream).unwrap();
    let state = receive_state(rx);

    let Some(HttpInboundEvent::RequestBatch {
        bodies,
        body_bytes,
        more_body: false,
        credit,
    }) = state.try_pull()
    else {
        panic!("batched data must remain one batched request event");
    };
    assert_eq!(body_bytes, b"segmented-body".len());
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0].as_ref(), b"segmented-");
    assert_eq!(bodies[1].as_ref(), b"body");
    assert!(!flow.has_pending(), "mapping retains the receive credit");
    drop(credit);
    assert_released(&flow, stream_id, 14);
}

#[test]
fn terminal_input_drops_the_receiver_and_queued_owners_immediately() {
    let (tx, rx) = mpsc::channel(2);
    tx.try_send(StreamInput::Reset(ErrorCode::CANCEL)).unwrap();
    tx.try_send(StreamInput::data(bytes::Bytes::from_static(b"queued")))
        .unwrap();
    let state = receive_state(rx);

    assert!(matches!(
        state.try_pull(),
        Some(HttpInboundEvent::HttpDisconnect)
    ));
    assert!(
        tx.is_closed(),
        "terminal input must drop the receiver immediately"
    );
    assert!(state.disconnect.is_retired());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn cancelled_receive_requeue_retains_h2_credit_until_conversion() {
    let flow = Arc::new(H2InputCreditQueue::default());
    let stream_id = StreamId::new(1).unwrap();
    let (tx, rx) = mpsc::channel(2);
    tx.try_send(StreamInput::h2_data(
        Bytes::from_static(b"body"),
        flow.credit(stream_id, NonZeroU32::new(4).unwrap()),
    ))
    .unwrap();
    tx.try_send(StreamInput::EndStream).unwrap();
    let state = receive_state(rx);
    let event = state.try_pull().unwrap();
    state.requeue(event);
    assert!(!flow.has_pending(), "requeue must retain receive credit");

    let event = state
        .try_pull()
        .expect("final request replays with its EOF");
    assert!(matches!(event, HttpInboundEvent::Request {
        more_body: false,
        ..
    }));
    assert!(
        !flow.has_pending(),
        "pulling alone must retain receive credit"
    );
    Python::initialize();
    Python::attach(|py| build_http_inbound_event(py, event)).expect("event converts");
    assert_released(&flow, stream_id, 4);
    assert!(state.try_pull().is_none());
}

#[tokio::test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the guard must span conversion and a competing receive until requeue consumes it"
)]
async fn cancelled_in_flight_receive_requeues_before_a_concurrent_waiter() {
    let flow = Arc::new(H2InputCreditQueue::default());
    let stream_id = StreamId::new(1).unwrap();
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(StreamInput::h2_data(
        Bytes::from_static(b"first"),
        flow.credit(stream_id, NonZeroU32::new(5).unwrap()),
    ))
    .unwrap();
    let state = Arc::new(Mutex::new(receive_state(rx)));
    let guard = Arc::clone(&state).lock_owned().await;
    let resolution = Box::new(ReceiveResolve {
        event: guard.pull().await,
        guard,
    });
    assert!(!flow.has_pending(), "consumption alone retains H2 credit");
    Python::initialize();
    Python::attach(|py| resolution.convert(py)).expect("event converts before publication");
    assert!(
        !flow.has_pending(),
        "unpublished conversion retains H2 credit"
    );

    tx.try_send(StreamInput::data(Bytes::from_static(b"second")))
        .unwrap();
    let mut waiter = std::pin::pin!(async { state.lock().await.pull().await });
    assert!(
        waiter
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(tx.capacity(), 0, "the next event remains queued");

    // Cancellation wins after conversion but before the loop publishes it.
    resolution.requeue();
    let first = waiter.await;
    assert_eq!(tx.capacity(), 0, "replay did not consume the next event");
    let HttpInboundEvent::Request { body, .. } = &first else {
        panic!("the first request event is preserved")
    };
    assert_eq!(body.as_ref(), b"first");
    assert!(!flow.has_pending(), "requeue still retains H2 credit");
    Python::attach(|py| build_http_inbound_event(py, first)).expect("the requeued event converts");
    assert_released(&flow, stream_id, 5);
    assert!(matches!(
        state.lock().await.try_pull(),
        Some(HttpInboundEvent::Request { body, .. }) if body.as_ref() == b"second"
    ));
    assert!(!flow.has_pending());
}

#[rstest::rstest]
#[case::cancel_before_retire(true)]
#[case::cancel_after_retire(false)]
fn input_retirement_releases_queued_and_compensated_credit_once(#[case] cancel_first: bool) {
    let flow = Arc::new(H2InputCreditQueue::default());
    let id = StreamId::new(1).unwrap();
    let (tx, rx) = mpsc::channel(1);
    let send = |body: &'static [u8]| {
        tx.try_send(StreamInput::h2_data(
            Bytes::from_static(body),
            flow.credit(id, NonZeroU32::new(body.len() as u32).unwrap()),
        ))
        .unwrap();
    };
    let source = receive_state(rx);
    let signal = Arc::clone(&source.disconnect);
    send(b"first");
    let raw = source.try_pull().unwrap();
    send(b"second"); // Still queued, not coalesced with the first event.
    if cancel_first {
        source.requeue(raw);
        assert!(!flow.has_pending());
        signal.retire();
    } else {
        signal.retire();
        source.requeue(raw);
    }
    assert!(tx.is_closed());

    // The application can keep receive alive without ever calling it again.
    assert_released(&flow, id, 11);
    signal.retire();
    assert!(matches!(
        source.try_pull(),
        Some(HttpInboundEvent::HttpDisconnect)
    ));
    drop(source);
    assert!(!flow.has_pending());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn retirement_supersedes_body_awaiting_pump_delivery() {
    let flow = Arc::new(H2InputCreditQueue::default());
    let stream_id = StreamId::new(1).unwrap();
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(StreamInput::h2_data(
        Bytes::from_static(b"x"),
        flow.credit(stream_id, NonZeroU32::MIN),
    ))
    .unwrap();
    let state = receive_state(rx);
    let signal = Arc::clone(&state.disconnect);
    let delivery = {
        let guard = Arc::new(Mutex::new(state)).try_lock_owned().unwrap();
        ReceiveResolve {
            event: guard.try_pull().unwrap(),
            guard,
        }
    };
    signal.retire();
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let event = delivery.convert(py)?;
        assert_eq!(
            event.bind(py).get_item("type")?.extract::<String>()?,
            "http.disconnect"
        );
        Ok(())
    })
    .unwrap();
    assert!(!flow.has_pending());
    drop(delivery);
    assert_released(&flow, stream_id, 1);
}

#[test]
fn try_pull_coalesces_consecutive_data_chunks_until_end_stream() {
    let flow = Arc::new(H2InputCreditQueue::default());
    let id = StreamId::new(1).unwrap();
    let (tx, rx) = mpsc::channel(4);
    for chunk in [b"hello ".as_slice(), b"world".as_slice()] {
        tx.try_send(StreamInput::h2_data(
            Bytes::copy_from_slice(chunk),
            flow.credit(id, NonZeroU32::new(chunk.len() as u32).unwrap()),
        ))
        .unwrap();
    }
    tx.try_send(StreamInput::EndStream).unwrap();
    let state = receive_state(rx);

    let Some(HttpInboundEvent::RequestBatch {
        bodies,
        body_bytes,
        more_body: false,
        credit,
    }) = state.try_pull()
    else {
        panic!("consecutive data chunks should coalesce into RequestBatch");
    };
    assert_eq!(body_bytes, 11);
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0].as_ref(), b"hello ");
    assert_eq!(bodies[1].as_ref(), b"world");
    drop(credit);

    let mut released = Vec::new();
    flow.drain_into(&mut released);
    assert_eq!(
        released.iter().map(|c| c.bytes.get()).sum::<u32>(),
        11,
        "merged credit must cover all coalesced chunks"
    );

    assert!(state.try_pull().is_none());
}

#[test]
fn ready_end_stream_finishes_a_full_chunk_without_an_empty_receive() {
    let (tx, rx) = mpsc::channel(2);
    let chunk = Bytes::from(vec![b'a'; 64 * 1024]);
    tx.try_send(StreamInput::data(chunk.clone())).unwrap();
    tx.try_send(StreamInput::EndStream).unwrap();
    let state = receive_state(rx);
    assert!(matches!(
        state.try_pull(),
        Some(HttpInboundEvent::Request { body, more_body: false, .. }) if body == chunk
    ));
    assert!(state.try_pull().is_none(), "EOF is not a disconnect");
}

#[test]
fn try_pull_coalescing_caps_at_64kib_and_preserves_overflow() {
    let (tx, rx) = mpsc::channel(4);
    let chunk = Bytes::from(vec![b'a'; 40 * 1024]);
    tx.try_send(StreamInput::data(chunk.clone())).unwrap();
    tx.try_send(StreamInput::data(chunk)).unwrap();
    let state = receive_state(rx);

    let Some(HttpInboundEvent::Request {
        body,
        more_body: true,
        ..
    }) = state.try_pull()
    else {
        panic!("overflowing second chunk should leave first chunk single");
    };
    assert_eq!(body.len(), 40 * 1024);

    let Some(HttpInboundEvent::Request {
        body,
        more_body: true,
        ..
    }) = state.try_pull()
    else {
        panic!("overflow chunk stored in pending must be returned next");
    };
    assert_eq!(body.len(), 40 * 1024);
}

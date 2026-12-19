use super::*;

#[test]
fn caught_panic_emits_fault_before_wait() {
    let (sender, receiver) = mpsc::sync_channel(1);
    let waiter = spawn_capture_waiter(0, sender, "waiter-panic", CaptureOptions {
        fault: Some(CaptureFault::ChildWaiterPanic),
    })
    .expect("spawn pure injected waiter");
    let event = receiver.recv();
    let joined = waiter.join();
    assert!(
        matches!(event, Ok(CaptureEvent::WorkerPanicked(_))),
        "caught panic must emit a typed waiter cause before any child wait: event={event:?}, join={joined:?}"
    );
    joined.expect("caught waiter panic must not escape the worker");
}

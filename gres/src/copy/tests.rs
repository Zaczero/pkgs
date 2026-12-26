//! Cancellation before a COPY frame starts is different from abandoning a partial frame.
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};
use tokio::sync::oneshot;

use super::*;
use crate::wire::packet;

async fn start_input() -> (Wire, DuplexStream) {
    let (local, mut peer) = tokio::io::duplex(256);
    for (tag, body) in [
        (b'1', b"".as_slice()),
        (b't', b"\0\0"),
        (b'n', b""),
        (b'2', b""),
        (b'G', b"\0\0\x01\0\0"),
    ] {
        peer.write_all(&packet(Some(tag), &[body]).unwrap())
            .await
            .unwrap();
    }
    (Wire::new(Box::new(local), None), peer)
}

fn sender(sink: CopyInput) -> mpsc::Sender<Input> {
    match sink.0 {
        CopyInputKind::Tokio(tx) => tx,
        #[cfg(unix)]
        CopyInputKind::Direct(_) => panic!("expected a worker-owned COPY"),
    }
}

async fn expect(peer: &mut DuplexStream, tags: &[u8]) {
    for &tag in tags {
        assert_eq!(peer.read_u8().await.unwrap(), tag);
        let len = peer.read_u32().await.unwrap().checked_sub(4).unwrap();
        assert!(len < 256);
        peer.read_exact(&mut vec![0; len as usize]).await.unwrap();
    }
}

#[tokio::test]
async fn abort_can_follow_a_cancelled_queued_write() {
    let (mut wire, mut peer) = start_input().await;
    let (ready, rx) = oneshot::channel();
    let (_stop, mut shutdown) = watch::channel(false);
    let worker = receive(&mut wire, "COPY t FROM STDIN", None, ready, &mut shutdown);
    tokio::pin!(worker);
    let sink = tokio::select! { biased; _ = &mut worker => panic!(), r = rx => sender(r.unwrap().unwrap()) };
    expect(&mut peer, b"PDHBEH").await;

    // The writer's waiter has gone, but the worker hasn't dequeued the payload yet.
    let (write, ack) = oneshot::channel();
    sink.try_send(Input::Data(Payload::Native(vec![1]), write))
        .unwrap();
    drop(ack);
    let (abort, result) = oneshot::channel();
    sink.try_send(Input::End(true, abort)).unwrap();
    let server = async {
        // No CopyData, no CopyDone: just CopyFail followed by Sync.
        expect(&mut peer, b"fS").await;
        for (tag, body) in [(b'E', b"C57014\0Mstopped\0\0".as_slice()), (b'Z', b"I")] {
            peer.write_all(&packet(Some(tag), &[body]).unwrap())
                .await
                .unwrap();
        }
    };
    let (next, ()) = tokio::join!(worker, server);
    assert!(matches!(next, Next::Ready));
    assert!(
        matches!(result.await.unwrap(), Err((Failure::Server {code, ..},true)) if code=="57014")
    );
}

#[tokio::test]
async fn abandoned_finish_does_not_return_an_open_copy_to_the_session() {
    let (mut wire, _peer) = start_input().await;
    let (ready, rx) = oneshot::channel();
    let (_stop, mut shutdown) = watch::channel(false);
    let worker = receive(&mut wire, "COPY t FROM STDIN", None, ready, &mut shutdown);
    tokio::pin!(worker);
    let sink = tokio::select! { biased; _ = &mut worker => panic!(), r = rx => sender(r.unwrap().unwrap()) };
    let (end, result) = oneshot::channel();
    sink.try_send(Input::End(false, end)).unwrap();
    drop(result);
    assert!(!matches!(worker.await, Next::Ready));
}

#[tokio::test]
async fn interrupted_frame_cannot_be_followed_by_an_abort() {
    let (mut wire, mut peer) = start_input().await;
    let (ready, rx) = oneshot::channel();
    let (_stop, mut shutdown) = watch::channel(false);
    let worker = receive(&mut wire, "COPY t FROM STDIN", None, ready, &mut shutdown);
    tokio::pin!(worker);
    let sink = tokio::select! { biased; _ = &mut worker => panic!(), r = rx => sender(r.unwrap().unwrap()) };
    expect(&mut peer, b"PDHBEH").await;
    let (write, ack) = oneshot::channel();
    sink.try_send(Input::Data(Payload::Native(vec![1; 1024]), write))
        .unwrap();
    tokio::select! { biased; _ = &mut worker => panic!(), r = peer.read_u8() => assert_eq!(r.unwrap(), b'd') };
    drop(ack);
    let (abort, result) = oneshot::channel();
    sink.try_send(Input::End(true, abort)).unwrap();
    assert!(!matches!(worker.await, Next::Ready));
    result.await.unwrap_err();
}

#[tokio::test]
async fn server_rejection_survives_an_undeliverable_write_reply() {
    let (sender, mut input) = mpsc::channel(2);
    let (_stop, mut shutdown) = watch::channel(false);
    let (write, ack) = oneshot::channel();
    sender
        .try_send(Input::Data(Payload::Native(vec![1]), write))
        .unwrap();
    drop(ack);
    let (abort, result) = oneshot::channel();
    sender.try_send(Input::End(true, abort)).unwrap();
    let failure = Failure::server(b"C23505\0Mduplicate\0\0").unwrap();
    let next = deliver_rejection(failure, &mut input, &mut shutdown).await;
    drop(input);
    assert!(matches!(next, Next::Ready));
    assert!(
        matches!(result.await.unwrap(), Err((Failure::Server {code, ..},true)) if code=="23505")
    );
}

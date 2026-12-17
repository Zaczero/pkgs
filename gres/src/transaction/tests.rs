//! Transaction evidence must survive caller interruption, but a successful
//! command alone is not proof the session can be used again.
use std::sync::Arc;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::{oneshot, watch};

use super::*;
use crate::wire::Observation;

async fn peer(tags: &[&str], status: u8) -> Wire {
    let (client, mut server) = tokio::io::duplex(256);
    for tag in tags {
        server
            .write_all(&packet(Some(b'C'), &[tag.as_bytes(), b"\0"]).unwrap())
            .await
            .unwrap();
    }
    server
        .write_all(&packet(Some(b'Z'), &[&[status]]).unwrap())
        .await
        .unwrap();
    Wire::new(Box::new(client), Some(Arc::new(Observation::new(false))))
}

#[tokio::test]
async fn body_requires_exact_start_and_live_transaction() {
    let root = TransactionControl::with_start(Start::Begin);
    for (tags, status) in [
        (&["BEGIN"][..], b'I'),
        (&["BEGIN"], b'E'),
        (&["SELECT 1"], b'T'),
        (&["BEGIN", "BEGIN"], b'T'),
        (&[], b'T'),
    ] {
        let mut wire = peer(tags, status).await;
        assert!(matches!(
            root.receive(&mut wire, Command::Begin(BEGIN)).await,
            Err(Failure::Protocol(_))
        ));
    }
    let mut wire = peer(&["BEGIN"], b'T').await;
    root.receive(&mut wire, Command::Begin(BEGIN))
        .await
        .unwrap();
    assert!(wire.in_transaction());
}

#[tokio::test]
async fn nested_undo_requires_both_tags_and_resets_the_parent_watch() {
    for (tags, status, receipt) in [
        (&["ROLLBACK"][..], b'T', Some("rolled_back")),
        (&["RELEASE"], b'T', None),
        (&["ROLLBACK", "RELEASE"], b'E', Some("rolled_back")),
    ] {
        let child = TransactionControl::savepoint();
        let mut wire = peer(tags, status).await;
        assert!(matches!(
            child.receive(&mut wire, Command::RollbackTo).await,
            Err(Failure::Protocol(_))
        ));
        assert_eq!(child.outcome(), receipt);
    }
    let child = TransactionControl::savepoint();
    let mut wire = peer(&["ROLLBACK", "RELEASE"], b'T').await;
    child.receive(&mut wire, Command::RollbackTo).await.unwrap();
    assert_eq!(child.outcome(), Some("rolled_back"));
    assert_eq!(wire.session_observation().finish(), None);
}

#[tokio::test]
async fn cancelled_before_admission_is_distinct_from_interrupted_flush() {
    let (client, mut server) = tokio::io::duplex(1);
    let observation = Arc::new(Observation::new(false));
    let mut wire = Wire::new(Box::new(client), Some(Arc::clone(&observation)));
    let root = TransactionControl::with_start(Start::Begin);
    observation.stop_operation();
    assert!(matches!(
        root.execute(&mut wire, Action::Commit).await,
        Err((Failure::Interface(_), false))
    ));
    assert!(!observation.possibly_sent());
    assert!(!root.flushed());
    observation.begin_operation();
    let (reply, waiter) = oneshot::channel();
    let (_stop, mut shutdown) = watch::channel(false);
    {
        let work = crate::supervisor::transaction(
            &mut wire,
            &root,
            Action::Commit,
            reply,
            &mut shutdown,
            std::time::Duration::from_secs(1),
        );
        tokio::pin!(work);
        // The socket becomes writable as the caller disappears. Transfer
        // the already polled exchange, not just its interrupted send future.
        tokio::select! {
            biased;
            _ = &mut work => panic!("completed early"),
            byte = server.read_u8() => assert_eq!(byte.unwrap(), b'Q'),
        }
        drop(waiter);
        assert!(matches!(work.await, crate::supervisor::Next::Retire));
    }
    assert!(observation.possibly_sent());
    assert!(!root.flushed());
    assert_eq!(root.outcome(), None);
    drop(wire);
    assert_eq!(server.read(&mut [0]).await.unwrap(), 0);
}

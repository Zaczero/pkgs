use super::*;

#[test]
fn owner_operation_completes_while_another_thread_retains_records() {
    use std::sync::mpsc;
    use std::time::Duration;

    let owner = SemanticStoreOwner::new();
    let (retained_tx, retained_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let first_owner = owner.clone();
    let first = std::thread::spawn(move || {
        let type_id = first_owner.intern_type(Type::Null);
        let record = first_owner
            .records()
            .type_record(type_id)
            .expect("type record");
        retained_tx.send(()).expect("signal retained record");
        release_rx.recv().expect("release retained record");
        assert!(matches!(&*record, Type::Null));
        first_owner.intern_constant(ConstantValue::Bool(false))
    });
    retained_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first operation retains an immutable record");

    let second_owner = owner.clone();
    let (finished_tx, finished_rx) = mpsc::channel();
    let second = std::thread::spawn(move || {
        let id = second_owner.intern_constant(ConstantValue::Integer(BigInt::from(73)));
        finished_tx.send(id).expect("report insertion");
    });
    let value = finished_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("peer owner operation completes while record is retained");
    assert_eq!(
        owner.records().constant_record(value).as_deref(),
        Some(&ConstantValue::Integer(BigInt::from(73)))
    );

    release_tx.send(()).expect("release first operation");
    let _ = first.join().expect("first operation completes");
    second.join().expect("second operation completes");
}

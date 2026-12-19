use super::*;

#[test]
fn nested_live_aggregate_read_reports_both_acquisition_sites() {
    let first_owner = SemanticStoreOwner::new();
    let other_owner = SemanticStoreOwner::new();
    let aggregate = first_owner.declare_aggregate(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Locked_Record".into(),
        source_fingerprint: 1,
    });
    let first = first_owner.read();
    let second = other_owner.read();
    assert_ne!(first.owner_id(), second.owner_id());
    drop(second);
    drop(first);

    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _read = first_owner.read();
        let records = first_owner.records();
        let _ = records.aggregate_record(aggregate);
    }))
    .expect_err("nested acquisition of one owner must fail immediately");
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&'static str>().copied())
        .expect("re-entry panic message");
    assert!(message.contains("re-entered live semantic store owner"));
    assert!(message.contains("reentry_tests.rs:"), "{message}");
    assert!(message.contains("store_owner.rs:"), "{message}");
}

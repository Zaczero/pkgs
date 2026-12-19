#![forbid(unsafe_code)]

use jai_engine::{
    CompilerIntrinsicRequest as Request, CompilerOperationOutcome as Outcome,
    CompilerOperationReply as Reply, OperationCommitReceiptKind, WorkspaceError, WorkspaceStore,
};

#[test]
fn committed_operation_requires_its_publishing_store_to_extract_the_reply() {
    let mut publisher = WorkspaceStore::new();
    let foreign = WorkspaceStore::new();
    let workspace = publisher.create("publication-owner").unwrap();
    let mut prepared = publisher
        .prepare_operation(Request::GetBuildOptions { workspace })
        .unwrap();
    let Outcome::Reply(committed) = publisher.commit_operation(&mut prepared).unwrap() else {
        panic!("build-options read must commit");
    };

    assert!(committed.validate_for(&publisher).is_ok());
    assert!(matches!(
        committed.clone().into_parts_for(&foreign),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    let (reply, receipt) = committed.into_parts_for(&publisher).unwrap();
    assert!(matches!(reply, Reply::BuildOptions { .. }));
    assert!(matches!(
        receipt.kind_for(&publisher).unwrap(),
        OperationCommitReceiptKind::Read(_)
    ));
    assert!(matches!(
        receipt.kind_for(&foreign),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
}

//! Compiler reply serialization preserves user-versus-internal classification.
use super::*;

#[test]
fn retained_user_and_internal_failures_keep_their_classification() {
    for (fault, expected) in [
        (
            Fault::compiler_input("workspace handle 73 is invalid"),
            crate::machine::FaultKind::ProgramBehavior(
                crate::machine::ProgramBehaviorKind::CompilerInput,
            ),
        ),
        (
            Fault::new("private reply product mismatch"),
            crate::machine::FaultKind::Execution,
        ),
    ] {
        let request = WorkspaceRequest::new(
            WorkspaceRequestIdentity {
                workspace_store: None,
                workspace: None,
                executable: None,
                source_owner: Some(jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(
                    39,
                ))),
                activation: ActivationIdentity::fresh(),
                operation: 1,
                source_span: None,
                source_origin: None,
                report_source: None,
            },
            WorkspaceOperation::BuildOptions { workspace: 73 },
        );
        let replay = request.clone();
        assert!(request.begin().unwrap().is_none());
        request
            .finish(Err(WorkspaceFailure::from_fault(&fault)))
            .unwrap();
        let restored = replay.begin().unwrap().unwrap().unwrap_err().into_fault();
        assert_eq!(restored.kind, expected);
        assert_eq!(restored.message, fault.message);
    }
}

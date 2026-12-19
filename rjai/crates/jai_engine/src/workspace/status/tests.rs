use super::*;
use crate::{
    CompilerIntrinsicRequest, CompilerOperationOutcome, CompilerReportMode,
    PreparedActiveMessageWait, WorkspacePhase,
};

fn report(
    store: &mut WorkspaceStore,
    workspace: WorkspaceHandle,
    text: &str,
    mode: CompilerReportMode,
) {
    let mut draft = store
        .prepare_operation(CompilerIntrinsicRequest::Report {
            workspace,
            message: text.into(),
            location: None,
            execution_source: None,
            mode,
        })
        .unwrap();
    assert!(matches!(
        store.commit_operation(&mut draft).unwrap(),
        CompilerOperationOutcome::Reply(_)
    ));
}

fn configure_no_output(store: &mut WorkspaceStore, workspace: WorkspaceHandle) {
    let mut options = store.options(workspace).unwrap();
    options.do_output = false;
    options.output_type = crate::OutputType::NO_OUTPUT;
    store.set_options(workspace, options).unwrap();
}

#[test]
fn destroyed_unacknowledged_error_retains_only_its_failure_outcome() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("destroyed-unacknowledged").unwrap();
    configure_no_output(&mut store, workspace);
    report(
        &mut store,
        workspace,
        "unacknowledged continuable error",
        CompilerReportMode::ErrorContinuable,
    );

    store.destroy(workspace).unwrap();

    assert!(store.compiler_status(workspace).is_err());
    assert_eq!(store.retired_workspace_failures(), &[
        crate::RetiredWorkspaceFailure {
            workspace,
            compiler_status_failed: true,
            requested_product_failed: false,
        }
    ]);
    assert!(
        store
            .observation_receipt()
            .has_errors()
            .expect("destroyed workspace diagnostics remain retained")
    );
}

#[test]
fn acknowledged_error_destroys_to_diagnostics_without_a_failure_outcome() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("destroyed-acknowledged").unwrap();
    configure_no_output(&mut store, workspace);
    report(
        &mut store,
        workspace,
        "acknowledged continuable error",
        CompilerReportMode::ErrorContinuable,
    );
    store
        .set_workspace_status(workspace, CompilerWorkspaceStatus::Ok)
        .unwrap();

    store.destroy(workspace).unwrap();

    assert!(store.retired_workspace_failures().is_empty());
    assert!(
        store
            .observation_receipt()
            .has_errors()
            .expect("acknowledgment preserves diagnostic history")
    );
}

#[test]
fn an_unrelated_ok_workspace_cannot_acknowledge_a_retired_failure() {
    let mut store = WorkspaceStore::new();
    let failed = store.create("failed-child").unwrap();
    configure_no_output(&mut store, failed);
    report(
        &mut store,
        failed,
        "failed child remains unacknowledged",
        CompilerReportMode::ErrorContinuable,
    );
    store.destroy(failed).unwrap();

    let unrelated = store.create("unrelated-child").unwrap();
    configure_no_output(&mut store, unrelated);
    store
        .set_workspace_status(unrelated, CompilerWorkspaceStatus::Ok)
        .unwrap();
    store.destroy(unrelated).unwrap();

    assert_ne!(failed, unrelated);
    assert!(
        store
            .set_workspace_status(failed, CompilerWorkspaceStatus::Ok)
            .is_err(),
        "a retired generation cannot acknowledge its retained failure"
    );
    assert_eq!(store.retired_workspace_failures(), &[
        crate::RetiredWorkspaceFailure {
            workspace: failed,
            compiler_status_failed: true,
            requested_product_failed: false,
        }
    ]);
}

#[test]
fn ok_status_cannot_rescue_a_destroyed_failed_requested_product() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("failed-native-product").unwrap();
    store.publish_failure(workspace, "linker failed").unwrap();
    store
        .set_workspace_status(workspace, CompilerWorkspaceStatus::Ok)
        .unwrap();

    store.destroy(workspace).unwrap();

    assert_eq!(store.retired_workspace_failures(), &[
        crate::RetiredWorkspaceFailure {
            workspace,
            compiler_status_failed: false,
            requested_product_failed: true,
        }
    ]);
}

#[test]
fn compiler_status_acknowledges_errors_without_erasing_observations() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("acknowledgment").unwrap();
    store.begin_intercept_with_flags(workspace, 0).unwrap();
    for text in ["first error", "second error"] {
        report(
            &mut store,
            workspace,
            text,
            CompilerReportMode::ErrorContinuable,
        );
    }
    let before = store.observation_receipt();
    assert_eq!(
        store.compiler_status(workspace).unwrap(),
        CompilerWorkspaceStatus::Failed
    );
    store
        .set_workspace_status(workspace, CompilerWorkspaceStatus::Ok)
        .unwrap();
    assert_eq!(
        store.compiler_status(workspace).unwrap(),
        CompilerWorkspaceStatus::Ok
    );
    assert_eq!(store.observation_receipt(), before);
    report(
        &mut store,
        workspace,
        "new error",
        CompilerReportMode::ErrorContinuable,
    );
    assert_eq!(
        store.compiler_status(workspace).unwrap(),
        CompilerWorkspaceStatus::Failed
    );
    let projection = store.observation_receipt().materialize().unwrap();
    assert_eq!(
        projection
            .reports
            .iter()
            .map(|report| report.record.diagnostic.message.as_str())
            .collect::<Vec<_>>(),
        ["first error", "second error", "new error"]
    );
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Created);
    assert!(matches!(
        store.prepare_active_message_wait().unwrap(),
        PreparedActiveMessageWait::Pending(_)
    ));
}

#[test]
fn compiler_status_failed_has_no_diagnostic_event_or_phase_effect() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("explicit status").unwrap();
    let messages = store.messages(workspace).unwrap().to_vec();
    let receipt = store.observation_receipt();
    store
        .set_workspace_status(workspace, CompilerWorkspaceStatus::Failed)
        .unwrap();
    assert_eq!(
        store.compiler_status(workspace).unwrap(),
        CompilerWorkspaceStatus::Failed
    );
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Created);
    assert_eq!(store.messages(workspace).unwrap(), messages);
    assert_eq!(store.observation_receipt(), receipt);
}

#[test]
fn compiler_status_prepared_write_refuses_changed_status_without_consuming_draft() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("status refusal").unwrap();
    let mut draft = store
        .prepare_operation(CompilerIntrinsicRequest::SetWorkspaceStatus {
            workspace,
            status: CompilerWorkspaceStatus::Ok,
        })
        .unwrap();
    report(
        &mut store,
        workspace,
        "later error",
        CompilerReportMode::ErrorContinuable,
    );
    assert!(store.commit_operation(&mut draft).is_err());
    assert!(store.commit_operation(&mut draft).is_err());
    assert_eq!(
        store.compiler_status(workspace).unwrap(),
        CompilerWorkspaceStatus::Failed
    );
    assert_eq!(store.observation_receipt().end(), 1);
}

#[test]
fn compiler_status_acknowledgment_preserves_failed_product_and_terminal_null() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("failed product").unwrap();
    store.begin_intercept_with_flags(workspace, 0).unwrap();
    store
        .publish_failure(workspace, "native link failed")
        .unwrap();
    while let PreparedActiveMessageWait::Message(delivery) =
        store.prepare_active_message_wait().unwrap()
    {
        let (commit, _) = (*delivery).into_parts();
        store.admit_message_delivery(&commit).unwrap().commit();
    }
    let mut null = store.prepare_active_compiler_message().unwrap();
    let before = store.messages(workspace).unwrap().to_vec();
    store
        .set_workspace_status(workspace, CompilerWorkspaceStatus::Ok)
        .unwrap();
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Failed);
    assert_eq!(store.messages(workspace).unwrap(), before);
    assert!(matches!(
        store.prepare_active_message_wait().unwrap(),
        PreparedActiveMessageWait::Closed(_)
    ));
    let observation = null.message_observation().unwrap().unwrap();
    assert!(
        store
            .admit_compiler_message_observation(&observation)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.commit_operation(&mut null).unwrap(),
        CompilerOperationOutcome::Reply(_)
    ));
    assert!(store.advance(workspace, WorkspacePhase::Complete).is_err());
}

#[test]
fn compiler_status_completion_uses_current_status_not_historical_error_log() {
    for acknowledged in [false, true] {
        let mut store = WorkspaceStore::new();
        let workspace = store.create("status-only completion").unwrap();
        store.open_sources(workspace).unwrap();
        store.ready_target(workspace).unwrap();
        report(
            &mut store,
            workspace,
            "continuable",
            CompilerReportMode::ErrorContinuable,
        );
        if acknowledged {
            store
                .set_workspace_status(workspace, CompilerWorkspaceStatus::Ok)
                .unwrap();
        }
        store.complete_without_link(workspace).unwrap();
        assert_eq!(
            store.phase(workspace).unwrap(),
            if acknowledged {
                WorkspacePhase::Complete
            } else {
                WorkspacePhase::Failed
            }
        );
        assert!(store.observation_receipt().has_errors().unwrap());
    }
}

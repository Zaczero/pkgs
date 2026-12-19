use jai_comptime_protocol::CompilerMessageKind;

use super::*;
use crate::{
    CompilerIntrinsicRequest, CompilerMessageObservation, CompilerOperationOutcome,
    CompilerReportMode,
};

fn report(
    store: &mut WorkspaceStore,
    workspace: WorkspaceHandle,
    mode: CompilerReportMode,
    text: &str,
) {
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::Report {
            workspace,
            message: text.into(),
            location: None,
            execution_source: None,
            mode,
        })
        .unwrap();
    assert!(matches!(
        store.commit_operation(&mut prepared).unwrap(),
        CompilerOperationOutcome::Reply(_)
    ));
}

#[test]
fn private_reports_leave_public_wait_pending_until_an_eligible_event() {
    for flags in [0, 1, 2, 4, 8, 16, 31] {
        let mut store = WorkspaceStore::new();
        let workspace = store.create("private-reports").unwrap();
        let intercept = store.begin_intercept_with_flags(workspace, flags).unwrap();
        let initial_cursor = store.intercept(intercept).unwrap().cursor;
        report(
            &mut store,
            workspace,
            CompilerReportMode::Info,
            "first info",
        );
        report(
            &mut store,
            workspace,
            CompilerReportMode::Warning,
            "second warning",
        );
        assert!(matches!(
            store.prepare_active_message_wait().unwrap(),
            PreparedActiveMessageWait::Pending(_)
        ));
        assert_eq!(store.intercept(intercept).unwrap().cursor, initial_cursor);

        store
            .report_debug_dump(workspace, "JIR", "eligible dump")
            .unwrap();
        let PreparedActiveMessageWait::Message(delivery) =
            store.prepare_active_message_wait().unwrap()
        else {
            panic!("private observations cannot hide a later compiler event");
        };
        assert_eq!(delivery.message().kind(), WorkspaceMessageKind::DebugDump);
        assert_eq!(delivery.message().text(), "eligible dump");
        let (commit, _) = (*delivery).into_parts();
        assert_eq!(store.intercept(intercept).unwrap().cursor, initial_cursor);
        store.admit_message_delivery(&commit).unwrap().commit();
        assert_eq!(
            store.intercept(intercept).unwrap().cursor,
            initial_cursor + 3
        );
        assert_eq!(store.messages(workspace).unwrap().len(), initial_cursor + 3);
        assert_eq!(store.observation_receipt().end(), 2);
        assert!(matches!(
            store.prepare_active_message_wait().unwrap(),
            PreparedActiveMessageWait::Pending(_)
        ));
    }
}

#[test]
fn two_intercepts_advance_independently_over_the_same_private_log() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("two-intercepts").unwrap();
    let outer = store.begin_intercept_with_flags(workspace, 0).unwrap();
    let inner = store.begin_intercept_with_flags(workspace, 0).unwrap();
    let initial_cursor = store.intercept(inner).unwrap().cursor;
    report(
        &mut store,
        workspace,
        CompilerReportMode::Info,
        "retained privately",
    );
    store
        .report_file(workspace, "/source.jai", "source-owner")
        .unwrap();

    let prepare = |store: &WorkspaceStore, intercept| {
        let PreparedActiveMessageWait::Message(delivery) =
            store.prepare_message_wait(intercept).unwrap()
        else {
            panic!("FILE must be available to each intercept");
        };
        (*delivery).into_parts()
    };
    let (outer_commit, outer_message) = prepare(&store, outer);
    let (inner_commit, inner_message) = prepare(&store, inner);
    assert_eq!(outer_message.sequence, inner_message.sequence);
    store
        .admit_message_delivery(&outer_commit)
        .unwrap()
        .commit();
    assert_eq!(store.intercept(inner).unwrap().cursor, initial_cursor);
    store
        .admit_message_delivery(&inner_commit)
        .unwrap()
        .commit();
    assert_eq!(store.intercept(outer).unwrap().cursor, initial_cursor + 2);
    assert_eq!(store.intercept(inner).unwrap().cursor, initial_cursor + 2);
    assert_eq!(store.observation_receipt().end(), 1);
}

#[test]
fn genuine_failure_delivers_error_and_completion_before_terminal_null() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("failure-events").unwrap();
    let (intercept, mut cursor) = store.begin_intercept_with_cursor(workspace, 0).unwrap();
    report(
        &mut store,
        workspace,
        CompilerReportMode::Info,
        "private context",
    );
    let observe = |store: &WorkspaceStore, cursor: &CompilerMessageCursor| {
        let observation = store.resolve_compiler_message_cursor(cursor).unwrap();
        let draft = store
            .prepare_operation(CompilerIntrinsicRequest::WaitForMessage { intercept })
            .unwrap();
        assert_eq!(
            draft.message_observation().unwrap().as_ref(),
            Some(&observation)
        );
        observation
    };
    assert!(matches!(
        observe(&store, &cursor),
        CompilerMessageObservation::Pending(_)
    ));
    store
        .publish_failure(workspace, "original compiler failure")
        .unwrap();
    let mut kinds = Vec::new();
    loop {
        let observation = observe(&store, &cursor);
        match &observation {
            CompilerMessageObservation::Selected { message, .. } => {
                if message.kind == CompilerMessageKind::Error {
                    assert_eq!(message.text, b"original compiler failure");
                }
                kinds.push(message.kind);
                cursor = store
                    .admit_compiler_message_observation(&observation)
                    .unwrap()
                    .unwrap()
                    .commit_with_cursor();
            },
            CompilerMessageObservation::Closed(read) => {
                read.validate(&store).unwrap();
                assert_eq!(store.active_intercept(), Some(intercept));
                break;
            },
            CompilerMessageObservation::Pending(_) => {
                panic!("a completed failure stream cannot hang")
            },
        }
    }
    assert_eq!(kinds, [
        CompilerMessageKind::Error,
        CompilerMessageKind::Phase,
        CompilerMessageKind::Complete
    ]);
    assert_eq!(store.observation_receipt().end(), 1);
}

#[test]
fn closed_reply_keeps_issue_time_absence_after_a_new_intercept_starts() {
    let mut store = WorkspaceStore::new();
    let PreparedActiveMessageWait::Closed(read) = store.prepare_active_message_wait().unwrap()
    else {
        panic!("no intercept answers null");
    };
    read.validate(&store).unwrap();
    let workspace = store.create("new-intercept").unwrap();
    let intercept = store.begin_intercept_with_flags(workspace, 0).unwrap();
    assert!(read.validate(&store).is_ok());
    store.end_intercept(intercept).unwrap();
    assert!(read.validate(&store).is_ok());
    assert!(matches!(
        store.prepare_active_message_wait().unwrap(),
        PreparedActiveMessageWait::Closed(_)
    ));
}

#[test]
fn active_intercept_change_does_not_retarget_selected_delivery() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("cursor-refusal").unwrap();
    let intercept = store.begin_intercept_with_flags(workspace, 0).unwrap();
    let initial_cursor = store.intercept(intercept).unwrap().cursor;
    report(
        &mut store,
        workspace,
        CompilerReportMode::Warning,
        "private warning",
    );
    store
        .report_debug_dump(workspace, "JIR", "exact selection")
        .unwrap();
    let PreparedActiveMessageWait::Message(delivery) = store.prepare_active_message_wait().unwrap()
    else {
        panic!("selected event");
    };
    let (commit, original) = (*delivery).into_parts();
    let inner = store.begin_intercept_with_flags(workspace, 0).unwrap();
    let inner_cursor = store.intercept(inner).unwrap().cursor;
    store.admit_message_delivery(&commit).unwrap().commit();
    assert_eq!(
        store.intercept(intercept).unwrap().cursor,
        initial_cursor + 2
    );
    assert_eq!(store.intercept(inner).unwrap().cursor, inner_cursor);
    assert!(matches!(
        store.prepare_message_wait(intercept).unwrap(),
        PreparedActiveMessageWait::Pending(_)
    ));
    assert_eq!(original.kind(), WorkspaceMessageKind::DebugDump);
    assert_eq!(store.observation_receipt().end(), 1);
}

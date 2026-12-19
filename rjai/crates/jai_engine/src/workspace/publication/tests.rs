use std::cell::RefCell;
use std::rc::Rc;

use crate::workspace::test_helpers::take_intercept_message;
use crate::{
    CompilerIntrinsicRequest as Request, CompilerIntrinsicResponse as Response,
    CompilerOperationOutcome as Outcome, CompilerOperationPrerequisite as Prerequisite,
    CompilerOperationReply as Reply, OperationCommitReceiptKind as Receipt, WorkspaceError,
    WorkspaceRevisionOwner as Owner, WorkspaceStore,
};

fn options_read(
    store: &WorkspaceStore,
    workspace: crate::WorkspaceHandle,
) -> crate::PreparedCompilerOperation {
    store
        .prepare_operation(Request::GetBuildOptions { workspace })
        .unwrap()
}

#[test]
fn overlapping_revision_owners_are_published_once_in_receipt_order() {
    let mut store = WorkspaceStore::new();
    let handle = store.create("plan").unwrap();
    let options = Owner::Options(handle);
    let admission = Owner::OptionsAdmission(handle);
    let owners = [options, admission, options];
    let reads = store.capture_read_set(owners).unwrap();
    let plan = store.plan_revision_updates(owners).unwrap();
    reads.validate(&store).unwrap();
    let applied = plan.apply(&mut store);
    let before = reads.into_stamps();
    assert_eq!(before.len(), 2);
    assert_eq!(applied.len(), 2);
    for (index, owner) in [admission, options].into_iter().enumerate() {
        assert_eq!(before[index].owner(), owner);
        assert_eq!(applied[index].owner(), owner);
        assert_eq!(applied[index].revision, before[index].revision + 1);
        store.validate_revision_stamp(&applied[index]).unwrap();
    }
}

#[test]
fn foreign_prepared_mutation_is_rejected_before_destination_writes() {
    let mut a = WorkspaceStore::new();
    let mut b = WorkspaceStore::new();
    let aw = a.create("authority-a").unwrap();
    let bw = b.create("authority-b").unwrap();
    assert_eq!(aw, bw);

    let mut a_options = a.options(aw).unwrap();
    a_options.output_path = b"/a/current".to_vec();
    a.set_options(aw, a_options.clone()).unwrap();
    let mut b_options = b.options(bw).unwrap();
    b_options.output_path = b"/b/current".to_vec();
    b.set_options(bw, b_options).unwrap();

    a_options.output_path = b"/a/prepared".to_vec();
    let mut prepared = a
        .prepare_operation(Request::SetBuildOptions {
            workspace: aw,
            options: Box::new(a_options),
        })
        .unwrap();
    let b_before = b.clone();
    let generation_before = b.committed_generation();

    assert!(matches!(
        b.commit_operation(&mut prepared),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(b.options(bw).unwrap().output_path, b"/b/current");
    assert_eq!(b, b_before);
    assert_eq!(b.committed_generation(), generation_before);
}

#[test]
fn foreign_prepared_read_and_zero_stamp_current_read_are_rejected() {
    let mut a = WorkspaceStore::new();
    let mut b = WorkspaceStore::new();
    let aw = a.create("read-a").unwrap();
    let bw = b.create("read-b").unwrap();
    assert_eq!(aw, bw);
    let mut a_options = a.options(aw).unwrap();
    a_options.output_path = b"/a/read".to_vec();
    a.set_options(aw, a_options).unwrap();
    let mut b_options = b.options(bw).unwrap();
    b_options.output_path = b"/b/read".to_vec();
    b.set_options(bw, b_options).unwrap();

    let b_before = b.clone();
    let mut prepared_read = options_read(&a, aw);
    assert!(matches!(
        b.commit_operation(&mut prepared_read),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(b.options(bw).unwrap().output_path, b"/b/read");
    assert_eq!(b, b_before);

    let mut current = a
        .prepare_operation(Request::CurrentWorkspace { workspace: aw })
        .unwrap();
    let Outcome::Reply(committed) = a.commit_operation(&mut current).unwrap() else {
        panic!("current workspace read must commit");
    };
    let (reply, receipt) = committed.clone().into_parts_for(&a).unwrap();
    assert!(matches!(
        reply,
        Reply::Intrinsic(Response::Workspace(workspace)) if workspace == aw
    ));
    assert!(matches!(
        receipt.kind_for(&a).unwrap(),
        Receipt::Read(stamps) if stamps.is_empty()
    ));
    assert!(matches!(
        committed.validate_for(&b),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));

    let mut current = a
        .prepare_operation(Request::CurrentWorkspace { workspace: aw })
        .unwrap();
    assert!(matches!(
        b.commit_operation(&mut current),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(b, b_before);
}

#[test]
fn foreign_standalone_revision_and_wait_capabilities_are_rejected() {
    let mut a = WorkspaceStore::new();
    let mut b = WorkspaceStore::new();
    let aw = a.create("capability-a").unwrap();
    let bw = b.create("capability-b").unwrap();
    assert_eq!(aw, bw);
    let revision = a.revision_stamp(Owner::Options(aw)).unwrap();
    assert!(matches!(
        b.validate_revision_stamp(&revision),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));

    let ai = a.begin_intercept(aw).unwrap();
    let bi = b.begin_intercept(bw).unwrap();
    assert_eq!(ai, bi);
    let prepared = a.prepare_active_compiler_message().unwrap();
    let Some(Prerequisite::Message(wait)) = prepared.prerequisite().cloned() else {
        panic!("empty active intercept must retain a message wait");
    };
    assert!(matches!(
        b.validate_message_wait(&wait),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
}

#[test]
fn foreign_message_commit_is_rejected_without_advancing_destination_cursor() {
    let mut a = WorkspaceStore::new();
    let mut b = WorkspaceStore::new();
    let aw = a.create("message-a").unwrap();
    let bw = b.create("message-b").unwrap();
    let ai = a.begin_intercept(aw).unwrap();
    let bi = b.begin_intercept(bw).unwrap();
    assert_eq!((aw, ai), (bw, bi));
    a.report_file(aw, "/a/main.jai", "a-source").unwrap();
    b.report_file(bw, "/b/main.jai", "b-source").unwrap();

    let prepared = a
        .prepare_operation(Request::WaitForMessage { intercept: ai })
        .unwrap();
    let commit = prepared
        .message_commit()
        .expect("ready message carries a commit token")
        .clone();
    let b_before = b.clone();
    let generation_before = b.committed_generation();
    assert!(matches!(
        b.admit_message_delivery(&commit),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(b, b_before);
    assert_eq!(b.committed_generation(), generation_before);
    assert_eq!(
        take_intercept_message(&mut b, bi).unwrap().unwrap().text(),
        "/b/main.jai"
    );
}

#[test]
fn committed_operation_receipt_is_bound_to_its_table() {
    let mut a = WorkspaceStore::new();
    let b = WorkspaceStore::new();
    let aw = a.create("receipt-a").unwrap();
    let mut prepared = options_read(&a, aw);
    let Outcome::Reply(committed) = a.commit_operation(&mut prepared).unwrap() else {
        panic!("options read must commit");
    };
    assert!(committed.validate_for(&a).is_ok());
    assert!(matches!(
        committed.validate_for(&b),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert!(matches!(
        committed.clone().into_parts_for(&b),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
}

#[test]
fn hostless_command_line_update_rejects_a_new_host_role() {
    let mut store = WorkspaceStore::new();
    let mut prepared = store
        .prepare_operation(Request::SetCommandLineArguments {
            user: vec![b"prepared-user".to_vec()],
            system: vec![b"prepared-system".to_vec()],
        })
        .unwrap();

    let host = store.create_host("late-host").unwrap();
    let mut options = store.options(host).unwrap();
    options.compile_time_command_line = vec![b"host-original".to_vec()];
    store.set_options(host, options).unwrap();
    let before = store.clone();
    let committed_generation = store.committed_generation();
    let command_line = store.command_line_arguments();

    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::StalePreparation {
            owner: Owner::HostWorkspace,
            ..
        })
    ));
    assert_eq!(store, before);
    assert_eq!(store.committed_generation(), committed_generation);
    assert_eq!(store.command_line_arguments(), command_line);
    assert_eq!(store.options(host).unwrap().compile_time_command_line, [
        b"host-original".to_vec()
    ]);
}

#[test]
fn command_line_replacements_commit_in_admission_order() {
    let mut store = WorkspaceStore::new();
    let mut first = store
        .prepare_operation(Request::SetCommandLineArguments {
            user: vec![b"first-user".to_vec()],
            system: vec![b"first-system".to_vec()],
        })
        .unwrap();
    let mut second = store
        .prepare_operation(Request::SetCommandLineArguments {
            user: vec![b"second-user".to_vec()],
            system: vec![b"second-system".to_vec()],
        })
        .unwrap();

    let Outcome::Reply(first) = store.commit_operation(&mut first).unwrap() else {
        panic!("first command-line replacement must commit");
    };
    first.into_parts_for(&store).unwrap();
    let Outcome::Reply(second) = store.commit_operation(&mut second).unwrap() else {
        panic!("second command-line replacement must commit");
    };
    second.into_parts_for(&store).unwrap();

    assert_eq!(
        store.command_line_arguments(),
        (vec![b"second-user".to_vec()], vec![
            b"second-system".to_vec()
        ])
    );
}

#[test]
fn command_line_update_preserves_other_live_host_options() {
    let mut store = WorkspaceStore::new();
    let host = store.create_host("command-line-host").unwrap();
    let mut prepared = store
        .prepare_operation(Request::SetCommandLineArguments {
            user: vec![b"compile-argument".to_vec()],
            system: vec![b"system-argument".to_vec()],
        })
        .unwrap();

    let mut options = store.options(host).unwrap();
    options.output_path = b"/live/output".to_vec();
    store.set_options(host, options).unwrap();

    let Outcome::Reply(committed) = store.commit_operation(&mut prepared).unwrap() else {
        panic!("host command-line replacement must commit");
    };
    committed.into_parts_for(&store).unwrap();
    let options = store.options(host).unwrap();
    assert_eq!(options.output_path, b"/live/output");
    assert_eq!(options.compile_time_command_line, [
        b"compile-argument".to_vec()
    ]);
    assert_eq!(
        store.command_line_arguments(),
        (vec![b"compile-argument".to_vec()], vec![
            b"system-argument".to_vec()
        ])
    );
}

#[test]
fn independent_prepared_reports_append_in_writer_order() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("independent-reports").unwrap();
    let mut first = store
        .prepare_operation(Request::Report {
            workspace,
            message: "first report".into(),
            location: None,
            execution_source: None,
            mode: crate::CompilerReportMode::Info,
        })
        .unwrap();
    let mut second = store
        .prepare_operation(Request::Report {
            workspace,
            message: "second report".into(),
            location: None,
            execution_source: None,
            mode: crate::CompilerReportMode::Info,
        })
        .unwrap();
    let first_sequence = store.next_message_sequence();

    let Outcome::Reply(first) = store.commit_operation(&mut first).unwrap() else {
        panic!("first report must commit immediately");
    };
    let (first_reply, first_receipt) = first.into_parts_for(&store).unwrap();
    let crate::CompilerOperationReply::Report {
        mode: crate::CompilerReportMode::Info,
        message: first_message,
        receipt: first_observation,
        id: first_id,
    } = first_reply
    else {
        panic!("first report must retain its observation result");
    };
    assert_eq!(first_message, "first report");
    assert!(matches!(
        first_receipt.kind_for(&store).unwrap(),
        Receipt::Applied(revisions)
            if revisions.iter().any(|stamp| {
                stamp.owner() == Owner::Messages(workspace)
            })
    ));

    let Outcome::Reply(second) = store.commit_operation(&mut second).unwrap() else {
        panic!("second report must append after the first");
    };
    let (second_reply, second_receipt) = second.into_parts_for(&store).unwrap();
    let crate::CompilerOperationReply::Report {
        mode: crate::CompilerReportMode::Info,
        message: second_message,
        receipt: second_observation,
        id: second_id,
    } = second_reply
    else {
        panic!("second report must retain its observation result");
    };
    assert_eq!(second_message, "second report");
    assert!(matches!(
        second_receipt.kind_for(&store).unwrap(),
        Receipt::Applied(revisions)
            if revisions.iter().any(|stamp| {
                stamp.owner() == Owner::Messages(workspace)
            })
    ));

    let reports = store
        .messages(workspace)
        .unwrap()
        .iter()
        .filter_map(|message| message.report_observation())
        .collect::<Vec<_>>();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].position, first_id.position());
    assert_eq!(reports[1].position, second_id.position());
    assert_eq!(reports[0].diagnostic().message, "first report");
    assert_eq!(reports[1].diagnostic().message, "second report");
    let sequences = store
        .messages(workspace)
        .unwrap()
        .iter()
        .filter(|message| matches!(message.kind(), crate::WorkspaceMessageKind::Report(_)))
        .map(|message| message.sequence)
        .collect::<Vec<_>>();
    assert_eq!(sequences, [first_sequence, first_sequence + 1]);
    assert!(first_observation.same_journal(&second_observation));
}

#[test]
fn deep_clones_get_fresh_authority_but_keep_shared_observations() {
    let mut a = WorkspaceStore::new();
    let workspace = a.create("fork-root").unwrap();
    let mut b = a.clone();
    assert_eq!(a, b);
    assert!(
        a.observation_receipt()
            .same_journal(&b.observation_receipt())
    );

    let mut a_options = a.options(workspace).unwrap();
    a_options.output_path = b"/fork/a".to_vec();
    a.set_options(workspace, a_options.clone()).unwrap();
    let mut b_options = b.options(workspace).unwrap();
    b_options.output_path = b"/fork/b".to_vec();
    b.set_options(workspace, b_options).unwrap();
    a_options.output_path = b"/fork/a-prepared".to_vec();
    let mut prepared = a
        .prepare_operation(Request::SetBuildOptions {
            workspace,
            options: Box::new(a_options),
        })
        .unwrap();
    let b_before = b.clone();
    let generation_before = b.committed_generation();

    assert!(matches!(
        b.commit_operation(&mut prepared),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(b, b_before);
    assert_eq!(b.committed_generation(), generation_before);
    assert_eq!(b.options(workspace).unwrap().output_path, b"/fork/b");
}

#[test]
fn restored_snapshot_gets_fresh_authority_and_rejects_discarded_history() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("restore-root").unwrap();
    let snapshot = store.clone();
    let mut discarded = store.options(workspace).unwrap();
    discarded.output_path = b"/discarded/history".to_vec();
    store.set_options(workspace, discarded).unwrap();
    let mut prepared = options_read(&store, workspace);

    store = snapshot;
    let mut replacement = store.options(workspace).unwrap();
    replacement.output_path = b"/replacement/history".to_vec();
    store.set_options(workspace, replacement).unwrap();
    let current = store.clone();
    let generation = store.committed_generation();

    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(store, current);
    assert_eq!(store.committed_generation(), generation);
    assert_eq!(
        store.options(workspace).unwrap().output_path,
        b"/replacement/history"
    );
}

#[test]
fn moving_a_store_and_cloning_its_shared_handle_preserve_authority() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("moved").unwrap();
    let mut prepared = options_read(&store, workspace);
    let mut moved = store;
    assert!(matches!(
        moved.commit_operation(&mut prepared),
        Ok(Outcome::Reply(_))
    ));

    let shared = Rc::new(RefCell::new(moved));
    let mut prepared = shared
        .borrow()
        .prepare_operation(Request::CurrentWorkspace { workspace })
        .unwrap();
    let alias = Rc::clone(&shared);
    assert!(matches!(
        alias.borrow_mut().commit_operation(&mut prepared),
        Ok(Outcome::Reply(_))
    ));
}

#[test]
fn detached_revision_stamp_preserves_authority_and_revision_across_threads() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("detached-revision").unwrap();
    let foreign = store.clone();
    let owner = super::WorkspaceRevisionOwner::Options(workspace);
    let stamp = store.revision_stamp(owner).unwrap();
    let stamp = std::thread::spawn(move || {
        assert_eq!(stamp.owner(), owner);
        stamp
    })
    .join()
    .expect("a detached revision observation contains no live store");
    store.validate_revision_stamp(&stamp).unwrap();
    assert!(matches!(
        foreign.validate_revision_stamp(&stamp),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    let mut options = store.options(workspace).unwrap();
    options.output_path = b"/changed/after-capture".to_vec();
    store.set_options(workspace, options).unwrap();
    assert!(matches!(
        store.validate_revision_stamp(&stamp),
        Err(WorkspaceError::StalePreparation { owner: actual, .. }) if actual == owner
    ));
}

#[test]
fn closed_active_wait_keeps_issue_time_absence_and_new_request_sees_message() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("closed-selection").unwrap();
    let mut closed = store.prepare_active_compiler_message().unwrap();
    let intercept = store.begin_intercept(workspace).unwrap();
    store
        .report_file(workspace, "/ready/main.jai", "ready-source")
        .unwrap();

    let Outcome::Reply(closed) = store.commit_operation(&mut closed).unwrap() else {
        panic!("the issue-time closed result must commit");
    };
    let (closed_reply, _) = closed.into_parts_for(&store).unwrap();
    assert!(matches!(
        closed_reply,
        Reply::Intrinsic(Response::Message(None))
    ));
    let mut explicit = store
        .prepare_operation(Request::WaitForMessage { intercept })
        .unwrap();
    let Outcome::Reply(message) = store.commit_operation(&mut explicit).unwrap() else {
        panic!("the new explicit request must see the published message");
    };
    let (message_reply, _) = message.into_parts_for(&store).unwrap();
    assert!(matches!(
        message_reply,
        Reply::Intrinsic(Response::Message(Some(message)))
            if message.text() == "/ready/main.jai"
    ));
}

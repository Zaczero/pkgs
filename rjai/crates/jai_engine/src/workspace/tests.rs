use super::*;
use crate::workspace::test_helpers::take_intercept_message;
use crate::{
    ArgumentConversionPolicy, CommonlyPropagated, CompilerDataSegmentCharacteristics,
    CompilerDataSegmentIndex, CompilerIntrinsicRequest, CompilerIntrinsicResponse,
    CompilerReportMode, FatalityCheck, LinkPlanPublication, WorkspaceMessageLocation,
    WorkspaceMessagePayload, WorkspaceSourceIndex, compiler_message_data, public_compilation_phase,
};

fn select_elf_target(options: &mut BuildOptions) {
    use jai_semantic_model::{FrozenTarget, Target};
    options.apply_frozen_target(&FrozenTarget::of(Target::LinuxX64));
}

type InvalidCommonOption = (&'static str, fn(&mut BuildOptions));

#[test]
fn selected_argument_conversion_policy_is_frozen_for_the_workspace() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("argument-conversion-policy").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.enable_auto_dereference = false;
    store.set_options(workspace, options).unwrap();

    assert_eq!(
        store.select_argument_conversion_policy(workspace).unwrap(),
        ArgumentConversionPolicy::Disabled
    );
    assert_eq!(
        store.select_argument_conversion_policy(workspace).unwrap(),
        ArgumentConversionPolicy::Disabled,
        "semantic re-reads use the original selected value"
    );

    let mut changed = store.options(workspace).unwrap();
    changed.commonly_propagated.enable_auto_dereference = true;
    assert_eq!(
        store.set_options(workspace, changed),
        Err(crate::WorkspaceError::ArgumentConversionPolicyFrozen)
    );
}

fn committed_parts(
    store: &WorkspaceStore,
    committed: crate::CommittedCompilerOperation,
) -> (crate::CompilerOperationReply, crate::OperationCommitReceipt) {
    committed
        .into_parts_for(store)
        .expect("operation receipt belongs to this workspace store")
}

#[test]
fn workspace_lifecycle_options_sources_and_messages_are_deterministic() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("demo").unwrap();
    store
        .add_build_string(
            workspace,
            "generated.jai",
            b"answer :: 9;".to_vec(),
            None,
            None,
        )
        .unwrap();
    store.add_build_file(workspace, "main.jai").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.optimization_level = 2;
    options.output_executable_name = b"demo".to_vec();
    options.commonly_propagated.arithmetic_overflow_check = FatalityCheck::OFF;
    options.additional_linker_arguments = vec!["-fuse-ld=lld".into()];
    store.set_options(workspace, options.clone()).unwrap();
    let committed = store.options(workspace).unwrap();
    assert_eq!(
        committed.commonly_propagated.arithmetic_overflow_check,
        FatalityCheck::OFF
    );
    assert_eq!(
        committed.commonly_propagated.math_bounds_check,
        FatalityCheck::NONFATAL
    );
    assert_eq!(committed.additional_linker_arguments, vec!["-fuse-ld=lld"]);
    options.commonly_propagated.math_bounds_check = FatalityCheck::OFF;
    assert_ne!(committed, options);
    store.advance(workspace, WorkspacePhase::Parsing).unwrap();
    let messages = store.messages(workspace).unwrap();
    assert!(
        messages
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );
    assert!(matches!(
        messages[0].payload(),
        WorkspaceMessagePayload::Phase {
            phase: WorkspacePhase::Created,
            ..
        }
    ));
    assert!(
        messages
            .iter()
            .any(|message| matches!(message.payload(), WorkspaceMessagePayload::File { .. }))
    );
    assert_eq!(store.sources(workspace).unwrap().len(), 2);
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Parsing);
}

#[test]
fn unsupported_compile_time_debugger_options_do_not_publish() {
    let mut store = WorkspaceStore::new();
    let missing = WorkspaceHandle {
        slot: u32::MAX,
        generation: 0,
    };
    let missing_options = BuildOptions {
        commonly_propagated: CommonlyPropagated {
            interactive_bytecode_debugger: true,
            ..CommonlyPropagated::default()
        },
        ..BuildOptions::default()
    };
    assert_eq!(
        store.set_options(missing, missing_options),
        Err(WorkspaceError::InvalidHandle(missing))
    );

    let workspace = store.create("debugger-options").unwrap();
    let previous = store.options(workspace).unwrap();
    let previous_phase = store.phase(workspace).unwrap();
    let previous_generation = store.committed_generation();
    let previous_revision = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Options(workspace))
        .unwrap();

    let mut requested = previous.clone();
    requested.commonly_propagated.interactive_bytecode_debugger = true;
    let error = store.set_options(workspace, requested).unwrap_err();
    assert_eq!(
        error,
        WorkspaceError::InvalidOptions(
            "compile-time source debugging is unavailable in this release; leave interactive_bytecode_debugger false; use GDB or LLDB to debug native programs".into()
        )
    );
    assert_eq!(store.options(workspace).unwrap(), previous);
    assert_eq!(store.phase(workspace).unwrap(), previous_phase);
    assert_eq!(store.committed_generation(), previous_generation);
    assert_eq!(
        store
            .revision_stamp(crate::WorkspaceRevisionOwner::Options(workspace))
            .unwrap(),
        previous_revision
    );

    let mut supported = previous;
    supported.output_executable_name = b"ordinary-build".to_vec();
    assert!(!supported.commonly_propagated.interactive_bytecode_debugger);
    store.set_options(workspace, supported.clone()).unwrap();
    assert_eq!(store.options(workspace).unwrap(), supported);
    assert_ne!(
        store
            .revision_stamp(crate::WorkspaceRevisionOwner::Options(workspace))
            .unwrap(),
        previous_revision
    );

    let frozen = store.create("debugger-options-frozen").unwrap();
    store.freeze_target(frozen).unwrap();
    let mut frozen_options = store.options(frozen).unwrap();
    frozen_options
        .commonly_propagated
        .interactive_bytecode_debugger = true;
    assert!(matches!(
        store.set_options(frozen, frozen_options),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Created,
            ..
        })
    ));
}

#[test]
fn invalid_common_options_are_rejected_before_workspace_publication() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("negative-common-limits").unwrap();
    let previous = store.options(workspace).unwrap();
    let previous_generation = store.committed_generation();
    let previous_revision = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Options(workspace))
        .unwrap();
    let cases: [InvalidCommonOption; 4] = [
        ("maximum_polymorph_depth", |options| {
            options.commonly_propagated.maximum_polymorph_depth = -1;
        }),
        (
            "maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast",
            |options| {
                options
                    .commonly_propagated
                    .maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast = -1;
            },
        ),
        (
            "max_bytecode_instructions_for_inlined_initializer",
            |options| {
                options
                    .commonly_propagated
                    .max_bytecode_instructions_for_inlined_initializer = -1;
            },
        ),
        ("CODEVIEW", |options| {
            select_elf_target(options);
            options.commonly_propagated.emit_debug_info = crate::DebugInfoType::CODEVIEW;
        }),
    ];

    for (field, invalidate) in cases {
        let mut requested = previous.clone();
        invalidate(&mut requested);
        assert!(
            matches!(
                store.set_options(workspace, requested),
                Err(WorkspaceError::InvalidOptions(message)) if message.contains(field)
            ),
            "{field} was accepted"
        );
        assert_eq!(store.options(workspace).unwrap(), previous);
        assert_eq!(store.committed_generation(), previous_generation);
        assert_eq!(
            store
                .revision_stamp(crate::WorkspaceRevisionOwner::Options(workspace))
                .unwrap(),
            previous_revision
        );
    }
}

#[test]
fn unavailable_backend_options_do_not_publish() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("unavailable-backend").unwrap();
    let previous = store.options(workspace).unwrap();
    let previous_phase = store.phase(workspace).unwrap();
    let previous_generation = store.committed_generation();
    let previous_revision = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Options(workspace))
        .unwrap();

    let mut requested = previous.clone();
    requested.commonly_propagated.backend = crate::Backend::X64;
    assert_eq!(
        store.set_options(workspace, requested),
        Err(WorkspaceError::InvalidOptions(
            "backend X64 is unavailable in this release; set backend to LLVM".into()
        ))
    );
    assert_eq!(store.options(workspace).unwrap(), previous);
    assert_eq!(store.phase(workspace).unwrap(), previous_phase);
    assert_eq!(store.committed_generation(), previous_generation);
    assert_eq!(
        store
            .revision_stamp(crate::WorkspaceRevisionOwner::Options(workspace))
            .unwrap(),
        previous_revision
    );

    let mut supported = previous;
    supported.commonly_propagated.backend = crate::Backend::LLVM;
    store.set_options(workspace, supported.clone()).unwrap();
    assert_eq!(store.options(workspace).unwrap(), supported);
}

#[test]
fn implicit_program_workspaces_have_stable_names_and_handles() {
    let mut store = WorkspaceStore::new();
    let program = store.create_program_host_target().unwrap();
    let host = store.host().unwrap();
    assert_eq!(store.public_handle(host).unwrap(), 1);
    assert_eq!(store.name(host).unwrap(), "First Workspace");
    assert_eq!(store.public_handle(program).unwrap(), 2);
    assert_eq!(store.name(program).unwrap(), "Target Program");
}

#[test]
fn committed_generation_tracks_product_writes_not_drain_or_equality() {
    let mut store = WorkspaceStore::new();
    assert_eq!(store.committed_generation(), 0);
    let before = store.committed_generation();
    store.set_source_base(b"/base").unwrap();
    assert!(
        store.committed_generation() > before,
        "set_source_base must commit"
    );
    let cloned = store.clone();
    assert_eq!(cloned.committed_generation(), store.committed_generation());
    let mut hostless = WorkspaceStore::new();
    let before = hostless.committed_generation();
    hostless
        .set_command_line_arguments(vec![b"a".to_vec()], Vec::new(), Vec::new())
        .unwrap();
    assert!(hostless.host().is_none());
    assert!(
        hostless.committed_generation() > before,
        "hostless command line must commit"
    );
    let mut same_path = WorkspaceStore::new();
    same_path.set_source_base(b"/x").unwrap();
    let mut bumped = same_path.clone();
    bumped.set_source_base(b"/x").unwrap();
    assert_eq!(
        same_path, bumped,
        "committed generation is not structural equality"
    );
    assert_ne!(
        same_path.committed_generation(),
        bumped.committed_generation()
    );
    let mut messages = WorkspaceStore::new();
    let handle = messages.create("demo").unwrap();
    let intercept = messages.begin_intercept(handle).unwrap();
    messages
        .report_debug_dump(handle, "test", "queued")
        .unwrap();
    let before = messages.committed_generation();
    assert!(
        take_intercept_message(&mut messages, intercept)
            .unwrap()
            .is_some()
    );
    assert!(
        messages.committed_generation() > before,
        "intercept cursor must commit"
    );
    assert_eq!(
        messages.committed_generation(),
        before + 1,
        "reading or observing the store does not commit"
    );
}

#[test]
fn workspace_revision_stamps_invalidate_only_the_changed_owner() {
    let mut store = WorkspaceStore::new();
    let first = store.create("first").unwrap();
    let second = store.create("second").unwrap();
    let first_options = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Options(first))
        .unwrap();
    let first_messages = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Messages(first))
        .unwrap();
    let second_sources = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Sources(second))
        .unwrap();

    let mut second_options = store.options(second).unwrap();
    second_options.output_path = b"/second".to_vec();
    store.set_options(second, second_options).unwrap();
    store.validate_revision_stamp(&first_options).unwrap();
    store.validate_revision_stamp(&first_messages).unwrap();
    store.validate_revision_stamp(&second_sources).unwrap();

    store.add_build_file(second, b"later.jai".to_vec()).unwrap();
    store.validate_revision_stamp(&first_options).unwrap();
    store.validate_revision_stamp(&first_messages).unwrap();
    assert!(matches!(
        store.validate_revision_stamp(&second_sources),
        Err(WorkspaceError::StalePreparation {
            owner: crate::WorkspaceRevisionOwner::Sources(handle),
            ..
        }) if handle == second
    ));

    let first_messages = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Messages(first))
        .unwrap();
    store.report(first, "first workspace report").unwrap();
    assert!(matches!(
        store.validate_revision_stamp(&first_messages),
        Err(WorkspaceError::StalePreparation {
            owner: crate::WorkspaceRevisionOwner::Messages(handle),
            ..
        }) if handle == first
    ));
}

#[test]
fn compiler_report_commits_one_existing_observation_and_message_receipt() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("report-receipt").unwrap();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::Report {
            workspace,
            message: "prepared report".into(),
            location: None,
            execution_source: None,
            mode: CompilerReportMode::Info,
        })
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("report publication must retain its observation receipt");
    };
    let (reply, operation_receipt) = committed.into_parts_for(&store).unwrap();
    let crate::CompilerOperationReply::Report {
        mode: CompilerReportMode::Info,
        message,
        receipt,
        id,
    } = reply
    else {
        panic!("report reply must carry its observation receipt");
    };
    assert!(matches!(
        operation_receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::Applied(revisions)
            if revisions.iter().any(|stamp| stamp.owner() == crate::WorkspaceRevisionOwner::Messages(workspace))
    ));

    assert_eq!(message, "prepared report");
    assert_eq!(
        receipt
            .materialize()
            .unwrap()
            .reports
            .iter()
            .map(|report| report.record.diagnostic.message.as_str())
            .collect::<Vec<_>>(),
        vec!["prepared report"]
    );
    let message_report = store
        .messages(workspace)
        .unwrap()
        .last()
        .unwrap()
        .report_observation()
        .expect("report message retains its observation owner");
    assert_eq!(message_report.diagnostic().message, "prepared report");
    assert!(receipt.report(&id).is_some());
}

#[test]
fn report_preparation_tracks_the_workspace_wide_source_catalog() {
    let mut store = WorkspaceStore::new();
    let report_workspace = store.create("report-source-owner").unwrap();
    let source_workspace = store.create("report-source-catalog").unwrap();
    let source = |revision: u64, bytes: &'static [u8]| {
        let source: std::sync::Arc<[u8]> = std::sync::Arc::from(bytes);
        std::sync::Arc::new(jai_base::SourceOriginSnapshot::new(
            jai_base::UnitInstanceFingerprint([revision as u8; 32]),
            jai_base::SourceFile {
                id: jai_base::FileId(revision as u32),
                path: "/project/main.jai".into(),
                kind: jai_base::SourceKind::Physical,
                revision: jai_base::SourceRevision(revision),
                lines: jai_base::LineIndex::new(&source),
                source,
                origin: None,
            },
            &[],
        ))
    };
    store
        .select_report_sources(source_workspace, vec![source(1, b"first\n")].into())
        .unwrap();
    let message_count = store.messages(report_workspace).unwrap().len();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::Report {
            workspace: report_workspace,
            message: "located report".into(),
            location: Some(WorkspaceMessageLocation {
                fully_pathed_filename: b"/project/main.jai".to_vec(),
                line_number: 1,
                character_number: 1,
            }),
            execution_source: None,
            mode: CompilerReportMode::Error,
        })
        .unwrap();
    store
        .select_report_sources(source_workspace, vec![source(2, b"second\n")].into())
        .unwrap();

    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::StalePreparation {
            owner: crate::WorkspaceRevisionOwner::ReportSourceCatalog,
            ..
        })
    ));
    assert_eq!(
        store.messages(report_workspace).unwrap().len(),
        message_count
    );
    assert_eq!(store.observation_receipt().end(), 0);
}

#[test]
fn host_options_prepare_without_a_workspace_snapshot() {
    let mut store = WorkspaceStore::new();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::GetHostBuildOptions)
        .unwrap();
    let preview = prepared.reply_preview().cloned();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("host option creation is not a pending operation");
    };
    let (reply, operation_receipt) = committed.into_parts_for(&store).unwrap();
    assert_eq!(
        reply,
        preview.expect("host options are known before creation")
    );
    let crate::OperationCommitReceiptKind::HostWorkspaceEnsured(host) =
        operation_receipt.kind_for(&store).unwrap()
    else {
        panic!("host creation needs its operation receipt");
    };
    assert_eq!(store.host(), Some(*host));
    let crate::CompilerOperationReply::BuildOptions {
        options,
        command_line,
    } = reply
    else {
        panic!("host build options use an owned typed reply");
    };
    assert!(options.do_output);
    assert_eq!(options.output_flags, 1);
    assert!(command_line.is_empty());
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST);
    assert_eq!(options.frozen_target().unwrap(), target);
    let expected_debug = if cfg!(windows) {
        crate::DebugInfoType::CODEVIEW
    } else {
        crate::DebugInfoType::DWARF
    };
    assert_eq!(options.resolved_debug_info(), Ok(expected_debug));
    assert_eq!(store.options(*host).unwrap(), *options);
    let child = store.create("child").unwrap();
    assert_eq!(store.configured_target(child).unwrap(), target);
}

#[test]
fn execution_workspace_reads_track_lifetime_not_phase() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("fixed-execution-workspace").unwrap();
    let mut current = store
        .prepare_operation(CompilerIntrinsicRequest::CurrentWorkspace { workspace })
        .unwrap();
    let mut begin = store
        .prepare_operation(CompilerIntrinsicRequest::BeginIntercept {
            workspace,
            flags: 0,
        })
        .unwrap();

    let sibling = store.create("not-the-executing-workspace").unwrap();
    assert_ne!(sibling, workspace);
    assert!(store.is_live(sibling));
    assert!(matches!(
        store.dispatch(CompilerIntrinsicRequest::CurrentWorkspace { workspace }),
        Ok(CompilerIntrinsicResponse::Workspace(handle)) if handle == workspace
    ));
    store
        .advance(workspace, WorkspacePhase::SourcesOpen)
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(current) =
        store.commit_operation(&mut current).unwrap()
    else {
        panic!("current workspace lookup must return its fixed job workspace");
    };
    let (current, _) = current.into_parts_for(&store).unwrap();
    assert!(matches!(
        current,
        crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Workspace(handle))
            if handle == workspace
    ));
    let crate::CompilerOperationOutcome::Reply(begin) = store.commit_operation(&mut begin).unwrap()
    else {
        panic!("begin-intercept must remain valid across a phase transition");
    };
    let (begin, _) = begin.into_parts_for(&store).unwrap();
    assert!(matches!(
        begin,
        crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Intercept(_))
    ));

    let mut current = store
        .prepare_operation(CompilerIntrinsicRequest::CurrentWorkspace { workspace })
        .unwrap();
    store.destroy(workspace).unwrap();
    assert!(matches!(
        store.commit_operation(&mut current),
        Err(WorkspaceError::DestroyedWorkspace(handle)) if handle == workspace
    ));
}

#[test]
fn detached_source_appends_commit_against_the_live_tail() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("sources").unwrap();
    let mut first = store
        .prepare_operation(CompilerIntrinsicRequest::AddBuildString {
            destination: jai_base::WorkspaceSourceDestination::Program,
            workspace,
            name: b"first.jai".to_vec(),
            bytes: b"first :: 1;".to_vec(),
            origin: None,
            owner: Some(jai_base::SourceOwnerIdentity::Instance(
                jai_base::UnitInstanceFingerprint([1; 32]),
            )),
        })
        .unwrap();
    let mut second = store
        .prepare_operation(CompilerIntrinsicRequest::AddBuildString {
            destination: jai_base::WorkspaceSourceDestination::Program,
            workspace,
            name: b"second.jai".to_vec(),
            bytes: b"second :: 2;".to_vec(),
            origin: None,
            owner: Some(jai_base::SourceOwnerIdentity::Instance(
                jai_base::UnitInstanceFingerprint([2; 32]),
            )),
        })
        .unwrap();

    let crate::CompilerOperationOutcome::Reply(first) = store.commit_operation(&mut first).unwrap()
    else {
        panic!("first source append must commit");
    };
    let (first_reply, first_receipt) = committed_parts(&store, first);
    let crate::OperationCommitReceiptKind::AcceptedWorkspaceInput(first_source) =
        first_receipt.kind_for(&store).unwrap()
    else {
        panic!("first source append must return its accepted-input receipt");
    };
    assert!(matches!(
        first_reply,
        crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit)
    ));
    let crate::CompilerOperationOutcome::Reply(second) =
        store.commit_operation(&mut second).unwrap()
    else {
        panic!("second source append must commit");
    };
    let (second_reply, second_receipt) = committed_parts(&store, second);
    let crate::OperationCommitReceiptKind::AcceptedWorkspaceInput(second_source) =
        second_receipt.kind_for(&store).unwrap()
    else {
        panic!("second source append must return its accepted-input receipt");
    };
    assert!(matches!(
        second_reply,
        crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit)
    ));
    assert_eq!(first_source.source_index, WorkspaceSourceIndex(0));
    assert_eq!(first_source.message_sequence, 1);
    assert!(
        first_source
            .revisions
            .iter()
            .any(|stamp| { stamp.owner() == crate::WorkspaceRevisionOwner::Sources(workspace) })
    );
    assert_eq!(second_source.source_index, WorkspaceSourceIndex(1));
    assert_eq!(second_source.message_sequence, 2);
    let sources = store.sources(workspace).unwrap();
    assert_eq!(sources.len(), 2);
    assert_eq!(sources[0].bytes, b"first :: 1;");
    assert_eq!(sources[1].bytes, b"second :: 2;");
    assert_eq!(
        sources
            .iter()
            .map(|source| source.owner)
            .collect::<Vec<_>>(),
        vec![
            Some(jai_base::SourceOwnerIdentity::Instance(
                jai_base::UnitInstanceFingerprint([1; 32])
            )),
            Some(jai_base::SourceOwnerIdentity::Instance(
                jai_base::UnitInstanceFingerprint([2; 32])
            )),
        ]
    );
}

#[test]
fn detached_workspace_creations_allocate_handles_at_commit() {
    let mut store = WorkspaceStore::new();
    let mut first = store
        .prepare_operation(CompilerIntrinsicRequest::CreateWorkspace {
            name: "first".into(),
        })
        .unwrap();
    let mut second = store
        .prepare_operation(CompilerIntrinsicRequest::CreateWorkspace {
            name: "second".into(),
        })
        .unwrap();

    let crate::CompilerOperationOutcome::Reply(second_commit) =
        store.commit_operation(&mut second).unwrap()
    else {
        panic!("workspace creation must publish");
    };
    let (second_reply, second_receipt) = committed_parts(&store, second_commit);
    let crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Workspace(second)) =
        second_reply
    else {
        panic!("workspace creation must return its committed handle");
    };
    assert_eq!(
        second_receipt.kind_for(&store).unwrap(),
        &crate::OperationCommitReceiptKind::WorkspaceCreated(second)
    );
    let crate::CompilerOperationOutcome::Reply(first_commit) =
        store.commit_operation(&mut first).unwrap()
    else {
        panic!("workspace creation must publish");
    };
    let (first_reply, first_receipt) = committed_parts(&store, first_commit);
    let crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Workspace(first)) =
        first_reply
    else {
        panic!("workspace creation must return its committed handle");
    };
    assert_eq!(
        first_receipt.kind_for(&store).unwrap(),
        &crate::OperationCommitReceiptKind::WorkspaceCreated(first)
    );

    assert_ne!(first, second);
    assert_eq!(store.name(first).unwrap(), "first");
    assert_eq!(store.name(second).unwrap(), "second");
}

#[test]
fn detached_option_publication_uses_only_its_workspace_revision() {
    let mut store = WorkspaceStore::new();
    let first = store.create("first-options").unwrap();
    let second = store.create("second-options").unwrap();

    let mut first_options = store.options(first).unwrap();
    first_options.output_path = b"/first".to_vec();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::SetBuildOptions {
            workspace: first,
            options: Box::new(first_options),
        })
        .unwrap();

    let mut second_options = store.options(second).unwrap();
    second_options.output_path = b"/second".to_vec();
    store.set_options(second, second_options).unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("options write must publish");
    };
    let (reply, receipt) = committed_parts(&store, committed);
    assert!(matches!(
        reply,
        crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit)
    ));
    assert!(matches!(
        receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::Applied(revisions)
            if revisions.iter().any(|stamp| stamp.owner() == crate::WorkspaceRevisionOwner::Options(first))
    ));
    assert_eq!(store.options(first).unwrap().output_path, b"/first");
    assert_eq!(store.options(second).unwrap().output_path, b"/second");

    let mut stale_options = store.options(first).unwrap();
    stale_options.output_path = b"/stale-preparation".to_vec();
    let mut stale = store
        .prepare_operation(CompilerIntrinsicRequest::SetBuildOptions {
            workspace: first,
            options: Box::new(stale_options),
        })
        .unwrap();
    let mut intervening = store.options(first).unwrap();
    intervening.output_path = b"/intervening".to_vec();
    store.set_options(first, intervening).unwrap();
    let options_revision_before_stale_commit = store
        .revision_stamp(crate::WorkspaceRevisionOwner::Options(first))
        .unwrap();
    let before_stale_commit = store.clone();
    let generation_before_stale_commit = store.committed_generation();

    assert!(matches!(
        store.commit_operation(&mut stale),
        Err(WorkspaceError::StalePreparation {
            owner: crate::WorkspaceRevisionOwner::Options(handle),
            ..
        }) if handle == first
    ));
    assert_eq!(store.options(first).unwrap().output_path, b"/intervening");
    assert_eq!(store, before_stale_commit);
    assert_eq!(store.committed_generation(), generation_before_stale_commit);
    store
        .validate_revision_stamp(&options_revision_before_stale_commit)
        .unwrap();
}

#[test]
fn rejected_source_preparation_allocates_no_handle_or_message() {
    let mut store = WorkspaceStore::new();
    let initial = store.create("source-root").unwrap();
    let message_sequence = store.next_message_sequence();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::AddBuildFile {
            workspace: initial,
            path: b" \t".to_vec(),
        })
        .unwrap();

    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::EmptyName)
    ));
    assert!(store.sources(initial).unwrap().is_empty());
    assert_eq!(store.messages(initial).unwrap().len(), 1);
    assert_eq!(store.next_message_sequence(), message_sequence);
    let next = store.create("next").unwrap();
    assert_eq!(store.public_handle(next).unwrap(), 2);
}

#[test]
fn source_admission_preflights_revision_and_message_sequence_before_writes() {
    let mut revision_store = WorkspaceStore::new();
    let revision_workspace = revision_store.create("revision-limit").unwrap();
    revision_store
        .record_mut(revision_workspace)
        .unwrap()
        .revisions
        .sources = u64::MAX;
    let message_count = revision_store.messages(revision_workspace).unwrap().len();
    assert!(matches!(
        revision_store.prepare_operation(
            CompilerIntrinsicRequest::AddBuildString {
                destination: jai_base::WorkspaceSourceDestination::Program,
                workspace: revision_workspace,
                name: b"generated.jai".to_vec(),
                bytes: b"answer :: 1;".to_vec(),
                origin: None,
                owner: None,
            },
        ),
        Err(WorkspaceError::RevisionExhausted(
            crate::WorkspaceRevisionOwner::Sources(handle)
        )) if handle == revision_workspace
    ));
    assert!(
        revision_store
            .sources(revision_workspace)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        revision_store.messages(revision_workspace).unwrap().len(),
        message_count
    );

    let mut sequence_store = WorkspaceStore::new();
    let sequence_workspace = sequence_store.create("message-limit").unwrap();
    let message_count = sequence_store.messages(sequence_workspace).unwrap().len();
    let generation = sequence_store.committed_generation();
    sequence_store.next_message_sequence = u64::MAX;
    let mut prepared = sequence_store
        .prepare_operation(CompilerIntrinsicRequest::AddBuildString {
            destination: jai_base::WorkspaceSourceDestination::Program,
            workspace: sequence_workspace,
            name: b"generated.jai".to_vec(),
            bytes: b"answer :: 1;".to_vec(),
            origin: None,
            owner: None,
        })
        .unwrap();
    assert!(matches!(
        sequence_store.commit_operation(&mut prepared),
        Err(WorkspaceError::SequenceExhausted)
    ));
    assert!(
        sequence_store
            .sources(sequence_workspace)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        sequence_store.messages(sequence_workspace).unwrap().len(),
        message_count
    );
    assert_eq!(sequence_store.next_message_sequence(), u64::MAX);
    assert_eq!(sequence_store.committed_generation(), generation);
}

#[test]
fn detached_data_operations_return_committed_handles_and_symbols() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("data-publication").unwrap();
    let mut segment_operation = store
        .prepare_operation(CompilerIntrinsicRequest::AddDataSegment {
            workspace,
            name: ".user".into(),
            flags: crate::CompilerDataSegmentCharacteristics::READ,
        })
        .unwrap();
    let mut duplicate_segment_operation = store
        .prepare_operation(CompilerIntrinsicRequest::AddDataSegment {
            workspace,
            name: ".user".into(),
            flags: crate::CompilerDataSegmentCharacteristics::READ,
        })
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(segment_commit) =
        store.commit_operation(&mut segment_operation).unwrap()
    else {
        panic!("new data-segment request must commit");
    };
    let (segment_reply, segment_receipt) = committed_parts(&store, segment_commit);
    let crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::DataSegment {
        handle: segment,
        will_be_created: true,
    }) = segment_reply
    else {
        panic!("new data-segment request must return its committed handle");
    };
    assert!(matches!(
        segment_receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::Applied(revisions)
            if revisions.iter().any(|stamp| stamp.owner() == crate::WorkspaceRevisionOwner::Segments(workspace))
    ));
    let crate::CompilerOperationOutcome::Reply(duplicate) = store
        .commit_operation(&mut duplicate_segment_operation)
        .unwrap()
    else {
        panic!("duplicate segment request must commit");
    };
    let (duplicate_reply, duplicate_receipt) = committed_parts(&store, duplicate);
    assert!(matches!(
        duplicate_reply,
        crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::DataSegment {
            handle,
            will_be_created: true,
        }) if handle == segment
    ));
    assert!(matches!(
        duplicate_receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::NoChange
    ));

    let mut first = store
        .prepare_operation(CompilerIntrinsicRequest::AddGlobalData {
            workspace,
            bytes: b"first".to_vec(),
            flags: crate::CompilerDataSegmentIndex::UserSegment,
            segment: Some(segment),
        })
        .unwrap();
    let mut second = store
        .prepare_operation(CompilerIntrinsicRequest::AddGlobalData {
            workspace,
            bytes: b"second".to_vec(),
            flags: crate::CompilerDataSegmentIndex::UserSegment,
            segment: Some(segment),
        })
        .unwrap();

    let crate::CompilerOperationOutcome::Reply(second_commit) =
        store.commit_operation(&mut second).unwrap()
    else {
        panic!("global-data operation must commit");
    };
    let (second_reply, second_receipt) = committed_parts(&store, second_commit);
    let crate::CompilerOperationReply::GlobalData {
        handle: second,
        symbol: second_symbol,
        byte_count: 6,
    } = second_reply
    else {
        panic!("global-data request must return its committed data view");
    };
    assert!(matches!(
        second_receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::Applied(revisions)
            if revisions.iter().any(|stamp| stamp.owner() == crate::WorkspaceRevisionOwner::GlobalData(workspace))
    ));
    let crate::CompilerOperationOutcome::Reply(first_commit) =
        store.commit_operation(&mut first).unwrap()
    else {
        panic!("global-data operation must commit");
    };
    let (first_reply, first_receipt) = committed_parts(&store, first_commit);
    let crate::CompilerOperationReply::GlobalData {
        handle: first,
        symbol: first_symbol,
        byte_count: 5,
    } = first_reply
    else {
        panic!("global-data request must return its committed data view");
    };

    assert!(matches!(
        first_receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::Applied(revisions)
            if revisions.iter().any(|stamp| stamp.owner() == crate::WorkspaceRevisionOwner::GlobalData(workspace))
    ));
    assert_ne!(first, second);
    assert_ne!(first_symbol, second_symbol);
    assert_eq!(store.global_data(first).unwrap(), b"first");
    assert_eq!(store.global_data(second).unwrap(), b"second");
    assert_eq!(store.global_data_symbol(first).unwrap(), first_symbol);
    assert_eq!(store.global_data_symbol(second).unwrap(), second_symbol);
}

#[test]
fn global_data_preparation_survives_an_unrelated_segment_append() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("global-data-segment").unwrap();
    let missing = crate::DataSegmentHandle { workspace, slot: 0 };

    assert!(matches!(
        store.prepare_operation(
            CompilerIntrinsicRequest::AddGlobalData {
                workspace,
                bytes: b"data".to_vec(),
                flags: crate::CompilerDataSegmentIndex::UserSegment,
                segment: Some(missing),
            },
        ),
        Err(WorkspaceError::InvalidSegment(handle)) if handle == missing
    ));

    let (segment, _) = store
        .add_data_segment(
            workspace,
            ".user",
            crate::CompilerDataSegmentCharacteristics::READ,
        )
        .unwrap();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::AddGlobalData {
            workspace,
            bytes: b"data".to_vec(),
            flags: crate::CompilerDataSegmentIndex::UserSegment,
            segment: Some(segment),
        })
        .unwrap();
    store
        .add_data_segment(
            workspace,
            ".other",
            crate::CompilerDataSegmentCharacteristics::READ,
        )
        .unwrap();

    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("global-data admission must publish after an unrelated segment append");
    };
    let (reply, receipt) = committed.into_parts_for(&store).unwrap();
    let crate::CompilerOperationReply::GlobalData {
        handle, byte_count, ..
    } = reply
    else {
        panic!("global-data admission returns its committed handle");
    };
    assert_eq!(handle.slot, 0);
    assert_eq!(byte_count, 4);
    assert_eq!(store.global_data(handle).unwrap(), b"data");
    assert!(matches!(
        receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::Applied(revisions)
            if revisions.iter().any(|stamp| {
                stamp.owner() == crate::WorkspaceRevisionOwner::GlobalData(workspace)
            })
    ));
}

#[test]
fn linker_search_path_does_not_invalidate_source_admission() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("independent-source-admission").unwrap();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::AddBuildString {
            destination: jai_base::WorkspaceSourceDestination::Program,
            workspace,
            name: b"generated.jai".to_vec(),
            bytes: b"answer :: 42;".to_vec(),
            origin: None,
            owner: None,
        })
        .unwrap();
    store
        .add_library_search_directory(workspace, b"/project/lib".to_vec())
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("accepted build source must publish immediately");
    };
    let (_, receipt) = committed_parts(&store, committed);
    assert!(matches!(
        receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::AcceptedWorkspaceInput(_)
    ));
    assert_eq!(store.sources(workspace).unwrap().len(), 1);
}

#[test]
fn prepared_message_reply_does_not_consume_until_the_caller_commits_it() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("messages").unwrap();
    let intercept = store.begin_intercept(workspace).unwrap();
    store
        .report_file(workspace, "/project/main.jai", "main")
        .unwrap();

    let prepare = || {
        store
            .prepare_operation(CompilerIntrinsicRequest::WaitForMessage { intercept })
            .unwrap()
    };
    let abandoned = prepare();
    let Some(crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(Some(
        first,
    )))) = abandoned.reply_preview().cloned()
    else {
        panic!("message preparation must expose the reply before advancing the cursor");
    };
    drop(abandoned);

    let mut retry = prepare();
    let Some(crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(Some(
        second,
    )))) = retry.reply_preview().cloned()
    else {
        panic!("abandoned delivery must leave the same message available");
    };
    assert_eq!(first, second);
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut retry).unwrap()
    else {
        panic!("prepared message delivery must commit");
    };
    let (reply, receipt) = committed_parts(&store, committed);
    assert!(matches!(
        reply,
        crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(Some(_)))
    ));
    assert!(matches!(
        receipt.kind_for(&store).unwrap(),
        crate::OperationCommitReceiptKind::MessageConsumed {
            intercept: delivered,
            sequence,
            cursor_revision,
        } if *delivered == intercept
            && *sequence == first.sequence
            && cursor_revision.owner() == crate::WorkspaceRevisionOwner::Intercept(intercept)
    ));
    let pending = store.prepare_message_wait(intercept).unwrap();
    assert!(
        matches!(
            pending,
            crate::PreparedActiveMessageWait::Pending(wait)
                if wait.intercept() == intercept
        ),
        "the committed message should advance the cursor to Pending"
    );
}

#[test]
fn prepared_message_delivery_rejects_a_stale_phase_without_consuming_the_cursor() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("message-phase").unwrap();
    let intercept = store.begin_intercept(workspace).unwrap();
    store
        .report_file(workspace, "/project/main.jai", "main")
        .unwrap();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::WaitForMessage { intercept })
        .unwrap();

    store
        .advance(workspace, WorkspacePhase::SourcesOpen)
        .unwrap();
    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::StalePreparation {
            owner: crate::WorkspaceRevisionOwner::Lifecycle(handle),
            ..
        }) if handle == workspace
    ));

    let mut retry = store
        .prepare_operation(CompilerIntrinsicRequest::WaitForMessage { intercept })
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(retry) = store.commit_operation(&mut retry).unwrap()
    else {
        panic!("a source-phase message must still be ready");
    };
    let (reply, _) = committed_parts(&store, retry);
    let crate::CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Message(Some(message))) =
        reply
    else {
        panic!("retry must receive the message left at the cursor");
    };
    assert_eq!(message.kind(), crate::WorkspaceMessageKind::File);
}

#[test]
fn explicit_pending_message_wait_survives_a_phase_only_change() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("pending-phase").unwrap();
    let intercept = store.begin_intercept(workspace).unwrap();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::WaitForMessage { intercept })
        .unwrap();

    store.freeze_target(workspace).unwrap();

    let crate::CompilerOperationOutcome::Pending(crate::CompilerOperationPrerequisite::Message(
        wait,
    )) = store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("a phase-only change must preserve the exact pending message wait");
    };
    assert_eq!(wait.intercept(), intercept);
}

#[test]
fn pending_message_wait_observes_publication_through_its_exact_revision() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("pending-message").unwrap();
    let intercept = store.begin_intercept(workspace).unwrap();
    let mut pending = store
        .prepare_active_compiler_message()
        .expect("an empty active intercept is a pending wait");
    let crate::CompilerOperationOutcome::Pending(crate::CompilerOperationPrerequisite::Message(
        wait,
    )) = store.commit_operation(&mut pending).unwrap()
    else {
        panic!("empty active intercept must remain pending");
    };

    store
        .report_file(workspace, "/project/generated.jai", "generated")
        .unwrap();
    assert!(matches!(
        store.validate_revision_stamp(wait.message_revision()),
        Err(WorkspaceError::StalePreparation {
            owner: crate::WorkspaceRevisionOwner::Messages(handle),
            ..
        }) if handle == workspace
    ));
    assert_eq!(wait.intercept(), intercept);
    assert!(
        store
            .prepare_active_compiler_message()
            .unwrap()
            .message_commit()
            .is_some()
    );
}

#[test]
fn linker_search_directories_are_separate_ordered_workspace_inputs() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("link-search-paths").unwrap();
    for path in [b"first".to_vec(), b"second".to_vec(), b"first".to_vec()] {
        store.add_library_search_directory(workspace, path).unwrap();
    }
    assert!(store.options(workspace).unwrap().import_path.is_empty());
    assert_eq!(store.link_search_paths(workspace).unwrap(), vec![
        b"first".to_vec(),
        b"second".to_vec()
    ]);
}

#[test]
fn child_workspace_inherits_compile_time_arguments_and_output_default() {
    let mut store = WorkspaceStore::new();
    let host = store.create_host("host").unwrap();
    let raw_command_line = vec![b"compiler-entry-\xff".to_vec()];
    store
        .set_command_line_arguments(raw_command_line.clone(), Vec::new(), vec![b"jai".to_vec()])
        .unwrap();
    assert_eq!(store.command_line_arguments().0, raw_command_line);
    assert_eq!(store.top_level_command_line(), vec![b"jai".to_vec()]);
    store
        .set_compile_time_command_line(vec![b"alpha".to_vec(), b"beta".to_vec()])
        .unwrap();

    let child = store.create("target").unwrap();
    let options = store.options(child).unwrap();
    assert_eq!(options.compile_time_command_line, vec![
        b"alpha".to_vec(),
        b"beta".to_vec()
    ]);
    assert!(options.do_output);

    let mut no_output = options;
    no_output.do_output = false;
    store.set_options(child, no_output).unwrap();
    assert!(!store.options(child).unwrap().do_output);
    assert_eq!(store.host(), Some(host));
}

#[test]
fn file_messages_carry_the_source_path_not_a_status_string() {
    let mut store = WorkspaceStore::new();
    store.set_source_base("/project").unwrap();
    let workspace = store.create("demo").unwrap();
    store.add_build_file(workspace, "src/main.jai").unwrap();
    store
        .add_build_string(workspace, "<generated>", b"x :: 1;".to_vec(), None, None)
        .unwrap();
    let files = store
        .messages(workspace)
        .unwrap()
        .iter()
        .filter(|message| message.kind() == WorkspaceMessageKind::File)
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 2);
    let expected = format!("/project{}src/main.jai", std::path::MAIN_SEPARATOR);
    assert!(
        matches!(files[0].payload(), WorkspaceMessagePayload::File { fully_pathed_filename, .. } if fully_pathed_filename == expected)
    );
    assert!(
        !files[0].text().contains("added source file"),
        "FILE text must be the path, not a status string"
    );
    assert!(
        matches!(files[1].payload(), WorkspaceMessagePayload::File { fully_pathed_filename, .. } if fully_pathed_filename == "<generated>")
    );
}

#[cfg(unix)]
#[test]
fn compiler_file_messages_restore_raw_path_bytes_at_the_jai_boundary() {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let mut store = WorkspaceStore::new();
    let base = std::ffi::OsString::from_vec(b"/tmp/base-\xff".to_vec());
    store
        .set_source_base(base.as_os_str().as_bytes().to_vec())
        .unwrap();
    let workspace = store.create("raw-file-message").unwrap();
    let name = b"source-\xfe.jai".to_vec();
    store.add_build_file(workspace, name).unwrap();
    let message = store
        .messages(workspace)
        .unwrap()
        .iter()
        .find(|message| message.kind() == WorkspaceMessageKind::File)
        .cloned()
        .expect("FILE message");
    let wire = compiler_message_data(
        message,
        store.phase(workspace).unwrap(),
        store.public_handle(workspace).unwrap(),
    )
    .unwrap();
    assert_eq!(wire.text, b"/tmp/base-\xff/source-\xfe.jai");
    assert_eq!(
        wire.payload.fully_pathed_filename,
        b"/tmp/base-\xff/source-\xfe.jai"
    );
}

#[test]
fn phase_messages_publish_public_compilation_phase_names() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("demo").unwrap();
    store
        .add_build_string(workspace, "main.jai", b"main :: () {}", None, None)
        .unwrap();
    store.advance(workspace, WorkspacePhase::Parsing).unwrap();
    store.advance(workspace, WorkspacePhase::Resolving).unwrap();
    store
        .advance(workspace, WorkspacePhase::Typechecking)
        .unwrap();
    store
        .advance(workspace, WorkspacePhase::TargetCodeReady)
        .unwrap();
    assert!(store.frozen_target(workspace).unwrap().is_some());
    let phases = store
        .messages(workspace)
        .unwrap()
        .iter()
        .filter(|message| message.kind() == WorkspaceMessageKind::Phase)
        .map(WorkspaceMessage::text)
        .collect::<Vec<_>>();
    assert!(phases.iter().any(|phase| phase == "ALL_SOURCE_CODE_PARSED"));
    assert!(phases.iter().any(|phase| phase == "TYPECHECKED_ALL_WE_CAN"));
    assert!(phases.iter().any(|phase| phase == "ALL_TARGET_CODE_BUILT"));
    assert_eq!(
        public_compilation_phase(WorkspacePhase::Linking).name(),
        "PRE_WRITE_EXECUTABLE"
    );
    assert_eq!(
        public_compilation_phase(WorkspacePhase::Complete).name(),
        "POST_WRITE_EXECUTABLE"
    );
    assert_eq!(
        public_compilation_phase(WorkspacePhase::LinkPlanReady).name(),
        "READY_FOR_CUSTOM_LINK_COMMAND"
    );
    // READY is 5, not pipeline-ordered.
    assert_eq!(
        public_compilation_phase(WorkspacePhase::Typechecking).value(),
        1
    );
    assert_eq!(
        public_compilation_phase(WorkspacePhase::LinkPlanReady).value(),
        5
    );
}

#[test]
fn destroyed_workspace_handles_cannot_address_future_state() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("old").unwrap();
    let public_workspace = store.public_handle(workspace).unwrap();
    assert_eq!(store.resolve_public_handle(public_workspace), Ok(workspace));
    assert!(matches!(
        store.resolve_public_handle(0),
        Err(WorkspaceError::InvalidHandle(_))
    ));
    store.destroy(workspace).unwrap();
    assert!(matches!(
        store.options(workspace),
        Err(WorkspaceError::DestroyedWorkspace(_))
    ));
    let replacement = store.create("new").unwrap();
    assert_ne!(workspace, replacement);
    assert!(matches!(
        store.resolve_public_handle(public_workspace),
        Err(WorkspaceError::InvalidHandle(_))
    ));
    assert!(matches!(
        store.report(workspace, "stale"),
        Err(WorkspaceError::DestroyedWorkspace(_))
    ));
}

#[test]
fn compiler_data_authority_revocation_is_observed_without_sharing_the_store() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("authority-worker").unwrap();
    let data = store
        .add_global_data(
            workspace,
            vec![19, 73],
            CompilerDataSegmentIndex::ReadOnly,
            None,
        )
        .unwrap();
    let authority = store.record(workspace).unwrap().global_data[data.slot as usize]
        .authority
        .clone();
    let store_identity = store.identity();
    let (entered, ready) = std::sync::mpsc::channel();
    let (revoked, finished) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        assert_eq!(
            authority.identity(),
            Some(crate::CompilerDataIdentity::Global(data))
        );
        assert!(authority.belongs_to_store_identity(store_identity));
        entered.send(()).unwrap();
        finished.recv().unwrap();
        assert_eq!(authority.identity(), None);
        assert!(!authority.belongs_to_store_identity(store_identity));
    });
    ready.recv().unwrap();
    store.destroy(workspace).unwrap();
    revoked.send(()).unwrap();
    worker
        .join()
        .expect("the authority observes coordinator revocation on its own thread");
}

#[test]
fn file_backed_section_capability_requires_representable_object_access() {
    use CompilerDataSegmentCharacteristics as C;

    use crate::OutputType as O;
    for (kind, custom) in [
        (O::OBJECT_FILE, false),
        (O::STATIC_LIBRARY, false),
        (O::SHARED_LIBRARY, true),
    ] {
        for (access, nonwritable) in [
            (C::READ, true),
            (C::READ | C::WRITE, false),
            (C::READ | C::EXECUTE, true),
        ] {
            let mut store = WorkspaceStore::new();
            let ws = store.create("object-section").unwrap();
            let mut opts = store.options(ws).unwrap();
            select_elf_target(&mut opts);
            opts.output_type = kind;
            opts.commonly_propagated.use_custom_link_command = custom;
            store.set_options(ws, opts).unwrap();
            for (name, supported) in [
                (".init_array", !nonwritable),
                (".init_array.10", !nonwritable),
                (".fini_array", !nonwritable),
                (".fini_array.custom", !nonwritable),
                (".preinit_array", !nonwritable),
                (".preinit_array.callback", !nonwritable),
                (".init_arrays.10", true),
                (".bss.rel.ro", !nonwritable),
                (".bssish", true),
                (".tbss.custom", false),
                (".ctors.custom", true),
                (".data.rel.ro.custom", !nonwritable),
                (".text.code", access != C::READ),
                (".sbss.custom", true),
                (".note.custom", true),
            ] {
                let (handle, actual) = store.add_data_segment(ws, name, access).unwrap();
                assert_eq!(
                    actual, supported,
                    "{kind:?}, custom={custom}, {name:?}, {access:?}"
                );
                if !supported {
                    assert!(matches!(
                        store.add_global_data(
                            ws,
                            vec![17],
                            CompilerDataSegmentIndex::UserSegment,
                            Some(handle)
                        ),
                        Err(WorkspaceError::DataPlacement(_))
                    ));
                }
            }
        }
    }
}

#[test]
fn section_capability_tracks_default_folding_only_on_final_elf_links() {
    use CompilerDataSegmentCharacteristics as C;

    use crate::OutputType as O;
    for (kind, custom, not_default_final) in [
        (O::EXECUTABLE, false, false),
        (O::POSITION_INDEPENDENT_EXECUTABLE, false, false),
        (O::SHARED_LIBRARY, false, false),
        (O::SHARED_LIBRARY, true, true),
        (O::OBJECT_FILE, false, true),
        (O::STATIC_LIBRARY, false, true),
    ] {
        let mut store = WorkspaceStore::new();
        let ws = store.create("section-names").unwrap();
        let mut opts = store.options(ws).unwrap();
        select_elf_target(&mut opts);
        opts.output_type = kind;
        opts.commonly_propagated.use_custom_link_command = custom;
        store.set_options(ws, opts).unwrap();
        for (name, supported) in [
            (".data", true),
            (".data.rel.ro", not_default_final),
            (".data.rel.ro.custom", true),
            (".data.rel.road", true),
            (".init_array", not_default_final),
            (".fini_array", not_default_final),
            (".preinit_array", not_default_final),
            (".init_array.custom", true),
            (".bss.rel.ro", not_default_final),
            (".ctors", not_default_final),
            (".ctors.custom", true),
            (".got", not_default_final),
            (".got.plt", true),
            (".data.extra", true),
            (".dataextra.\"q", true),
            (".data.\"q", not_default_final),
            (".data.rel.ro.\"q", not_default_final),
            (".text.\"q", not_default_final),
            (".textish.\"q", true),
        ] {
            let (handle, actual) = store
                .add_data_segment(ws, name, C::READ | C::WRITE)
                .unwrap();
            assert_eq!(actual, supported, "{kind:?}, custom={custom}, {name:?}");
            assert_eq!(
                store.compiler_sections(ws).unwrap().contains_key(name),
                supported
            );
            if !supported {
                assert!(matches!(
                    store.add_global_data(
                        ws,
                        vec![17],
                        CompilerDataSegmentIndex::UserSegment,
                        Some(handle)
                    ),
                    Err(WorkspaceError::DataPlacement(_))
                ));
            }
        }
    }
}

#[test]
fn workspace_data_segments_and_global_data_are_typed_and_deduplicated() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("data").unwrap();
    let (segment, supported) = store
        .add_data_segment(workspace, ".user", CompilerDataSegmentCharacteristics::READ)
        .unwrap();
    assert!(supported);
    let (same_segment, supported) = store
        .add_data_segment(workspace, ".user", CompilerDataSegmentCharacteristics::READ)
        .unwrap();
    assert!(supported);
    assert_eq!(segment, same_segment);
    assert!(matches!(
        store.add_data_segment(
            workspace,
            ".user",
            CompilerDataSegmentCharacteristics::READ | CompilerDataSegmentCharacteristics::WRITE
        ),
        Err(WorkspaceError::DataPlacement(_))
    ));
    let (unsupported, supported) = store
        .add_data_segment(
            workspace,
            ".zero",
            CompilerDataSegmentCharacteristics::READ | CompilerDataSegmentCharacteristics::ZEROED,
        )
        .unwrap();
    assert!(!supported);
    assert!(matches!(
        store.add_global_data(
            workspace,
            vec![19],
            CompilerDataSegmentIndex::UserSegment,
            Some(unsupported)
        ),
        Err(WorkspaceError::DataPlacement(_))
    ));
    assert!(matches!(
        store.add_global_data(workspace, vec![19], CompilerDataSegmentIndex::Bss, None),
        Err(WorkspaceError::DataPlacement(_))
    ));
    assert_eq!(
        store
            .compiler_sections(workspace)
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [".user"]
    );

    let data = store
        .add_global_data(
            workspace,
            vec![1, 2, 3],
            CompilerDataSegmentIndex::UserSegment,
            Some(segment),
        )
        .unwrap();
    assert_eq!(store.global_data(data).unwrap(), &[1, 2, 3]);
    assert!(matches!(
        store.add_global_data(
            workspace,
            vec![4],
            CompilerDataSegmentIndex::UserSegment,
            None
        ),
        Err(WorkspaceError::UserSegmentRequired)
    ));
    assert!(matches!(
        store.add_global_data(
            workspace,
            vec![5],
            CompilerDataSegmentIndex::ReadOnly,
            Some(segment)
        ),
        Err(WorkspaceError::ForeignWorkspace)
    ));
    assert!(matches!(
        store.add_global_data(
            workspace,
            vec![6],
            CompilerDataSegmentIndex::UserSegment,
            Some(DataSegmentHandle {
                workspace: INVALID_WORKSPACE,
                slot: 0,
            })
        ),
        Err(WorkspaceError::ForeignWorkspace)
    ));
}

#[test]
fn compiler_intrinsic_dispatch_is_typed_and_custom_link_completion_is_idempotent() {
    let mut store = WorkspaceStore::new();
    let workspace = match store
        .dispatch(CompilerIntrinsicRequest::CreateWorkspace {
            name: "dispatch".into(),
        })
        .unwrap()
    {
        CompilerIntrinsicResponse::Workspace(handle) => handle,
        response => panic!("unexpected response: {response:?}"),
    };
    let mut options = match store
        .dispatch(CompilerIntrinsicRequest::GetBuildOptions { workspace })
        .unwrap()
    {
        CompilerIntrinsicResponse::Options(options) => *options,
        response => panic!("unexpected response: {response:?}"),
    };
    options.commonly_propagated.optimization_level = 3;
    store
        .dispatch(CompilerIntrinsicRequest::SetBuildOptions {
            workspace,
            options: Box::new(options),
        })
        .unwrap();
    assert_eq!(
        store
            .options(workspace)
            .unwrap()
            .commonly_propagated
            .optimization_level,
        3
    );
    store
        .dispatch(CompilerIntrinsicRequest::AddLibrarySearchDirectory {
            workspace,
            path: "modules".into(),
        })
        .unwrap();
    store
        .dispatch(CompilerIntrinsicRequest::SetCommandLineArguments {
            user: vec!["--user".into()],
            system: vec!["--system".into()],
        })
        .unwrap();
    let owner = jai_base::UnitInstanceFingerprint([9; 32]);
    store
        .dispatch(CompilerIntrinsicRequest::AddBuildString {
            destination: jai_base::WorkspaceSourceDestination::Program,
            workspace,
            name: "generated.jai".into(),
            bytes: b"main :: () {};".to_vec(),
            origin: None,
            owner: Some(jai_base::SourceOwnerIdentity::Instance(owner)),
        })
        .unwrap();
    assert_eq!(
        store.sources(workspace).unwrap().last().unwrap().owner,
        Some(jai_base::SourceOwnerIdentity::Instance(owner))
    );
    let mut custom_options = store.options(workspace).unwrap();
    custom_options.commonly_propagated.use_custom_link_command = true;
    store
        .dispatch(CompilerIntrinsicRequest::SetBuildOptions {
            workspace,
            options: Box::new(custom_options),
        })
        .unwrap();
    store.freeze_target(workspace).unwrap();
    let phase_before_status = store.phase(workspace).unwrap();
    store
        .dispatch(CompilerIntrinsicRequest::SetWorkspaceStatus {
            workspace,
            status: jai_comptime_protocol::CompilerWorkspaceStatus::Failed,
        })
        .unwrap();
    assert_eq!(store.phase(workspace), Ok(phase_before_status));
    assert_eq!(
        store.compiler_status(workspace),
        Ok(jai_comptime_protocol::CompilerWorkspaceStatus::Failed)
    );
    store
        .dispatch(CompilerIntrinsicRequest::SetWorkspaceStatus {
            workspace,
            status: jai_comptime_protocol::CompilerWorkspaceStatus::Ok,
        })
        .unwrap();
    for phase in [
        WorkspacePhase::Parsing,
        WorkspacePhase::Resolving,
        WorkspacePhase::Typechecking,
        WorkspacePhase::TargetCodeReady,
    ] {
        store.advance(workspace, phase).unwrap();
    }
    store
        .publish_link_plan(workspace, LinkPlanPublication {
            output_path: b"output".to_vec(),
            compiler_objects: vec![b"object.o".to_vec()],
            runtime_objects: Vec::new(),
            search_paths: Vec::new(),
            archive_inputs: Vec::new(),
            libraries: Vec::new(),
            entry_symbol: String::new(),
            dynamic_linker: None,
        })
        .unwrap();
    store
        .dispatch(CompilerIntrinsicRequest::CustomLinkComplete {
            workspace,
            exit_code: 0,
        })
        .unwrap();
    store
        .dispatch(CompilerIntrinsicRequest::CustomLinkComplete {
            workspace,
            exit_code: 0,
        })
        .unwrap();
    store
        .dispatch(CompilerIntrinsicRequest::SetWorkspaceStatus {
            workspace,
            status: jai_comptime_protocol::CompilerWorkspaceStatus::Failed,
        })
        .unwrap();
    assert_eq!(store.phase(workspace), Ok(WorkspacePhase::LinkPlanReady));
    store
        .dispatch(CompilerIntrinsicRequest::SetWorkspaceStatus {
            workspace,
            status: jai_comptime_protocol::CompilerWorkspaceStatus::Ok,
        })
        .unwrap();
    assert!(
        matches!(store.dispatch(CompilerIntrinsicRequest::GetVersionInfo), Ok(CompilerIntrinsicResponse::Text(version)) if version == jai_base::compiler_build_description())
    );
    assert!(
        matches!(store.dispatch(CompilerIntrinsicRequest::GetSourceFiles { workspace }), Ok(CompilerIntrinsicResponse::SourceFiles { run_strings, .. }) if run_strings == vec![b"main :: () {};".to_vec()])
    );
    assert!(
        matches!(store.dispatch(CompilerIntrinsicRequest::GetCommandLineArguments), Ok(CompilerIntrinsicResponse::CommandLineArguments { user, system }) if user == vec![b"--user".to_vec()] && system == vec![b"--system".to_vec()])
    );
}

#[test]
fn source_publication_preserves_non_utf8_file_bytes() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("bytes").unwrap();
    #[cfg(windows)]
    let path = b"C:\\tmp\\x\xed\xa0\x80.jai".to_vec();
    #[cfg(not(windows))]
    let path = b"/tmp/x\xff.jai".to_vec();
    store.add_build_file(workspace, path.clone()).unwrap();
    let sources = store.sources(workspace).unwrap();
    assert_eq!(sources[0].name, path.clone());
    assert!(
        matches!(store.dispatch(CompilerIntrinsicRequest::GetSourceFiles { workspace }), Ok(CompilerIntrinsicResponse::SourceFiles { files, .. }) if files == vec![path])
    );
}

/// A test binary is a development build, so its compiler home is the checkout
/// that owns the `modules/` directory it loads.
#[test]
fn base_path_is_compiler_home() {
    let checkout = std::fs::canonicalize(concat!(env!("CARGO_MANIFEST_DIR"), "/../..")).unwrap();
    let Ok(CompilerIntrinsicResponse::Bytes(base)) =
        WorkspaceStore::new().dispatch(CompilerIntrinsicRequest::GetBasePath)
    else {
        panic!("GetBasePath must answer with bytes");
    };
    assert_eq!(jai_base::path_from_bytes(&base), checkout);
    assert!(checkout.join("modules/Basic/module.jai").is_file());
}

#[test]
fn generated_source_publication_preserves_unit_ownership() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("generated-owners").unwrap();
    let first = jai_base::UnitInstanceFingerprint([7; 32]);
    let second = jai_base::UnitInstanceFingerprint([8; 32]);
    store
        .add_build_string(workspace, "first.jai", b"first :: 1;", None, Some(first))
        .unwrap();
    store
        .add_generated_build_string(workspace, b"second :: 2;", Some(second))
        .unwrap();
    store
        .add_build_file(workspace, b"physical.jai".to_vec())
        .unwrap();
    let sources = store.sources(workspace).unwrap();
    assert_eq!(
        sources[0].owner,
        Some(jai_base::SourceOwnerIdentity::Instance(first))
    );
    assert_eq!(
        sources[1].owner,
        Some(jai_base::SourceOwnerIdentity::Instance(second))
    );
    assert_eq!(sources[2].owner, None);
}

#[test]
fn failed_import_messages_publish_canonical_payload_and_optional_location() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("failed-import").unwrap();
    let location = WorkspaceMessageLocation {
        fully_pathed_filename: b"/project/main.jai".to_vec(),
        line_number: 4,
        character_number: 7,
    };
    store
        .report_failed_import_with_location(
            workspace,
            "missing/module".into(),
            "RJAI3002".into(),
            Some(location.clone()),
        )
        .unwrap();
    let message = store.messages(workspace).unwrap().last().unwrap().clone();
    assert_eq!(message.kind(), WorkspaceMessageKind::FailedImport);
    assert!(
        matches!(message.payload(), WorkspaceMessagePayload::FailedImport { requested_name, diagnostic_code, location: Some(actual) } if requested_name == "missing/module" && diagnostic_code == "RJAI3002" && actual == location)
    );
    let wire = compiler_message_data(
        message,
        store.phase(workspace).unwrap(),
        store.public_handle(workspace).unwrap(),
    )
    .unwrap();
    assert_eq!(
        wire.kind,
        jai_comptime_protocol::CompilerMessageKind::FailedImport
    );
    assert_eq!(wire.payload.requested_name, b"missing/module");
    assert_eq!(wire.payload.diagnostic_code, b"RJAI3002");
    assert_eq!(
        wire.location,
        Some(jai_comptime_protocol::CompilerMessageLocationData {
            fully_pathed_filename: b"/project/main.jai".to_vec(),
            line_number: 4,
            character_number: 7,
        })
    );

    store
        .report_failed_import(workspace, "provider/module".into(), "E_IMPORT".into())
        .unwrap();
    let fallback = store.messages(workspace).unwrap().last().unwrap().clone();
    let fallback_wire = compiler_message_data(
        fallback,
        store.phase(workspace).unwrap(),
        store.public_handle(workspace).unwrap(),
    )
    .unwrap();
    assert_eq!(
        fallback_wire.kind,
        jai_comptime_protocol::CompilerMessageKind::FailedImport
    );
    assert_eq!(fallback_wire.payload.diagnostic_code, b"E_IMPORT");
    assert_eq!(fallback_wire.location, None);

    let mut report = store
        .prepare_operation(CompilerIntrinsicRequest::Report {
            workspace,
            message: "ordinary error".into(),
            location: Some(location.clone()),
            execution_source: None,
            mode: CompilerReportMode::Error,
        })
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut report).unwrap()
    else {
        panic!("ordinary report commits immediately");
    };
    let (reply, _) = committed.into_parts_for(&store).unwrap();
    assert!(matches!(
        reply,
        crate::CompilerOperationReply::Report { .. }
    ));
    let error = store.messages(workspace).unwrap().last().unwrap().clone();
    assert_eq!(
        error.kind(),
        WorkspaceMessageKind::Report(jai_comptime_protocol::CompilerReportMode::Error)
    );
    assert!(
        matches!(
            &error.payload(),
            WorkspaceMessagePayload::Report {
                location: Some(actual),
            } if actual == &location
        ),
        "compiler_report payload: {:?}",
        error.payload()
    );
    assert!(
        compiler_message_data(
            error,
            store.phase(workspace).unwrap(),
            store.public_handle(workspace).unwrap(),
        )
        .is_err(),
        "private Report observations do not have a public Compiler Message tag"
    );
    assert_eq!(
        store.compiler_status(workspace),
        Ok(jai_comptime_protocol::CompilerWorkspaceStatus::Failed)
    );
}

#[test]
fn compiler_report_modes_remain_private_and_do_not_answer_public_waits() {
    let modes = [
        jai_comptime_protocol::CompilerReportMode::Error,
        jai_comptime_protocol::CompilerReportMode::ErrorContinuable,
        jai_comptime_protocol::CompilerReportMode::Warning,
        jai_comptime_protocol::CompilerReportMode::Info,
    ];
    for mode in modes {
        let mut store = WorkspaceStore::new();
        let workspace = store.create("report-modes").unwrap();
        store.open_sources(workspace).unwrap();
        for phase in [
            WorkspacePhase::Parsing,
            WorkspacePhase::Resolving,
            WorkspacePhase::Typechecking,
            WorkspacePhase::TargetCodeReady,
        ] {
            store.advance(workspace, phase).unwrap();
        }
        let intercept = store.begin_intercept(workspace).unwrap();
        let location = WorkspaceMessageLocation {
            fully_pathed_filename: b"/project/main.jai".to_vec(),
            line_number: 12,
            character_number: 9,
        };
        let mut prepared = store
            .prepare_operation(CompilerIntrinsicRequest::Report {
                workspace,
                message: "reported".into(),
                location: Some(location.clone()),
                execution_source: None,
                mode,
            })
            .unwrap();
        let crate::CompilerOperationOutcome::Reply(committed) =
            store.commit_operation(&mut prepared).unwrap()
        else {
            panic!("report modes commit immediately");
        };
        let (reply, _) = committed.into_parts_for(&store).unwrap();
        let crate::CompilerOperationReply::Report { receipt, id, .. } = reply else {
            panic!("report reply retains its observation");
        };
        let observed = receipt.report(&id).expect("journaled compiler report");
        let expected_severity = match mode {
            jai_comptime_protocol::CompilerReportMode::Error
            | jai_comptime_protocol::CompilerReportMode::ErrorContinuable => {
                jai_base::Severity::Error
            },
            jai_comptime_protocol::CompilerReportMode::Warning => jai_base::Severity::Warning,
            jai_comptime_protocol::CompilerReportMode::Info => jai_base::Severity::Info,
        };
        assert_eq!(observed.mode, mode);
        assert_eq!(observed.diagnostic().severity, expected_severity);
        let message = store.messages(workspace).unwrap().last().unwrap().clone();
        assert_eq!(message.kind(), WorkspaceMessageKind::Report(mode));
        assert_eq!(message.payload(), WorkspaceMessagePayload::Report {
            location: Some(location.clone()),
        });
        assert!(
            compiler_message_data(
                message,
                store.phase(workspace).unwrap(),
                store.public_handle(workspace).unwrap(),
            )
            .is_err()
        );
        assert_eq!(take_intercept_message(&mut store, intercept).unwrap(), None);
        let expected_phase = match mode {
            jai_comptime_protocol::CompilerReportMode::Error
            | jai_comptime_protocol::CompilerReportMode::ErrorContinuable => WorkspacePhase::Failed,
            jai_comptime_protocol::CompilerReportMode::Warning
            | jai_comptime_protocol::CompilerReportMode::Info => WorkspacePhase::Complete,
        };
        store.complete_without_link(workspace).unwrap();
        assert_eq!(store.phase(workspace).unwrap(), expected_phase);
        let phase = take_intercept_message(&mut store, intercept)
            .unwrap()
            .expect("public PHASE");
        assert_eq!(phase.kind(), WorkspaceMessageKind::Phase);
        let complete = take_intercept_message(&mut store, intercept)
            .unwrap()
            .expect("public COMPLETE");
        assert_eq!(complete.kind(), WorkspaceMessageKind::Complete);
        assert_eq!(take_intercept_message(&mut store, intercept).unwrap(), None);
    }
}

#[test]
fn zero_fill_uses_its_own_section_kind_and_keeps_builtin_identity_unclaimed() {
    use CompilerDataSegmentCharacteristics as C;
    use CompilerDataSegmentIndex as I;
    use jai_semantic_model::{NativeDataFlags as F, NativeSection as S};
    let mut store = WorkspaceStore::new();
    let ws = store.create("zero-admission").unwrap();
    let mut options = store.options(ws).unwrap();
    select_elf_target(&mut options);
    store.set_options(ws, options).unwrap();
    let z = C::READ | C::WRITE | C::ZEROED;
    let bss = store.add_global_data(ws, vec![0; 7], I::Bss, None).unwrap();
    let (claimed, ok) = store
        .add_data_segment(ws, ".rjai.bss", C::READ | C::WRITE)
        .unwrap();
    assert!(ok);
    let initialized = store
        .add_global_data(ws, vec![73], I::UserSegment, Some(claimed))
        .unwrap();
    for (name, expected) in [
        (".init_array", false),
        (".init_array.named", true),
        (".bss.rel.ro", false),
        (".bss.rel.ro.custom", true),
        (r#".rjai.ordinary"\name"#, true),
        (".tbss.custom", false),
        (".data.rel.road", true),
    ] {
        let (_, offered) = store.add_data_segment(ws, name, z).unwrap();
        assert_eq!(offered, expected, "{name}");
    }
    let (named, ok) = store.add_data_segment(ws, ".rjai.user.zero", z).unwrap();
    assert!(ok);
    assert!(matches!(
        store.add_global_data(ws, vec![0, 7], I::UserSegment, Some(named)),
        Err(WorkspaceError::DataPlacement(_))
    ));
    let empty = store
        .add_global_data(ws, vec![], I::UserSegment, Some(named))
        .unwrap();
    assert_eq!(empty.slot, 2);
    let globals = store.compiler_global_data(ws).unwrap();
    assert_eq!(globals.len(), 3);
    let section = globals[bss.slot as usize].placement.segment_name().unwrap();
    assert_ne!(section, ".rjai.bss");
    assert_eq!(
        store.compiler_sections(ws).unwrap()[section],
        S::ZeroFill(F::Writable)
    );
    assert_eq!(
        store.compiler_sections(ws).unwrap()[".rjai.bss"],
        S::FileBacked(F::Writable)
    );
    assert_eq!(store.global_data(initialized).unwrap(), vec![73]);
}

#[cfg(windows)]
#[test]
fn file_message_preserves_wtf8_and_rejects_malformed_guest_paths_before_admission() {
    let mut store = WorkspaceStore::new();
    store.set_source_base(br"C:\src").unwrap();
    let workspace = store.create("paths").unwrap();
    assert!(matches!(
        store.add_build_file(workspace, b"bad-\xff.jai"),
        Err(WorkspaceError::InvalidMessage(_))
    ));
    assert!(store.sources(workspace).unwrap().is_empty());
    let name = b"valid-\xed\xa0\x80.jai";
    store.add_build_file(workspace, name).unwrap();
    let message = store.messages(workspace).unwrap().last().unwrap().clone();
    let wire = compiler_message_data(
        message,
        store.phase(workspace).unwrap(),
        store.public_handle(workspace).unwrap(),
    )
    .unwrap();
    assert_eq!(
        wire.payload.fully_pathed_filename,
        b"C:\\src\\valid-\xed\xa0\x80.jai"
    );
    assert_eq!(wire.text, wire.payload.fully_pathed_filename);
}

#[test]
fn native_segment_names_fit_the_selected_output_without_truncation_or_folding() {
    use CompilerDataSegmentCharacteristics as C;
    use jai_semantic_model::{FrozenTarget, Target};

    use crate::OutputType as O;
    for (arch, output, name, supported) in [
        (Target::WindowsX64, O::OBJECT_FILE, ".longname", true),
        (Target::WindowsX64, O::EXECUTABLE, ".longname", false),
        (Target::WindowsX64, O::EXECUTABLE, ".exactly", true),
        (Target::WindowsX64, O::EXECUTABLE, ".foo$A", false),
        (Target::MacosX64, O::EXECUTABLE, "abcdefghijklmnop", true),
        (Target::MacosX64, O::EXECUTABLE, "abcdefghijklmnopq", false),
        (Target::MacosX64, O::OBJECT_FILE, "one,two", false),
    ] {
        let mut store = WorkspaceStore::new();
        let ws = store.create("native-sections").unwrap();
        let mut options = store.options(ws).unwrap();
        options.apply_frozen_target(&FrozenTarget::of(arch));
        options.output_type = output;
        store.set_options(ws, options).unwrap();
        assert_eq!(
            store.add_data_segment(ws, name, C::READ).unwrap().1,
            supported,
            "{arch:?} {output:?} {name}"
        );
        store
            .add_global_data(ws, vec![0; 7], CompilerDataSegmentIndex::Bss, None)
            .unwrap();
        let globals = store.compiler_global_data(ws).unwrap();
        assert!(globals[0].placement.section().is_zero_fill());
    }
}

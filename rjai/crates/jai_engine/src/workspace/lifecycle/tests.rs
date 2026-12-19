use super::*;
use crate::{
    CompilerDataSegmentCharacteristics, CompilerDataSegmentIndex, CpuTag, LinkPlanPublication,
    OperatingSystemTag, compiler_message_data,
};

// Publication and freeze retain one admitted target interpretation.
#[test]
fn publication_and_freeze_retain_custom_coff_and_requested_language_os() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("bootloader").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.os_target = OperatingSystemTag::LINUX;
    options.commonly_propagated.cpu_target = CpuTag::X64;
    options.output_type = crate::OutputType::OBJECT_FILE;
    options.commonly_propagated.use_custom_link_command = true;
    options
        .commonly_propagated
        .llvm_options
        .target_system_triple = "x86_64-unknown-windows".into();
    store.set_options(workspace, options).unwrap();
    let configured = store.configured_target(workspace).unwrap();
    assert_eq!(
        store
            .options(workspace)
            .unwrap()
            .commonly_propagated
            .os_target,
        OperatingSystemTag::LINUX
    );
    assert_eq!(
        configured.language_os(),
        jai_semantic_model::TargetOs::Linux
    );
    assert_eq!(
        configured.physical(),
        jai_semantic_model::Target::WindowsX64
    );
    assert_eq!(
        configured.semantic().object_format(),
        jai_semantic_model::ObjectFormat::Coff
    );
    assert_eq!(
        configured.semantic().abi(),
        jai_semantic_model::TargetAbi::Win64
    );
    assert_eq!(store.freeze_target(workspace).unwrap(), configured);
    let mut changed = store.options(workspace).unwrap();
    changed.commonly_propagated.cpu_target = CpuTag::ARM64;
    assert!(store.set_options(workspace, changed).is_err());
    assert_eq!(store.require_frozen_target(workspace).unwrap(), configured);
}

// Hosted cross-OS refusal preserves the existing publication.
#[test]
fn hosted_cross_os_options_are_refused_without_replacing_the_publication() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("hosted").unwrap();
    let before = store.options(workspace).unwrap();
    let target_before = store.configured_target(workspace).unwrap();
    let mut offered = before.clone();
    offered.commonly_propagated.os_target = OperatingSystemTag::LINUX;
    offered.commonly_propagated.cpu_target = CpuTag::X64;
    offered
        .commonly_propagated
        .llvm_options
        .target_system_triple = "x86_64-unknown-windows".into();
    let error = store.set_options(workspace, offered).unwrap_err();
    assert!(
        matches!(error, WorkspaceError::InvalidOptions(ref message) if message.contains("LINUX") && message.contains("windows"))
    );
    assert_eq!(store.options(workspace).unwrap(), before);
    assert_eq!(store.configured_target(workspace).unwrap(), target_before);
}

// CUSTOM maps only to wasm64 and memory64.
#[test]
fn custom_cpu_selects_only_wasm_and_lists_supported_combinations_on_refusal() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("wasm").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.os_target = OperatingSystemTag::LINUX;
    options.commonly_propagated.cpu_target = CpuTag::CUSTOM;
    let error = store.set_options(workspace, options.clone()).unwrap_err();
    assert!(
        matches!(error, WorkspaceError::InvalidOptions(ref message) if message.contains("LINUX/CUSTOM") && message.contains("WASM/CUSTOM") && message.contains("supported combinations:"))
    );
    options.commonly_propagated.os_target = OperatingSystemTag::WASM;
    store.set_options(workspace, options).unwrap();
    let target = store.configured_target(workspace).unwrap();
    assert_eq!(target.physical(), jai_semantic_model::Target::Wasm64);
    assert_eq!(target.semantic().pointer_size(), 8);
    assert_eq!(target.codegen_triple(), "wasm64-unknown-unknown");
}

#[test]
fn workspace_rejects_unsupported_target_before_source_phases() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("unsupported-target").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.os_target = OperatingSystemTag::ANDROID;
    options.commonly_propagated.cpu_target = CpuTag::X64;
    let error = store.set_options(workspace, options).unwrap_err();
    assert!(
        matches!(error, WorkspaceError::InvalidOptions(message) if message.contains("unsupported target combination ANDROID/X64") && message.contains("supported combinations:"))
    );
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Created);

    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.os_target = OperatingSystemTag::LINUX;
    options.commonly_propagated.cpu_target = CpuTag::ARM64;
    store.set_options(workspace, options).unwrap();
    assert_eq!(
        store.configured_target(workspace).unwrap().physical(),
        jai_semantic_model::Target::LinuxArm64
    );
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Created);

    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.cpu_target = CpuTag::X64;
    options
        .commonly_propagated
        .llvm_options
        .target_system_triple = "aarch64-unknown-linux-gnu".into();
    let error = store.set_options(workspace, options).unwrap_err();
    assert!(
        matches!(error, WorkspaceError::InvalidOptions(message) if message.contains("contradict") && message.contains("aarch64"))
    );
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Created);
}

#[test]
fn terminal_transition_is_the_only_complete_producer() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("terminal").unwrap();
    store.advance(workspace, WorkspacePhase::Failed).unwrap();
    let messages = store.messages(workspace).unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.kind() == WorkspaceMessageKind::Complete)
            .count(),
        1
    );
    assert!(matches!(
        messages.last().unwrap().payload(),
        WorkspaceMessagePayload::Complete {
            error_code: CompilerCompletionError::CompilationFailed,
            final_status: WorkspacePhase::Failed,
            ..
        }
    ));
    assert!(matches!(
        store.advance(workspace, WorkspacePhase::SourcesOpen),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Failed,
            requested: WorkspacePhase::SourcesOpen
        })
    ));

    let status_workspace = store.create("status-terminal").unwrap();
    store
        .set_workspace_status(
            status_workspace,
            jai_comptime_protocol::CompilerWorkspaceStatus::Failed,
        )
        .unwrap();
    assert_eq!(store.phase(status_workspace), Ok(WorkspacePhase::Created));
    assert_eq!(
        store.messages(status_workspace).unwrap().len(),
        1,
        "a status write does not publish lifecycle messages"
    );
    store.open_sources(status_workspace).unwrap();
    for phase in [
        WorkspacePhase::Parsing,
        WorkspacePhase::Resolving,
        WorkspacePhase::Typechecking,
        WorkspacePhase::TargetCodeReady,
    ] {
        store.advance(status_workspace, phase).unwrap();
    }
    store
        .advance(status_workspace, WorkspacePhase::Complete)
        .unwrap();
    assert_eq!(store.phase(status_workspace), Ok(WorkspacePhase::Failed));
    let phase = store
        .messages(status_workspace)
        .unwrap()
        .iter()
        .find(|message| {
            message.kind() == WorkspaceMessageKind::Phase
                && matches!(message.payload(), WorkspaceMessagePayload::Phase {
                    phase: WorkspacePhase::Failed,
                    ..
                })
        })
        .unwrap()
        .clone();
    assert!(matches!(phase.payload(), WorkspaceMessagePayload::Phase {
        linker_exit_code: None,
        ..
    }));
    let terminal_message_count = store.messages(status_workspace).unwrap().len();
    store
        .set_workspace_status(
            status_workspace,
            jai_comptime_protocol::CompilerWorkspaceStatus::Ok,
        )
        .unwrap();
    assert_eq!(
        store.phase(status_workspace),
        Ok(WorkspacePhase::Failed),
        "status acknowledgment does not restart a terminal workspace"
    );
    assert_eq!(
        store.messages(status_workspace).unwrap().len(),
        terminal_message_count,
        "status acknowledgment does not synthesize messages"
    );
    let wire = compiler_message_data(
        phase.clone(),
        store.phase(status_workspace).unwrap(),
        store.public_handle(status_workspace).unwrap(),
    )
    .unwrap();
    assert_eq!(
        wire.payload.linker_exit_code, None,
        "a status-only failure does not claim a linker exit code"
    );
}

#[test]
fn store_operations_publish_source_target_no_link_and_failure_in_order() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("store-operations").unwrap();
    store.open_sources(workspace).unwrap();
    store.ready_target(workspace).unwrap();
    assert!(store.frozen_target(workspace).unwrap().is_some());
    store.complete_without_link(workspace).unwrap();
    assert_eq!(store.phase(workspace), Ok(WorkspacePhase::Complete));
    let phases = store
        .messages(workspace)
        .unwrap()
        .iter()
        .filter_map(|message| match message.payload() {
            WorkspaceMessagePayload::Phase { phase, .. } => Some(phase),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(phases, vec![
        WorkspacePhase::Created,
        WorkspacePhase::SourcesOpen,
        WorkspacePhase::Parsing,
        WorkspacePhase::Resolving,
        WorkspacePhase::Typechecking,
        WorkspacePhase::TargetCodeReady,
        WorkspacePhase::Complete
    ]);

    let failed = store.create("atomic-failure").unwrap();
    let before = store.clone();
    assert!(
        matches!(store.prepare_failure_with_injected_failure(failed, "original failure"), Err(WorkspaceError::Allocation(message)) if message == "injected failure publication failure")
    );
    assert_eq!(store, before);
    store.publish_failure(failed, "original failure").unwrap();
    assert_eq!(store.phase(failed), Ok(WorkspacePhase::Failed));
    let messages = store.messages(failed).unwrap();
    assert!(
        matches!(messages[messages.len() - 3].payload(), WorkspaceMessagePayload::Error { diagnostic, .. } if diagnostic == "original failure")
    );
    assert!(matches!(
        messages[messages.len() - 2].payload(),
        WorkspaceMessagePayload::Phase {
            phase: WorkspacePhase::Failed,
            ..
        }
    ));
    assert!(matches!(
        messages.last().unwrap().payload(),
        WorkspaceMessagePayload::Complete {
            error_code: CompilerCompletionError::CompilationFailed,
            final_status: WorkspacePhase::Failed,
            ..
        }
    ));
    assert_eq!(before.phase(failed), Ok(WorkspacePhase::Created));
}

#[test]
fn target_readiness_only_publishes_forward_phases() {
    let admitted = [
        WorkspacePhase::Created,
        WorkspacePhase::SourcesOpen,
        WorkspacePhase::Parsing,
        WorkspacePhase::Resolving,
        WorkspacePhase::Typechecking,
    ];
    let full_path = [
        WorkspacePhase::Created,
        WorkspacePhase::SourcesOpen,
        WorkspacePhase::Parsing,
        WorkspacePhase::Resolving,
        WorkspacePhase::Typechecking,
        WorkspacePhase::TargetCodeReady,
    ];
    for (index, phase) in admitted.into_iter().enumerate() {
        let mut store = WorkspaceStore::new();
        let workspace = store.create(format!("ready-target-{phase:?}")).unwrap();
        for next in full_path.into_iter().skip(1).take(index) {
            store.advance(workspace, next).unwrap();
        }
        assert_eq!(store.phase(workspace), Ok(phase));
        assert!(store.frozen_target(workspace).unwrap().is_none());
        let message_count = store.messages(workspace).unwrap().len();

        store.ready_target(workspace).unwrap();

        assert_eq!(store.phase(workspace), Ok(WorkspacePhase::TargetCodeReady));
        assert!(store.frozen_target(workspace).unwrap().is_some());
        let published = store.messages(workspace).unwrap()[message_count..]
            .iter()
            .filter_map(|message| match message.payload() {
                WorkspaceMessagePayload::Phase { phase, .. } => Some(phase),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(published, full_path[index + 1..]);
    }

    let mut store = WorkspaceStore::new();
    let workspace = store.create("ready-target-idempotent").unwrap();
    store.ready_target(workspace).unwrap();
    let before = store.clone();
    store.ready_target(workspace).unwrap();
    assert_eq!(store, before);

    for rejected in [
        WorkspacePhase::Linking,
        WorkspacePhase::Complete,
        WorkspacePhase::Failed,
        WorkspacePhase::Cancelled,
    ] {
        let mut store = WorkspaceStore::new();
        let workspace = store
            .create(format!("ready-target-reject-{rejected:?}"))
            .unwrap();
        store.ready_target(workspace).unwrap();
        let publish = |store: &mut WorkspaceStore| {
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
        };
        match rejected {
            WorkspacePhase::Linking => {
                publish(&mut store);
                store.advance(workspace, WorkspacePhase::Linking).unwrap();
            },
            WorkspacePhase::Complete => {
                publish(&mut store);
                store.advance(workspace, WorkspacePhase::Linking).unwrap();
                store.advance(workspace, WorkspacePhase::Complete).unwrap();
            },
            WorkspacePhase::Failed | WorkspacePhase::Cancelled => {
                store.advance(workspace, rejected).unwrap()
            },
            _ => unreachable!(),
        }
        let before = store.clone();
        assert!(
            matches!(store.ready_target(workspace), Err(WorkspaceError::InvalidPhase { phase, requested: WorkspacePhase::TargetCodeReady }) if phase == rejected)
        );
        assert_eq!(store, before);
    }
}

#[test]
fn no_link_completion_preserves_terminal_idempotence() {
    for terminal in [
        WorkspacePhase::Complete,
        WorkspacePhase::Failed,
        WorkspacePhase::Cancelled,
    ] {
        let mut store = WorkspaceStore::new();
        let workspace = store.create(format!("no-link-{terminal:?}")).unwrap();
        if terminal == WorkspacePhase::Complete {
            store.complete_without_link(workspace).unwrap();
        } else {
            store.advance(workspace, terminal).unwrap();
        }
        let before = store.clone();
        store.complete_without_link(workspace).unwrap();
        assert_eq!(store, before);
    }
}

#[test]
fn workspace_rejects_frozen_options_and_invalid_transitions() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.optimization_level = 4;
    assert!(matches!(
        store.set_options(workspace, options),
        Err(WorkspaceError::InvalidOptions(_))
    ));
    store
        .advance(workspace, WorkspacePhase::SourcesOpen)
        .unwrap();
    store.advance(workspace, WorkspacePhase::Parsing).unwrap();
    let options = store.options(workspace).unwrap();
    assert!(matches!(
        store.set_options(workspace, options),
        Err(WorkspaceError::InvalidPhase { .. })
    ));
    assert!(matches!(
        store.advance(workspace, WorkspacePhase::Created),
        Err(WorkspaceError::InvalidPhase { .. })
    ));
}

#[test]
fn workspace_state_owns_target_link_and_terminal_outcomes() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("state-owner").unwrap();
    assert!(matches!(
        store.state(workspace).unwrap(),
        WorkspaceState::Created { target: None }
    ));

    let target = store.freeze_target(workspace).unwrap();
    assert!(
        matches!(store.state(workspace).unwrap(), WorkspaceState::Created { target: Some(ref actual) } if actual == &target)
    );
    store.ready_target(workspace).unwrap();
    assert!(
        matches!(store.state(workspace).unwrap(), WorkspaceState::TargetCodeReady { target: ref actual } if actual == &target)
    );

    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.use_custom_link_command = true;
    store.set_options(workspace, options).unwrap_err();

    // The link mode is part of the options admitted before target code is
    // ready; changing it after that boundary cannot create a second lane.
    let mut store = WorkspaceStore::new();
    let workspace = store.create("custom-state-owner").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.use_custom_link_command = true;
    store.set_options(workspace, options).unwrap();
    store.ready_target(workspace).unwrap();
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
    assert!(matches!(
        store.state(workspace).unwrap(),
        WorkspaceState::CustomLinkPending { .. }
    ));
    store.custom_link_command_is_complete(workspace, 0).unwrap();
    assert!(matches!(
        store.state(workspace).unwrap(),
        WorkspaceState::CustomLinkCompleted { exit_code: 0, .. }
    ));
    store.begin_linking(workspace).unwrap();
    assert!(matches!(
        store.state(workspace).unwrap(),
        WorkspaceState::Linking {
            custom_link: CustomLinkState::Completed { exit_code: 0 },
            ..
        }
    ));
    let completion = store
        .prepare_output_completion(workspace, crate::PublishedOutput {
            path: "/tmp/published-cache.so".into(),
            kind: crate::OutputType::DYNAMIC_LIBRARY,
        })
        .unwrap();
    completion.apply(&mut store).unwrap();
    let receipt = store.completion(workspace).unwrap().unwrap();
    assert_eq!(receipt.custom_link, CustomLinkState::Completed {
        exit_code: 0
    });
    assert_eq!(receipt.executable_name(), b"published-cache.so");
    assert_eq!(
        receipt.output().unwrap().kind,
        crate::OutputType::DYNAMIC_LIBRARY
    );
    assert!(matches!(
        store.begin_linking(workspace),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Complete,
            requested: WorkspacePhase::Linking
        })
    ));
    assert!(matches!(
        store.custom_link_command_is_complete(workspace, 0),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Complete,
            requested: WorkspacePhase::LinkPlanReady
        })
    ));
}

#[test]
fn post_target_compilation_mutations_are_rejected_by_the_owner_state() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("frozen-mutations").unwrap();
    store.ready_target(workspace).unwrap();
    let options = store.options(workspace).unwrap();
    assert!(matches!(
        store.set_options(workspace, options),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::TargetCodeReady,
            ..
        })
    ));
    assert!(matches!(
        store.add_build_string(workspace, "late.jai", b"late :: 1;".to_vec(), None, None),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::TargetCodeReady,
            requested: WorkspacePhase::SourcesOpen
        })
    ));
    assert!(matches!(
        store.add_build_file(workspace, "late.jai"),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::TargetCodeReady,
            requested: WorkspacePhase::SourcesOpen
        })
    ));
    store
        .add_library_search_directory(workspace, "late")
        .unwrap();
    assert!(matches!(
        store.add_data_segment(workspace, ".late", CompilerDataSegmentCharacteristics::READ),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::TargetCodeReady,
            requested: WorkspacePhase::Typechecking
        })
    ));
    assert!(matches!(
        store.add_global_data(workspace, vec![1], CompilerDataSegmentIndex::ReadOnly, None),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::TargetCodeReady,
            requested: WorkspacePhase::Typechecking
        })
    ));

    let explicitly_frozen = store.create("explicitly-frozen").unwrap();
    store.freeze_target(explicitly_frozen).unwrap();
    let explicitly_frozen_options = store.options(explicitly_frozen).unwrap();
    assert!(matches!(
        store.set_options(explicitly_frozen, explicitly_frozen_options),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Created,
            ..
        })
    ));
    assert!(matches!(
        store.add_build_string(
            explicitly_frozen,
            "late.jai",
            b"late :: 1;".to_vec(),
            None,
            None,
        ),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Created,
            requested: WorkspacePhase::SourcesOpen
        })
    ));
    assert!(matches!(
        store.freeze_target(explicitly_frozen),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Created,
            requested: WorkspacePhase::TargetCodeReady
        })
    ));
}

#[test]
fn output_completion_retains_publication_after_workspace_destruction() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("retained-output").unwrap();
    store.ready_target(workspace).unwrap();
    let prepared = store
        .prepare_output_completion(workspace, crate::PublishedOutput {
            path: "/tmp/actual-primary-73".into(),
            kind: crate::OutputType::EXECUTABLE,
        })
        .unwrap();
    assert!(store.completion(workspace).unwrap().is_none());
    prepared.apply(&mut store).unwrap();
    let receipt = store.completion(workspace).unwrap().unwrap();
    assert!(store.messages(workspace).unwrap().iter().any(|message| matches!(
        message.payload(),
        WorkspaceMessagePayload::Complete { executable_name, .. } if executable_name == b"actual-primary-73"
    )));
    store.destroy(workspace).unwrap();
    assert!(store.completion(workspace).is_err());
    assert_eq!(
        receipt.output().unwrap().path,
        std::path::Path::new("/tmp/actual-primary-73")
    );
}

#[test]
fn no_output_and_failure_never_publish_the_configured_name() {
    for failed in [false, true] {
        let mut store = WorkspaceStore::new();
        let workspace = store.create("no-publication").unwrap();
        let mut options = store.options(workspace).unwrap();
        options.output_executable_name = b"stale-program".to_vec();
        store.set_options(workspace, options).unwrap();
        if failed {
            store
                .publish_failure(workspace, "deliberate failure")
                .unwrap();
            assert!(store.completion(workspace).unwrap().is_none());
        } else {
            store.complete_without_link(workspace).unwrap();
            assert!(
                store
                    .completion(workspace)
                    .unwrap()
                    .unwrap()
                    .output()
                    .is_none()
            );
        }
        assert!(store.messages(workspace).unwrap().iter().any(|message| matches!(
            message.payload(),
            WorkspaceMessagePayload::Complete { executable_name, .. } if executable_name.is_empty()
        )));
    }
}

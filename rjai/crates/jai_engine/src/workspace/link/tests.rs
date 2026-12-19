use jai_comptime_protocol::CompilerCompletionError;

use super::*;
use crate::{CompilerDataSegmentIndex, CpuTag, OperatingSystemTag, compiler_message_data};

#[test]
fn custom_link_handshake_publishes_typed_deterministic_messages() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("custom-link").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.use_custom_link_command = true;
    options.commonly_propagated.os_target = OperatingSystemTag::LINUX;
    options.commonly_propagated.cpu_target = CpuTag::X64;
    options.output_path = "/tmp/custom-link-demo".into();
    options.output_executable_name = b"custom-link-demo".to_vec();
    options.additional_linker_arguments = vec!["-z".into(), "now".into()];
    store.set_options(workspace, options).unwrap();
    store
        .add_build_string(
            workspace,
            "generated.jai",
            b"main :: () {};".to_vec(),
            None,
            None,
        )
        .unwrap();
    let (segment, _) = store
        .add_data_segment(workspace, ".user", CompilerDataSegmentCharacteristics::READ)
        .unwrap();
    store
        .add_global_data(
            workspace,
            vec![1, 2, 3],
            CompilerDataSegmentIndex::UserSegment,
            Some(segment),
        )
        .unwrap();
    store.freeze_target(workspace).unwrap();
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
            output_path: b"/tmp/custom-link-demo".to_vec(),
            compiler_objects: vec![
                b"/tmp/z.o".to_vec(),
                b"/tmp/x\xff.o".to_vec(),
                b"/tmp/x\xff.o".to_vec(),
            ],
            runtime_objects: vec![b"/tmp/runtime.o".to_vec(), b"/tmp/runtime.o".to_vec()],
            search_paths: vec![
                b"/tmp/zlib".to_vec(),
                b"/tmp/x\xff-lib".to_vec(),
                b"/tmp/x\xff-lib".to_vec(),
            ],
            archive_inputs: vec![
                b"/tmp/first.a".to_vec(),
                b"/tmp/second.so".to_vec(),
                b"/tmp/first.a".to_vec(),
            ],
            libraries: vec!["first".into(), ":libsecond.so.2".into(), "first".into()],
            entry_symbol: "_start".into(),
            dynamic_linker: Some(b"/lib64/ld-\xff.so".to_vec()),
        })
        .unwrap();
    let messages = store.messages(workspace).unwrap();
    let ready = messages
        .iter()
        .find(|message| {
            matches!(message.payload(), WorkspaceMessagePayload::Phase {
                phase: WorkspacePhase::LinkPlanReady,
                ..
            })
        })
        .expect("READY_FOR_CUSTOM_LINK_COMMAND phase");
    let WorkspaceMessagePayload::Phase {
        link: Some(manifest),
        ..
    } = ready.payload()
    else {
        panic!(
            "the custom link phase carries no link: {:?}",
            ready.payload()
        );
    };
    assert_eq!(manifest.target, "linux-x86_64");
    assert_eq!(manifest.output_type, "executable");
    assert_eq!(manifest.entry_symbol, "_start");
    assert_eq!(
        manifest.dynamic_linker.as_deref(),
        Some(b"/lib64/ld-\xff.so".as_slice())
    );
    assert_eq!(manifest.compiler_objects, vec![
        b"/tmp/z.o".to_vec(),
        b"/tmp/x\xff.o".to_vec(),
        b"/tmp/x\xff.o".to_vec()
    ]);
    assert_eq!(manifest.runtime_objects, vec![
        b"/tmp/runtime.o".to_vec(),
        b"/tmp/runtime.o".to_vec()
    ]);
    assert_eq!(manifest.search_paths, vec![
        b"/tmp/zlib".to_vec(),
        b"/tmp/x\xff-lib".to_vec(),
        b"/tmp/x\xff-lib".to_vec()
    ]);
    assert_eq!(manifest.archive_inputs, vec![
        b"/tmp/first.a".to_vec(),
        b"/tmp/second.so".to_vec(),
        b"/tmp/first.a".to_vec()
    ]);
    assert_eq!(manifest.libraries, ["first", ":libsecond.so.2", "first"]);
    let wire = compiler_message_data(
        ready.clone(),
        store.phase(workspace).unwrap(),
        store.public_handle(workspace).unwrap(),
    )
    .unwrap();
    assert_eq!(
        (wire.kind, wire.phase),
        (jai_comptime_protocol::CompilerMessageKind::Phase, 5)
    );
    assert_eq!(
        wire.payload.compiler_generated_object_files,
        manifest.compiler_objects
    );
    assert_eq!(wire.payload.support_object_files, manifest.runtime_objects);
    assert_eq!(wire.payload.system_libraries, vec![
        b"first".to_vec(),
        b":libsecond.so.2".to_vec(),
        b"first".to_vec(),
    ]);
    assert_eq!(wire.payload.user_libraries, manifest.archive_inputs);
    assert_eq!(manifest.source_inputs, vec![b"generated.jai".to_vec()]);
    assert_eq!(
        manifest
            .global_data
            .iter()
            .map(|data| data.byte_count)
            .collect::<Vec<_>>(),
        vec![3]
    );
    assert_eq!(manifest.additional_linker_arguments, vec!["-z", "now"]);
    assert_eq!(
        store.link_search_paths(workspace).unwrap(),
        manifest.search_paths
    );
    assert_eq!(
        store.custom_link_state(workspace).unwrap(),
        CustomLinkState::Pending
    );

    store
        .custom_link_command_is_complete(workspace, 17)
        .unwrap();
    assert_eq!(
        store.custom_link_state(workspace).unwrap(),
        CustomLinkState::Completed { exit_code: 17 }
    );
    assert!(matches!(
        store.advance(workspace, WorkspacePhase::Linking),
        Err(WorkspaceError::InvalidPhase { .. })
    ));
    store.advance(workspace, WorkspacePhase::Failed).unwrap();
    let messages = store.messages(workspace).unwrap();
    assert!(matches!(
        messages.iter().rev().nth(1).unwrap().payload(),
        WorkspaceMessagePayload::Phase {
            linker_exit_code: None,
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
}

#[test]
fn custom_link_failure_is_terminal_and_retains_typed_outcome() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("custom-failure-state").unwrap();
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
    store
        .custom_link_command_is_complete(workspace, 17)
        .unwrap();
    store
        .publish_custom_link_failure(workspace, 17, "custom linker failed")
        .unwrap();
    assert!(
        matches!(store.state(workspace).unwrap(), WorkspaceState::Failed { custom_link: CustomLinkState::Failed { exit_code: Some(17), message }, .. } if message == "custom linker failed")
    );
    assert!(matches!(
        store.custom_link_command_is_complete(workspace, 17),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Failed,
            requested: WorkspacePhase::LinkPlanReady
        })
    ));
    let messages = store.messages(workspace).unwrap();
    assert!(
        matches!(messages.iter().rev().nth(2).unwrap().payload(), WorkspaceMessagePayload::Error { diagnostic, .. } if diagnostic == "custom linker failed")
    );
    assert!(matches!(
        messages.last().unwrap().payload(),
        WorkspaceMessagePayload::Complete {
            error_code: CompilerCompletionError::CompilationFailed,
            final_status: WorkspacePhase::Failed,
            ..
        }
    ));
}

#[test]
fn late_search_registration_invalidates_only_the_affected_link_plan() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("late-search").unwrap();
    let other = store.create("other").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.use_custom_link_command = true;
    store.set_options(workspace, options).unwrap();
    let mut registration = store
        .prepare_operation(crate::CompilerIntrinsicRequest::AddLibrarySearchDirectory {
            workspace,
            path: "lib".into(),
        })
        .unwrap();
    store.ready_target(workspace).unwrap();
    let mut publication = LinkPlanPublication {
        output_path: b"demo".to_vec(),
        compiler_objects: vec![b"demo.o".to_vec()],
        runtime_objects: Vec::new(),
        search_paths: Vec::new(),
        archive_inputs: Vec::new(),
        libraries: Vec::new(),
        entry_symbol: String::new(),
        dynamic_linker: None,
    };
    let stale = store
        .prepare_link_plan(workspace, publication.clone())
        .unwrap();
    store.commit_operation(&mut registration).unwrap();
    let before = store.clone();
    assert!(matches!(
        stale.publish(&mut store),
        Err(WorkspaceError::StalePreparation {
            owner: WorkspaceRevisionOwner::LinkSearchPaths(handle),
            ..
        }) if handle == workspace
    ));
    assert_eq!(store, before);

    publication.search_paths = vec![b"/resolved/lib".to_vec(); 2];
    let prepared = store
        .prepare_link_plan(workspace, publication.clone())
        .unwrap();
    store
        .add_library_search_directory(workspace, "lib")
        .unwrap();
    store
        .add_library_search_directory(other, "different")
        .unwrap();
    assert_eq!(store.link_search_paths(workspace).unwrap(), &[
        b"lib".to_vec()
    ]);
    prepared.publish(&mut store).unwrap();
    assert!(matches!(
        store.add_library_search_directory(workspace, "lib"),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::LinkPlanReady,
            ..
        })
    ));
    assert_eq!(
        store.link_search_paths(workspace).unwrap(),
        publication.search_paths
    );
}

#[test]
fn link_plan_preparation_is_atomic_exclusive_and_apply_only() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("atomic-link-plan").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.commonly_propagated.use_custom_link_command = true;
    store.set_options(workspace, options).unwrap();
    store
        .add_build_string(
            workspace,
            "fixed.jai",
            b"main :: () {}".to_vec(),
            None,
            None,
        )
        .unwrap();
    store.freeze_target(workspace).unwrap();
    for phase in [
        WorkspacePhase::Parsing,
        WorkspacePhase::Resolving,
        WorkspacePhase::Typechecking,
        WorkspacePhase::TargetCodeReady,
    ] {
        store.advance(workspace, phase).unwrap();
    }
    let publication = LinkPlanPublication {
        output_path: b"/fixed/final.o".to_vec(),
        compiler_objects: vec![b"/fixed/final.o".to_vec()],
        runtime_objects: Vec::new(),
        search_paths: Vec::new(),
        archive_inputs: Vec::new(),
        libraries: Vec::new(),
        entry_symbol: String::new(),
        dynamic_linker: None,
    };
    let before = store.clone();
    assert!(
        matches!(store.prepare_link_plan_with_injected_failure(workspace, publication.clone()), Err(WorkspaceError::Allocation(message)) if message == "injected link-plan publication failure")
    );
    assert_eq!(store, before);
    let prepared = store
        .prepare_link_plan(workspace, publication.clone())
        .unwrap();
    drop(prepared);
    assert_eq!(store, before);
    store.advance(workspace, WorkspacePhase::Cancelled).unwrap();
    assert_eq!(store.phase(workspace).unwrap(), WorkspacePhase::Cancelled);
    assert!(matches!(
        store.add_library_search_directory(workspace, "cancelled"),
        Err(WorkspaceError::InvalidPhase {
            phase: WorkspacePhase::Cancelled,
            ..
        })
    ));

    let mut applied_store = before;
    let prepared = applied_store
        .prepare_link_plan(workspace, publication)
        .unwrap();
    let manifest = prepared.publish(&mut applied_store).unwrap();
    assert_eq!(manifest.output_path, b"/fixed/final.o");
    assert_eq!(
        applied_store.phase(workspace).unwrap(),
        WorkspacePhase::LinkPlanReady
    );
    assert_eq!(
        applied_store.custom_link_state(workspace).unwrap(),
        CustomLinkState::Pending
    );
}

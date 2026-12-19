use super::*;
use crate::CompilerIntrinsicRequest;

#[test]
fn generated_string_receipt_retains_its_private_template_source_owner() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("template-source").unwrap();
    let template = jai_base::TemplateSourceOwnerIssuer.issue(jai_base::UnitFingerprint::physical(
        "/template.jai",
        "test",
        "test",
        "user",
    ));
    let owner = jai_base::SourceOwnerIdentity::Template(template);
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::AddBuildString {
            workspace,
            destination: jai_base::WorkspaceSourceDestination::Program,
            name: b"generated.jai".to_vec(),
            bytes: b"generated :: 23;".to_vec(),
            origin: None,
            owner: Some(owner),
        })
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("source publication has no pending external work")
    };
    let (_, receipt) = committed.into_parts_for(&store).unwrap();
    let crate::OperationCommitReceiptKind::AcceptedWorkspaceInput(accepted) =
        receipt.kind_for(&store).unwrap()
    else {
        panic!("source publication must return its accepted input")
    };
    assert_eq!(accepted.owner, Some(owner));
    let source = &store.sources(workspace).unwrap()[accepted.source_index.0];
    assert_eq!(source.owner, Some(owner));
    assert_eq!(source.bytes, b"generated :: 23;");
}

#[test]
fn rejected_build_string_draft_can_retry_without_mutating_previous_sources() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("build-string-retry").unwrap();
    store
        .add_build_string(workspace, "first.jai", b"first()".to_vec(), None, None)
        .unwrap();
    let mut prepared = store
        .prepare_operation(CompilerIntrinsicRequest::AddBuildString {
            destination: jai_base::WorkspaceSourceDestination::Program,
            workspace,
            name: b"second.jai".to_vec(),
            bytes: b"second()".to_vec(),
            origin: None,
            owner: None,
        })
        .unwrap();
    let mut foreign_store = WorkspaceStore::new();

    assert!(matches!(
        foreign_store.commit_operation(&mut prepared),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    let (published, counts) =
        crate::workspace::test_helpers::measure_source_publication_writer(|| {
            store.commit_operation(&mut prepared)
        });
    let crate::CompilerOperationOutcome::Reply(committed) = published.unwrap() else {
        panic!("a valid AddBuildString request commits immediately");
    };
    committed.into_parts_for(&store).unwrap();
    assert_eq!(counts, Default::default());
    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::PreparationConsumed)
    ));
    let sources = store.sources(workspace).unwrap();
    assert_eq!(sources.len(), 2);
    assert_eq!(sources[1].name, b"second.jai");
    assert_eq!(sources[0].bytes, b"first()");
    assert_eq!(sources[1].bytes, b"second()");
}

#[test]
fn targeted_build_string_keeps_its_destination_across_refusal_and_repeated_emission() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("targeted-input").unwrap();
    let file = jai_base::UnitInstanceFingerprint([29; 32]);
    let destination = jai_base::WorkspaceSourceDestination::File {
        module: jai_base::ModuleRootFingerprint::from_instance(file),
        file,
    };
    let prepare = || {
        store
            .prepare_operation(CompilerIntrinsicRequest::AddBuildString {
                workspace,
                destination,
                name: b"<generated>".to_vec(),
                bytes: b"get_secret :: () -> int { return secret; }".to_vec(),
                origin: None,
                owner: None,
            })
            .unwrap()
    };
    let mut first = prepare();
    let mut second = prepare();
    let mut foreign = WorkspaceStore::new();
    assert!(matches!(
        foreign.commit_operation(&mut first),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert!(store.sources(workspace).unwrap().is_empty());
    store.commit_operation(&mut first).unwrap();
    store.commit_operation(&mut second).unwrap();
    let sources = store.sources(workspace).unwrap();
    assert_eq!(sources.len(), 2);
    assert!(
        sources
            .iter()
            .all(|source| source.destination == destination)
    );
    assert_ne!(sources[0].input, sources[1].input);
    assert!(store.commit_operation(&mut first).is_err());
    assert_eq!(store.sources(workspace).unwrap().len(), 2);
}

#[test]
fn add_build_file_payload_tracks_the_lexical_source_base() {
    let mut store = WorkspaceStore::new();
    store.set_source_base(b"/first-base".to_vec()).unwrap();
    let workspace = store.create("files").unwrap();
    let request = CompilerIntrinsicRequest::AddBuildFile {
        workspace,
        path: b"src/main.jai".to_vec(),
    };
    let mut prepared = store.prepare_operation(request.clone()).unwrap();
    let mut foreign_store = WorkspaceStore::new();
    assert!(matches!(
        foreign_store.commit_operation(&mut prepared),
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    store.set_source_base(b"/second-base".to_vec()).unwrap();

    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::StalePreparation {
            owner: crate::WorkspaceRevisionOwner::SourceBase,
            ..
        })
    ));
    assert!(
        matches!(
            store.commit_operation(&mut prepared),
            Err(WorkspaceError::StalePreparation {
                owner: crate::WorkspaceRevisionOwner::SourceBase,
                ..
            })
        ),
        "a stale source-file draft is rejected without being consumed"
    );
    assert!(store.sources(workspace).unwrap().is_empty());
    assert_eq!(store.messages(workspace).unwrap().len(), 1);

    let mut prepared = store.prepare_operation(request).unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("a prepared source file is admitted immediately");
    };
    committed.into_parts_for(&store).unwrap();
    let message = store
        .messages(workspace)
        .unwrap()
        .last()
        .expect("admitted file message");
    let expected = format!("/second-base{}src/main.jai", std::path::MAIN_SEPARATOR);
    assert_eq!(message.text(), expected);
    assert!(matches!(
        message.payload(),
        WorkspaceMessagePayload::File {
            fully_pathed_filename,
            source_identity,
            enclosing_import,
            from_a_string,
        } if fully_pathed_filename == expected
            && source_identity == expected
            && enclosing_import.is_none()
            && !from_a_string
    ));
}

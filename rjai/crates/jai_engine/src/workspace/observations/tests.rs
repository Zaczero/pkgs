use jai_base::{
    FileId, LineIndex, SourceFile, SourceKind, SourceOrigin, SourceOriginParent, SourceRevision,
    TextRange, UnitInstanceFingerprint,
};

use super::*;

fn source(revision: u64, bytes: &'static [u8]) -> Arc<SourceOriginSnapshot> {
    source_at(revision, "/project/main.jai", bytes)
}

fn source_at(revision: u64, path: &'static str, bytes: &'static [u8]) -> Arc<SourceOriginSnapshot> {
    let source: Arc<[u8]> = Arc::from(bytes);
    Arc::new(SourceOriginSnapshot::new(
        UnitInstanceFingerprint([revision as u8; 32]),
        SourceFile {
            id: FileId(20),
            path: path.into(),
            kind: SourceKind::Physical,
            revision: SourceRevision(revision),
            lines: LineIndex::new(&source),
            source,
            origin: None,
        },
        &[],
    ))
}

fn location(line_number: i64) -> WorkspaceMessageLocation {
    WorkspaceMessageLocation {
        fully_pathed_filename: b"/project/main.jai".to_vec(),
        line_number,
        character_number: 1,
    }
}

fn publish_report(
    store: &mut WorkspaceStore,
    workspace: WorkspaceHandle,
    message: &str,
    location: Option<WorkspaceMessageLocation>,
    execution_source: Option<Arc<SourceOriginSnapshot>>,
    mode: CompilerReportMode,
) -> Result<(ObservationReceipt, ObservationId), WorkspaceError> {
    let mut prepared = store.prepare_operation(crate::CompilerIntrinsicRequest::Report {
        workspace,
        message: message.into(),
        location,
        execution_source,
        mode,
    })?;
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared)?
    else {
        return Err(WorkspaceError::InvalidMessage(
            "report operation unexpectedly became pending".into(),
        ));
    };
    let (reply, _) = committed.into_parts_for(store)?;
    match reply {
        crate::CompilerOperationReply::Report { receipt, id, .. } => Ok((receipt, id)),
        _ => Err(WorkspaceError::InvalidMessage(
            "report operation returned a different reply".into(),
        )),
    }
}

#[test]
fn report_source_distinguishes_absence_from_a_retired_workspace() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("report-source").unwrap();
    assert!(
        store
            .report_source(workspace, b"/project/missing.jai", None)
            .unwrap()
            .is_none()
    );

    store.destroy(workspace).unwrap();
    assert!(matches!(
        store.report_source(workspace, b"/project/missing.jai", None),
        Err(WorkspaceError::DestroyedWorkspace(handle)) if handle == workspace
    ));
    let execution_source = source(3, b"source\n");
    assert!(matches!(
        store.report_source(
            workspace,
            b"/project/main.jai",
            Some(execution_source.as_ref())
        ),
        Err(WorkspaceError::DestroyedWorkspace(handle)) if handle == workspace
    ));
}

#[test]
fn report_observations_survive_workspace_rollback_and_destruction() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("reported").unwrap();
    store
        .select_report_sources(workspace, vec![source(1, b"first\nsecond\n")].into())
        .unwrap();
    let baseline = store.clone();
    publish_report(
        &mut store,
        workspace,
        "source report",
        Some(location(2)),
        None,
        CompilerReportMode::Error,
    )
    .unwrap();
    let receipt = store.observation_receipt();
    assert_eq!(receipt.end(), 1);
    assert_eq!(receipt.has_errors(), Ok(true));
    assert!(matches!(
        receipt.materialize().unwrap().reports[0]
            .record
            .diagnostic
            .file(),
        Some(FileId(20))
    ));

    store = baseline;
    store.destroy(workspace).unwrap();

    let projection = receipt.materialize().unwrap();
    assert_eq!(projection.reports.len(), 1);
    assert_eq!(
        projection.reports[0].record.diagnostic.message,
        "source report"
    );
    assert_eq!(
        projection.reports[0]
            .workspace
            .as_ref()
            .map(|workspace| workspace.name.as_str()),
        Some("reported")
    );
    let source = projection
        .sources
        .get(projection.reports[0].record.source.unwrap())
        .unwrap();
    assert_eq!(source.bytes.as_ref(), b"first\nsecond\n");
    assert_eq!(source.lines.line_count(), 3);
}

#[test]
fn report_receipts_are_fixed_prefixes_and_preserve_identical_emissions() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("prefixes").unwrap();
    let empty = store.observation_receipt();
    store.report(workspace, "same text").unwrap();
    let first = store.observation_receipt();
    store.report(workspace, "same text").unwrap();
    let second = store.observation_receipt();

    assert_eq!(empty.end(), 0);
    assert_eq!(first.end(), 1);
    assert_eq!(second.end(), 2);
    assert_eq!(first.join(&second).unwrap().end(), 2);
    let projection = second.materialize().unwrap();
    assert_eq!(projection.reports.len(), 2);
    for report in &projection.reports {
        assert_eq!(report.record.diagnostic.message, "same text");
    }

    let other = WorkspaceStore::new().observation_receipt();
    assert_eq!(
        first.join(&other),
        Err(WorkspaceError::ObservationScopeMismatch)
    );
}

#[test]
fn execution_source_wins_and_later_catalogue_revisions_do_not_change_reports() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("source-revisions").unwrap();
    let old = source(1, b"old source\n");
    let new = source(2, b"new source\n");
    store
        .select_report_sources(workspace, vec![Arc::clone(&new)].into())
        .unwrap();
    publish_report(
        &mut store,
        workspace,
        "old report",
        Some(location(1)),
        Some(Arc::clone(&old)),
        CompilerReportMode::Error,
    )
    .unwrap();
    store
        .select_report_sources(workspace, vec![Arc::clone(&old), new].into())
        .unwrap();
    publish_report(
        &mut store,
        workspace,
        "ambiguous report",
        Some(location(1)),
        None,
        CompilerReportMode::Error,
    )
    .unwrap();

    let projection = store.observation_receipt().materialize().unwrap();
    assert_eq!(projection.reports.len(), 2);
    let old_source = projection
        .sources
        .get(projection.reports[0].record.source.unwrap())
        .unwrap();
    assert_eq!(old_source.bytes.as_ref(), b"old source\n");
    assert_eq!(projection.reports[1].record.source, None);
    assert!(
        projection.reports[1]
            .record
            .diagnostic
            .notes
            .iter()
            .any(|note| note.message.contains("/project/main.jai:1"))
    );
}

#[test]
fn report_preparation_retains_catalog_source_range_and_ancestry() {
    let mut store = WorkspaceStore::new();
    let report_workspace = store.create("report-owner").unwrap();
    let source_workspace = store.create("source-owner").unwrap();
    let prior_source = source_at(6, "/project/prior.jai", b"prior report\n");
    publish_report(
        &mut store,
        report_workspace,
        "prior source report",
        Some(WorkspaceMessageLocation {
            fully_pathed_filename: b"/project/prior.jai".to_vec(),
            line_number: 1,
            character_number: 1,
        }),
        Some(Arc::clone(&prior_source)),
        CompilerReportMode::Info,
    )
    .unwrap();
    let parent = source(4, b"template source\n");
    let generated_owner = UnitInstanceFingerprint([5; 32]);
    let generated_bytes: Arc<[u8]> = Arc::from(&b"first line\n  bad;\n"[..]);
    let generated = Arc::new(SourceOriginSnapshot::new(
        generated_owner,
        SourceFile {
            id: FileId(21),
            path: "/project/generated.jai".into(),
            kind: SourceKind::Generated,
            revision: SourceRevision(5),
            lines: LineIndex::new(&generated_bytes),
            source: generated_bytes,
            origin: Some(SourceOrigin {
                parent: SourceOriginParent::External(parent),
                call_site: TextRange::new(3, 7),
                definition_site: Some(TextRange::new(10, 14)),
                label: "generated from template".into(),
            }),
        },
        &[],
    ));
    store
        .select_report_sources(source_workspace, vec![generated].into())
        .unwrap();
    let report_location = WorkspaceMessageLocation {
        fully_pathed_filename: b"/project/generated.jai".to_vec(),
        line_number: 2,
        character_number: 3,
    };

    let (receipt, id) = publish_report(
        &mut store,
        report_workspace,
        "generated diagnostic",
        Some(report_location.clone()),
        None,
        CompilerReportMode::Warning,
    )
    .unwrap();
    let report = receipt.report(&id).unwrap();
    assert_eq!(report.mode, CompilerReportMode::Warning);
    assert_eq!(report.location, Some(report_location));
    assert_eq!(report.diagnostic().severity, Severity::Warning);
    assert_eq!(report.diagnostic().file(), Some(FileId(21)));
    assert_eq!(report.diagnostic().range(), TextRange::new(13, 14));

    let generated_source = report.source().unwrap();
    assert_eq!(
        generated_source.semantic_owner,
        Some(jai_base::SourceOwnerIdentity::Instance(generated_owner))
    );
    assert_eq!(generated_source.bytes.as_ref(), b"first line\n  bad;\n");
    let origin = generated_source.origin.as_ref().unwrap();
    assert_eq!(origin.call_site, TextRange::new(3, 7));
    assert_eq!(origin.definition_site, Some(TextRange::new(10, 14)));
    assert_eq!(origin.label, "generated from template");
    let parent_source = report.sources().get(origin.parent).unwrap();
    assert_eq!(parent_source.bytes.as_ref(), b"template source\n");
    assert_eq!(
        parent_source.semantic_owner,
        Some(jai_base::SourceOwnerIdentity::Instance(
            UnitInstanceFingerprint([4; 32])
        ))
    );

    let projection = receipt.materialize().unwrap();
    let projected_source = projection
        .sources
        .get(projection.reports[1].record.source.unwrap())
        .unwrap();
    assert_eq!(
        projected_source.semantic_owner,
        Some(jai_base::SourceOwnerIdentity::Instance(generated_owner))
    );
    assert_eq!(projected_source.bytes.as_ref(), b"first line\n  bad;\n");
    let origin = projected_source.origin.as_ref().unwrap();
    assert_eq!(origin.call_site, TextRange::new(3, 7));
    assert_eq!(origin.definition_site, Some(TextRange::new(10, 14)));
    assert_eq!(origin.label, "generated from template");
    let parent_source = projection.sources.get(origin.parent).unwrap();
    assert_eq!(parent_source.bytes.as_ref(), b"template source\n");
    assert_eq!(
        parent_source.semantic_owner,
        Some(jai_base::SourceOwnerIdentity::Instance(
            UnitInstanceFingerprint([4; 32])
        ))
    );
}

#[test]
fn local_report_source_does_not_depend_on_other_workspaces() {
    let mut store = WorkspaceStore::new();
    let report_workspace = store.create("local-report-source").unwrap();
    let other_workspace = store.create("other-report-source").unwrap();
    store
        .select_report_sources(report_workspace, vec![source(1, b"selected\n")].into())
        .unwrap();
    let mut prepared = store
        .prepare_operation(crate::CompilerIntrinsicRequest::Report {
            workspace: report_workspace,
            message: "local source report".into(),
            location: Some(location(1)),
            execution_source: None,
            mode: CompilerReportMode::Info,
        })
        .unwrap();

    store
        .select_report_sources(other_workspace, vec![source(2, b"other\n")].into())
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("local-source report must commit after an unrelated catalog update");
    };
    let (reply, _) = committed.into_parts_for(&store).unwrap();
    let crate::CompilerOperationReply::Report { receipt, id, .. } = reply else {
        panic!("report reply retains its observation");
    };
    let report = receipt.report(&id).unwrap();
    let captured = report.source().unwrap();
    assert_eq!(captured.bytes.as_ref(), b"selected\n");
    let projection = receipt.materialize().unwrap();
    assert_eq!(
        projection
            .sources
            .get(projection.reports[0].record.source.unwrap())
            .unwrap()
            .bytes
            .as_ref(),
        b"selected\n"
    );
}

#[test]
fn local_report_source_revision_invalidates_prepared_report() {
    let mut store = WorkspaceStore::new();
    let report_workspace = store.create("stale-local-report-source").unwrap();
    store
        .select_report_sources(report_workspace, vec![source(1, b"before\n")].into())
        .unwrap();
    let mut prepared = store
        .prepare_operation(crate::CompilerIntrinsicRequest::Report {
            workspace: report_workspace,
            message: "stale local source report".into(),
            location: Some(location(1)),
            execution_source: None,
            mode: CompilerReportMode::Info,
        })
        .unwrap();
    let messages_before = store.messages(report_workspace).unwrap().len();

    store
        .select_report_sources(report_workspace, vec![source(2, b"after\n")].into())
        .unwrap();
    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::StalePreparation {
            owner: WorkspaceRevisionOwner::ReportSources(handle),
            ..
        }) if handle == report_workspace
    ));
    assert!(
        matches!(
            store.commit_operation(&mut prepared),
            Err(WorkspaceError::StalePreparation {
                owner: WorkspaceRevisionOwner::ReportSources(handle),
                ..
            }) if handle == report_workspace
        ),
        "a rejected caller-owned report draft remains available for another attempt"
    );
    assert_eq!(
        store.messages(report_workspace).unwrap().len(),
        messages_before,
        "a stale report adds no workspace message"
    );
    assert_eq!(store.observation_receipt().end(), 0);
}

#[test]
fn report_source_work_and_last_graph_drop_stay_outside_publication() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("report-publication").unwrap();
    let execution_source = source(1, b"reported line\n");
    let source_bytes = Arc::downgrade(&execution_source.source.source);
    let source_visits_before = crate::workspace::test_helpers::source_visit_count();
    let source_drops_before = crate::workspace::test_helpers::source_owner_drop_count();
    let mut prepared = store
        .prepare_operation(crate::CompilerIntrinsicRequest::Report {
            workspace,
            message: "source-backed report".into(),
            location: Some(location(1)),
            execution_source: Some(Arc::clone(&execution_source)),
            mode: CompilerReportMode::Warning,
        })
        .unwrap();
    drop(execution_source);
    assert!(
        crate::workspace::test_helpers::source_visit_count() > source_visits_before,
        "report source lookup and diagnostic capture happen during preparation"
    );
    assert!(
        source_bytes.upgrade().is_some(),
        "the prepared report retains source bytes after its execution input is dropped"
    );
    let mut foreign_store = WorkspaceStore::new();
    let (rejected, rejected_counts) =
        crate::workspace::test_helpers::measure_source_publication_writer(|| {
            foreign_store.commit_operation(&mut prepared)
        });
    assert!(matches!(
        rejected,
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(rejected_counts, Default::default());
    assert!(source_bytes.upgrade().is_some());

    let (published, publication_counts) =
        crate::workspace::test_helpers::measure_source_publication_writer(|| {
            let result = store.commit_operation(&mut prepared);
            assert!(
                source_bytes.upgrade().is_some(),
                "the journal retains report source bytes throughout publication"
            );
            result
        });
    let crate::CompilerOperationOutcome::Reply(committed) = published.unwrap() else {
        panic!("a report commits immediately");
    };
    assert_eq!(
        publication_counts,
        Default::default(),
        "report publication does not revisit sources or destroy the prepared source graph"
    );
    let (reply, _) = committed.into_parts_for(&store).unwrap();
    assert!(matches!(
        store.commit_operation(&mut prepared),
        Err(WorkspaceError::PreparationConsumed)
    ));
    let crate::CompilerOperationReply::Report {
        mode,
        message,
        receipt,
        id,
    } = reply
    else {
        panic!("report publication retains its observation receipt");
    };
    assert_eq!(mode, CompilerReportMode::Warning);
    assert_eq!(message, "source-backed report");
    let projection = receipt.materialize().unwrap();
    {
        let report = receipt.report(&id).unwrap();
        assert_eq!(report.diagnostic().message, message.as_str());
        let report_source = report.source().unwrap();
        assert_eq!(report_source.bytes.as_ref(), b"reported line\n");
        let projected_source = projection
            .sources
            .get(projection.reports[0].record.source.unwrap())
            .unwrap();
        assert_eq!(projected_source.bytes.as_ref(), b"reported line\n");
        assert_ne!(
            std::ptr::from_ref(report_source),
            std::ptr::from_ref(projected_source),
            "the report-local source and the merged projection retain distinct references"
        );
    }

    drop(receipt);
    drop(projection);
    drop(store);
    assert!(
        source_bytes.upgrade().is_none(),
        "the report's last source graph is released after the workspace writer"
    );
    assert_eq!(
        crate::workspace::test_helpers::source_owner_drop_count(),
        source_drops_before + 1,
        "the report source graph is finally released after publication"
    );
}

#[test]
fn rejected_report_draft_releases_its_last_source_owner_after_the_writer() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("rejected-report-publication").unwrap();
    let execution_source = source(3, b"rejected line\n");
    let source_bytes = Arc::downgrade(&execution_source.source.source);
    let source_visits_before = crate::workspace::test_helpers::source_visit_count();
    let source_drops_before = crate::workspace::test_helpers::source_owner_drop_count();
    let mut prepared = store
        .prepare_operation(crate::CompilerIntrinsicRequest::Report {
            workspace,
            message: "rejected source-backed report".into(),
            location: Some(location(1)),
            execution_source: Some(Arc::clone(&execution_source)),
            mode: CompilerReportMode::Info,
        })
        .unwrap();
    drop(execution_source);
    assert!(crate::workspace::test_helpers::source_visit_count() > source_visits_before);
    assert!(source_bytes.upgrade().is_some());

    let foreign_store = std::cell::RefCell::new(WorkspaceStore::new());
    let (rejected, writer_counts) =
        crate::workspace::test_helpers::measure_source_publication_writer(|| {
            let mut foreign_store = foreign_store.borrow_mut();
            let result = foreign_store.commit_operation(&mut prepared);
            assert!(
                source_bytes.upgrade().is_some(),
                "rejected admission must leave the source graph with its caller"
            );
            result
        });
    assert!(matches!(
        rejected,
        Err(WorkspaceError::ForeignStoreAuthority)
    ));
    assert_eq!(writer_counts, Default::default());
    assert!(source_bytes.upgrade().is_some());
    assert_eq!(store.observation_receipt().end(), 0);

    drop(prepared);
    assert!(
        source_bytes.upgrade().is_none(),
        "the rejected report's last source owner is released after the writer scope"
    );
    assert_eq!(
        crate::workspace::test_helpers::source_owner_drop_count(),
        source_drops_before + 1
    );
    drop(foreign_store);
    drop(store);
}

#[test]
fn execution_report_source_does_not_depend_on_workspace_source_catalog() {
    let mut store = WorkspaceStore::new();
    let report_workspace = store.create("execution-report-source").unwrap();
    store
        .select_report_sources(report_workspace, vec![source(2, b"workspace\n")].into())
        .unwrap();
    let execution_source = source(1, b"execution\n");
    let mut prepared = store
        .prepare_operation(crate::CompilerIntrinsicRequest::Report {
            workspace: report_workspace,
            message: "execution source report".into(),
            location: Some(location(1)),
            execution_source: Some(Arc::clone(&execution_source)),
            mode: CompilerReportMode::Info,
        })
        .unwrap();

    store
        .select_report_sources(
            report_workspace,
            vec![source(3, b"later workspace\n")].into(),
        )
        .unwrap();
    let crate::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut prepared).unwrap()
    else {
        panic!("execution-source report must ignore workspace source revisions");
    };
    let (reply, _) = committed.into_parts_for(&store).unwrap();
    let crate::CompilerOperationReply::Report { receipt, id, .. } = reply else {
        panic!("report reply retains its observation");
    };
    let report = receipt.report(&id).unwrap();
    let captured = report.source().unwrap();
    assert_eq!(captured.bytes.as_ref(), b"execution\n");
    let projection = receipt.materialize().unwrap();
    assert_eq!(
        projection
            .sources
            .get(projection.reports[0].record.source.unwrap())
            .unwrap()
            .bytes
            .as_ref(),
        b"execution\n"
    );
}

#[test]
fn explicit_exit_is_an_ordered_terminal_observation() {
    let mut store = WorkspaceStore::new();
    let first = store.record_compile_time_exit(23);
    let second = store.record_compile_time_exit(0);
    let receipt = store.observation_receipt();
    assert_eq!(receipt.termination().unwrap().unwrap().status(), 23);
    assert_eq!(first.id().position(), 0);
    assert_eq!(second.id().position(), 1);
    assert!(receipt.contains_termination(&first).unwrap());
    assert!(receipt.contains_termination(&second).unwrap());
    assert_eq!(receipt.materialize().unwrap().reports.len(), 0);
}

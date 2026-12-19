use super::*;

#[test]
fn report_capture_keeps_retained_primary_related_and_cause_snapshots() {
    let mut db = SourceDb::new();
    for index in 0..42 {
        db.add_file(format!("/project/dummy-{index}.jai"), Vec::new());
    }
    let root_file = db.add_file("/project/root.jai", b"root_old();\n".to_vec());
    assert_eq!(root_file, FileId(42));
    let root_revision = db.get(root_file).unwrap().revision;
    let root_source = Arc::new(SourceOriginSnapshot::new(
        UnitInstanceFingerprint([1; 32]),
        db.get(root_file).unwrap().clone(),
        &[],
    ));
    let provider_source = retained_source(
        root_file,
        root_revision,
        2,
        "/project/provider.jai",
        b"provider line\nstop_here();\n",
    );
    let effect_source = retained_source(
        root_file,
        root_revision,
        3,
        "/project/effect.jai",
        b"older source\ncause_here();\n",
    );
    let root_span =
        DiagnosticSourceSpan::new(Arc::clone(&root_source), TextRange::new(0, 8)).unwrap();
    let provider_span =
        DiagnosticSourceSpan::new(Arc::clone(&provider_source), TextRange::new(14, 23)).unwrap();
    let effect_span =
        DiagnosticSourceSpan::new(Arc::clone(&effect_source), TextRange::new(13, 23)).unwrap();

    let mut primary = Diagnostic::coded(
        DiagnosticCode::CTFE_FAILURE,
        Severity::Error,
        root_span.range(),
        "compile-time execution failed",
    )
    .with_identity(DiagnosticIdentity::from_kind(
        DiagnosticIdentityKind::JaiCtfeCoordinatorPrimary,
    ))
    .with_arguments([DiagnosticArgument::count(17)])
    .with_retained_source(root_span);
    primary.notes.push(
        Diagnostic::new(
            Severity::Note,
            provider_span.range(),
            "The compile-time code stopped here.",
        )
        .with_retained_source(provider_span),
    );
    let cause = crate::SemanticCause::source(
        Diagnostic::new(Severity::Error, effect_span.range(), "host effect failed")
            .with_retained_source(effect_span),
    );
    let cause_diagnostic = cause.diagnostic().clone();

    // A live SourceDb keeps the same FileId but advances to different bytes.
    // Capture must use the retained revision carried by the diagnostic.
    let replacement_revision = db
        .replace(root_file, b"root_new_and_different_length();\n")
        .unwrap();
    assert!(replacement_revision > root_revision);
    let (sources, mut records) = DiagnosticSourceArena::capture_diagnostics(&db, [primary]);
    assert_eq!(records.len(), 1);
    let captured_root = sources
        .get(
            records[0]
                .source
                .expect("retained root binds before report construction"),
        )
        .expect("captured root revision");
    assert_eq!(captured_root.file, root_file);
    assert_eq!(captured_root.revision, root_revision);
    assert_eq!(
        captured_root.semantic_owner,
        Some(crate::SourceOwnerIdentity::Instance(
            UnitInstanceFingerprint([1; 32])
        ))
    );
    assert_eq!(captured_root.bytes.as_ref(), b"root_old();\n");
    let group =
        DiagnosticCascadeGroup::new(records.pop().unwrap()).with_causes([DiagnosticReportRecord {
            diagnostic: cause_diagnostic,
            source: None,
        }]);
    let report = DiagnosticReport::new(
        sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: Some(crate::UnitId(0)),
            sequence: 0,
        },
        group,
    );
    drop(root_source);
    drop(provider_source);
    drop(effect_source);
    drop(cause);
    drop(db);

    let records = report.groups()[0].records().collect::<Vec<_>>();
    assert_eq!(records.len(), 3);
    let root = report
        .sources
        .get(records[0].source.expect("root source binding"))
        .expect("captured root");
    let provider = report
        .sources
        .get(records[1].source.expect("provider source binding"))
        .expect("captured provider");
    let effect = report
        .sources
        .get(records[2].source.expect("cause source binding"))
        .expect("captured effect source");

    assert_eq!(root.file, root_file);
    assert_eq!(root.revision, root_revision);
    assert_eq!(
        root.semantic_owner,
        Some(crate::SourceOwnerIdentity::Instance(
            UnitInstanceFingerprint([1; 32])
        ))
    );
    assert_eq!(root.path, "/project/root.jai");
    assert_eq!(root.bytes.as_ref(), b"root_old();\n");
    assert_eq!(records[0].diagnostic.file(), Some(root_file));
    assert_eq!(records[0].diagnostic.range(), TextRange::new(0, 8));

    assert_eq!(provider.file, root_file);
    assert_eq!(provider.revision, root_revision);
    assert_eq!(
        provider.semantic_owner,
        Some(crate::SourceOwnerIdentity::Instance(
            UnitInstanceFingerprint([2; 32])
        ))
    );
    assert_eq!(provider.path, "/project/provider.jai");
    assert_eq!(provider.bytes.as_ref(), b"provider line\nstop_here();\n");
    assert_eq!(records[1].diagnostic.range(), TextRange::new(14, 23));

    assert_eq!(effect.file, root_file);
    assert_eq!(effect.revision, root_revision);
    assert_eq!(
        effect.semantic_owner,
        Some(crate::SourceOwnerIdentity::Instance(
            UnitInstanceFingerprint([3; 32])
        ))
    );
    assert_eq!(effect.path, "/project/effect.jai");
    assert_eq!(effect.bytes.as_ref(), b"older source\ncause_here();\n");
    assert_eq!(records[2].diagnostic.range(), TextRange::new(13, 23));
    assert_eq!(report.sources.len(), 3);

    let rendered = DiagnosticRenderer::new(&report.sources).render_group(&report.groups()[0]);
    assert!(
        rendered.contains("/project/root.jai:1,1: Error:"),
        "{rendered}"
    );
    assert!(
        rendered.contains("/project/provider.jai:2,1: Info: The compile-time code stopped here."),
        "{rendered}"
    );
    assert!(
        rendered.contains("/project/effect.jai:2,1: Info: host effect failed"),
        "{rendered}"
    );
    assert!(rendered.contains("root_old();"), "{rendered}");
    assert!(rendered.contains("stop_here();"), "{rendered}");
    assert!(rendered.contains("cause_here();"), "{rendered}");
    assert!(!rendered.contains("root_new"), "{rendered}");
}

#[test]
fn changing_a_retained_diagnostic_range_keeps_its_owner_and_rejects_invalid_spans() {
    let source = retained_source(
        FileId(43),
        SourceRevision(19),
        6,
        "/project/retained.jai",
        b"first source line\nsecond source line\n",
    );
    let span = DiagnosticSourceSpan::new(Arc::clone(&source), TextRange::new(0, 5)).unwrap();
    let mut diagnostic =
        Diagnostic::new(Severity::Note, span.range(), "retained note").with_retained_source(span);

    diagnostic.set_range(TextRange::new(18, 24)).unwrap();
    let DiagnosticLocation::Retained(updated) = diagnostic.location() else {
        panic!("range edit must keep the retained location variant");
    };
    assert_eq!(updated.range(), TextRange::new(18, 24));
    assert!(Arc::ptr_eq(updated.source(), &source));
    assert_eq!(
        updated.source().owner,
        crate::SourceOwnerIdentity::Instance(UnitInstanceFingerprint([6; 32]))
    );
    assert_eq!(updated.source().source.revision, SourceRevision(19));
    assert_eq!(
        updated.source().source.source.as_ref(),
        b"first source line\nsecond source line\n"
    );

    let before = diagnostic.location().clone();
    assert!(
        diagnostic.set_range(TextRange::new(35, 40)).is_err(),
        "an invalid replacement range must not be clamped or accepted"
    );
    assert_eq!(diagnostic.location(), &before);
}

#[test]
fn records_select_exact_sources_and_revisions() {
    let mut db = SourceDb::new();
    let physical = db.add_file("a.jai", b"physical\n".to_vec());
    let imported = db.add_file("b.jai", b"imported\n".to_vec());
    let generated = db.add_generated(GeneratedSource {
        path: "<generated>/c.jai".into(),
        source: b"generated\n".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(imported),
            call_site: TextRange::new(0, 1),
            definition_site: None,
            label: "insert".into(),
        },
    });
    let mut arena = DiagnosticSourceArena::default();
    let a = arena.capture_file(&db, physical).unwrap();
    let b = arena.capture_file(&db, imported).unwrap();
    let c = arena.capture_file(&db, generated).unwrap();
    db.replace(physical, b"revised\n".to_vec());
    let revised = arena.capture_file(&db, physical).unwrap();
    let records = [
        record(
            Diagnostic::in_file(physical, Severity::Error, TextRange::new(0, 1), "primary"),
            a,
        ),
        record(
            Diagnostic::in_file(imported, Severity::Note, TextRange::new(0, 1), "related"),
            b,
        ),
        record(
            Diagnostic::in_file(generated, Severity::Note, TextRange::new(0, 1), "cause"),
            c,
        ),
        record(
            Diagnostic::in_file(physical, Severity::Note, TextRange::new(0, 1), "revised"),
            revised,
        ),
    ];
    let renderer = DiagnosticRenderer::new(&arena);
    assert!(renderer.render(&records[0]).contains("a.jai:1,1"));
    assert!(renderer.render(&records[1]).contains("b.jai:1,1"));
    assert!(
        renderer
            .render(&records[2])
            .contains("<generated>/c.jai:1,1")
    );
    assert!(
        renderer
            .render(&records[2])
            .contains("b.jai:1,1: Info: ... which was generated by insert here.")
    );
    assert!(renderer.render(&records[0]).contains("physical"));
    assert!(renderer.render(&records[3]).contains("revised"));
    assert_eq!(arena.len(), 4);
}

#[test]
fn appending_reports_remaps_immutable_sources() {
    let mut db = SourceDb::new();
    let first_file = db.add_file("first.jai", b"first\n".to_vec());
    let second_file = db.add_file("second.jai", b"second\n".to_vec());
    let (first_sources, first_records) =
        DiagnosticSourceArena::capture_diagnostics(&db, [Diagnostic::in_file(
            first_file,
            Severity::Error,
            TextRange::new(0, 1),
            "first",
        )]);
    let (second_sources, second_records) =
        DiagnosticSourceArena::capture_diagnostics(&db, [Diagnostic::in_file(
            second_file,
            Severity::Error,
            TextRange::new(0, 1),
            "second",
        )]);
    let mut first = DiagnosticReport::new(
        first_sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: Some(crate::UnitId(0)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(first_records.into_iter().next().unwrap()),
    );
    let second = DiagnosticReport::new(
        second_sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(1),
            unit: Some(crate::UnitId(1)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(second_records.into_iter().next().unwrap()),
    );
    first.append(second);
    assert_eq!(first.groups().len(), 2);
    let rendered = DiagnosticRenderer::new(&first.sources).render(&first.groups()[1].primary);
    assert!(rendered.starts_with("second.jai:1,1:"), "{rendered}");
}

#[test]
fn appending_reports_keeps_colliding_file_revisions_with_distinct_snapshots_in_both_orders() {
    for reverse in [false, true] {
        let mut first_db = SourceDb::new();
        let first_file = first_db.add_file("first.jai", b"first excerpt\n".to_vec());
        let mut second_db = SourceDb::new();
        let second_file = second_db.add_file("second.jai", b"second excerpt\n".to_vec());
        assert_eq!(first_file, second_file);
        assert_eq!(
            first_db.get(first_file).unwrap().revision,
            second_db.get(second_file).unwrap().revision
        );

        let first_report = report_from_db(&first_db, first_file, "first failure", 0);
        let second_report = report_from_db(&second_db, second_file, "second failure", 1);
        let (mut merged, incoming) = if reverse {
            (second_report, first_report)
        } else {
            (first_report, second_report)
        };
        merged.append(incoming);

        assert_eq!(merged.groups().len(), 2);
        assert_eq!(merged.sources.len(), 2);
        let rendered = merged
            .groups()
            .iter()
            .map(|group| DiagnosticRenderer::new(&merged.sources).render(&group.primary))
            .collect::<Vec<_>>();
        assert!(
            rendered
                .iter()
                .any(|rendered| rendered.contains("first.jai:1,1:")
                    && rendered.contains("first excerpt")),
            "{rendered:#?}"
        );
        assert!(
            rendered
                .iter()
                .any(|rendered| rendered.contains("second.jai:1,1:")
                    && rendered.contains("second excerpt")),
            "{rendered:#?}"
        );
        assert_ne!(
            merged.groups()[0].primary.source,
            merged.groups()[1].primary.source
        );
    }
}

#[test]
fn appending_equivalent_generated_snapshots_deduplicates_without_changing_their_origin() {
    let mut first_db = SourceDb::new();
    let first_parent = first_db.add_file("call.jai", b"call site\n".to_vec());
    let first_child = first_db.add_generated(GeneratedSource {
        path: "<generated>/same.jai".into(),
        source: b"generated error\n".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(first_parent),
            call_site: TextRange::new(0, 4),
            definition_site: Some(TextRange::new(5, 9)),
            label: "same expansion".into(),
        },
    });
    let mut second_db = SourceDb::new();
    let second_parent = second_db.add_file("call.jai", b"call site\n".to_vec());
    let second_child = second_db.add_generated(GeneratedSource {
        path: "<generated>/same.jai".into(),
        source: b"generated error\n".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(second_parent),
            call_site: TextRange::new(0, 4),
            definition_site: Some(TextRange::new(5, 9)),
            label: "same expansion".into(),
        },
    });
    assert_eq!(first_child, second_child);
    assert_eq!(
        first_db.get(first_child).unwrap().revision,
        second_db.get(second_child).unwrap().revision
    );

    let mut first_report = report_from_db(&first_db, first_child, "same failure", 0);
    let second_report = report_from_db(&second_db, second_child, "same failure", 1);
    first_report.append(second_report);

    assert_eq!(first_report.sources.len(), 2);
    let first_source = first_report.groups()[0].primary.source.unwrap();
    let second_source = first_report.groups()[1].primary.source.unwrap();
    assert_eq!(first_source, second_source);
    let source = first_report.sources.get(first_source).unwrap();
    let origin = source.origin.as_ref().unwrap();
    assert_eq!(origin.call_site, TextRange::new(0, 4));
    assert_eq!(origin.definition_site, Some(TextRange::new(5, 9)));
    assert_eq!(origin.label, "same expansion");
    assert_eq!(
        first_report.sources.get(origin.parent).unwrap().path,
        "call.jai"
    );
}

#[test]
fn appending_reports_preserves_distinct_generated_origins_for_colliding_child_ids() {
    let mut first_db = SourceDb::new();
    let first_parent = first_db.add_file("first-call.jai", b"first call site\n".to_vec());
    let first_child = first_db.add_generated(GeneratedSource {
        path: "<generated>/same.jai".into(),
        source: b"generated error\n".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(first_parent),
            call_site: TextRange::new(0, 5),
            definition_site: None,
            label: "first expansion".into(),
        },
    });
    let mut second_db = SourceDb::new();
    let second_parent = second_db.add_file("second-call.jai", b"second call site\n".to_vec());
    let second_child = second_db.add_generated(GeneratedSource {
        path: "<generated>/same.jai".into(),
        source: b"generated error\n".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(second_parent),
            call_site: TextRange::new(7, 12),
            definition_site: None,
            label: "second expansion".into(),
        },
    });
    assert_eq!(first_child, second_child);

    let mut first_report = report_from_db(&first_db, first_child, "generated failure", 0);
    let second_report = report_from_db(&second_db, second_child, "generated failure", 1);
    first_report.append(second_report);

    assert_eq!(first_report.sources.len(), 4);
    let rendered = first_report
        .groups()
        .iter()
        .map(|group| DiagnosticRenderer::new(&first_report.sources).render(&group.primary))
        .collect::<Vec<_>>();
    assert!(
        rendered
            .iter()
            .any(|rendered| rendered.contains("first-call.jai:1,1:")
                && rendered.contains("first call site")
                && rendered.contains("first expansion")),
        "{rendered:#?}"
    );
    assert!(
        rendered
            .iter()
            .any(|rendered| rendered.contains("second-call.jai:1,8:")
                && rendered.contains("second call site")
                && rendered.contains("second expansion")),
        "{rendered:#?}"
    );

    let origins = first_report
        .groups()
        .iter()
        .map(|group| {
            first_report
                .sources
                .get(group.primary.source.unwrap())
                .unwrap()
                .origin
                .as_ref()
                .unwrap()
                .clone()
        })
        .collect::<Vec<_>>();
    assert_ne!(origins[0], origins[1]);
    assert!(origins.iter().any(
        |origin| origin.label == "first expansion" && origin.call_site == TextRange::new(0, 5)
    ));
    assert!(
        origins
            .iter()
            .any(|origin| origin.label == "second expansion"
                && origin.call_site == TextRange::new(7, 12))
    );
}

#[test]
fn from_sources_preserves_distinct_snapshots_with_the_same_file_identity() {
    let mut first_db = SourceDb::new();
    let first_file = first_db.add_file("first.jai", b"first excerpt\n".to_vec());
    let mut second_db = SourceDb::new();
    let second_file = second_db.add_file("second.jai", b"second excerpt\n".to_vec());
    let mut first_sources = DiagnosticSourceArena::capture(&first_db)
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    let mut second_source = DiagnosticSourceArena::capture(&second_db)
        .iter()
        .next()
        .unwrap()
        .clone();
    second_source.source = DiagnosticSourceRef(1);
    assert_eq!(first_file, second_file);
    assert_eq!(first_sources[0].file, second_source.file);
    assert_eq!(first_sources[0].revision, second_source.revision);
    first_sources.push(second_source);

    let sources = DiagnosticSourceArena::from_sources(first_sources).unwrap();
    let transported = DiagnosticReport::new(
        sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(1),
            unit: Some(crate::UnitId(1)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(record(
            Diagnostic::in_file(
                first_file,
                Severity::Error,
                TextRange::new(0, 1),
                "first failure",
            ),
            DiagnosticSourceRef(0),
        ))
        .with_related([record(
            Diagnostic::in_file(
                second_file,
                Severity::Error,
                TextRange::new(0, 1),
                "second failure",
            ),
            DiagnosticSourceRef(1),
        )]),
    );
    let mut report = report_from_db(&first_db, first_file, "seed failure", 0);
    report.append(transported);
    assert_eq!(report.groups().len(), 2);
    assert_eq!(report.sources.len(), 2);
    assert_eq!(
        report.groups()[1].primary.source,
        report.groups()[0].primary.source
    );
    let rendered = DiagnosticRenderer::new(&report.sources).render_group(&report.groups()[1]);
    assert!(rendered.contains("first.jai:1,1:"), "{rendered}");
    assert!(rendered.contains("first excerpt"), "{rendered}");
    assert!(rendered.contains("second.jai:1,1:"), "{rendered}");
    assert!(rendered.contains("second excerpt"), "{rendered}");
}

#[test]
fn unresolved_external_parents_do_not_deduplicate_on_file_id_alone() {
    let origin = SourceOrigin {
        parent: SourceOriginParent::Local(FileId(7)),
        call_site: TextRange::new(2, 4),
        definition_site: None,
        label: "external expansion".into(),
    };
    let first = DiagnosticSourceArena::from_source(
        FileId(3),
        crate::SourceRevision(1),
        "<generated>/same.jai",
        crate::SourceKind::Generated,
        std::sync::Arc::from(&b"same generated source\n"[..]),
    )
    .with_origin(origin.clone(), &[]);
    let second = DiagnosticSourceArena::from_source(
        FileId(3),
        crate::SourceRevision(1),
        "<generated>/same.jai",
        crate::SourceKind::Generated,
        std::sync::Arc::from(&b"same generated source\n"[..]),
    )
    .with_origin(origin, &[]);
    let mut report = DiagnosticReport::new(
        first.clone(),
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: Some(crate::UnitId(0)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(record(
            Diagnostic::in_file(FileId(3), Severity::Error, TextRange::new(0, 1), "failure"),
            DiagnosticSourceRef(0),
        )),
    );
    report.append(DiagnosticReport::new(
        second,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(1),
            unit: Some(crate::UnitId(1)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(record(
            Diagnostic::in_file(FileId(3), Severity::Error, TextRange::new(0, 1), "failure"),
            DiagnosticSourceRef(0),
        )),
    ));
    assert_eq!(report.sources.len(), 2);
    assert_ne!(
        report.groups()[0].primary.source,
        report.groups()[1].primary.source
    );
    assert!(first.get(DiagnosticSourceRef(0)).unwrap().origin.is_none());
}

#[test]
fn attaching_causes_remaps_colliding_source_indices_across_files_and_revisions() {
    let mut db = SourceDb::new();
    let first_file = db.add_file("first.jai", b"primary_token\n".to_vec());
    let second_file = db.add_file("second.jai", b"cause_token\n".to_vec());
    let mut first_sources = DiagnosticSourceArena::default();
    let first_ref = first_sources.capture_file(&db, first_file).unwrap();
    let mut second_sources = DiagnosticSourceArena::default();
    let second_ref = second_sources.capture_file(&db, second_file).unwrap();
    assert_eq!(first_ref, DiagnosticSourceRef(0));
    assert_eq!(second_ref, DiagnosticSourceRef(0));
    db.replace(first_file, b"revised_token\n".to_vec());
    let mut revised_sources = DiagnosticSourceArena::default();
    let revised_ref = revised_sources.capture_file(&db, first_file).unwrap();
    assert_eq!(revised_ref, DiagnosticSourceRef(0));
    let mut primary = DiagnosticReport::new(
        first_sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: Some(crate::UnitId(0)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(record(
            Diagnostic::in_file(
                first_file,
                Severity::Error,
                TextRange::new(0, 13),
                "primary failure",
            ),
            first_ref,
        )),
    );
    let cleanup = DiagnosticReport::new(
        second_sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(1),
            unit: Some(crate::UnitId(1)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(record(
            Diagnostic::in_file(
                second_file,
                Severity::Error,
                TextRange::new(0, 11),
                "cleanup failure",
            ),
            second_ref,
        ))
        .with_related([record(
            Diagnostic::in_file(
                second_file,
                Severity::Note,
                TextRange::new(0, 5),
                "cleanup related",
            ),
            second_ref,
        )]),
    );
    let nested = DiagnosticReport::new(
        revised_sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: Some(crate::UnitId(0)),
            sequence: 1,
        },
        DiagnosticCascadeGroup::new(record(
            Diagnostic::in_file(
                first_file,
                Severity::Note,
                TextRange::new(0, 13),
                "revised cleanup",
            ),
            revised_ref,
        ))
        .with_causes([record(
            Diagnostic::in_file(
                first_file,
                Severity::Note,
                TextRange::new(8, 13),
                "nested cause",
            ),
            revised_ref,
        )]),
    );
    primary.attach_causes(cleanup);
    primary.attach_causes(nested);
    assert_eq!(primary.groups().len(), 1);
    assert_eq!(
        primary.groups()[0].primary.diagnostic.message,
        "primary failure"
    );
    let causes = &primary.groups()[0].causes;
    assert_eq!(
        causes
            .iter()
            .map(|record| record.diagnostic.message.as_str())
            .collect::<Vec<_>>(),
        ["cleanup failure", "revised cleanup", "nested cause"]
    );
    assert_eq!(
        primary.groups()[0]
            .related
            .iter()
            .map(|record| record.diagnostic.message.as_str())
            .collect::<Vec<_>>(),
        ["cleanup related"]
    );
    let renderer = DiagnosticRenderer::new(&primary.sources);
    let primary_rendered = renderer.render(&primary.groups()[0].primary);
    assert!(
        primary_rendered.contains("first.jai:1,1:"),
        "{primary_rendered}"
    );
    assert!(
        primary_rendered.contains("primary_token"),
        "{primary_rendered}"
    );
    let cleanup_rendered = renderer.render(&causes[0]);
    assert!(
        cleanup_rendered.contains("second.jai:1,1:"),
        "{cleanup_rendered}"
    );
    assert!(
        cleanup_rendered.contains("cause_token"),
        "{cleanup_rendered}"
    );
    let related_rendered = renderer.render(&primary.groups()[0].related[0]);
    assert!(
        related_rendered.contains("second.jai:1,1:"),
        "{related_rendered}"
    );
    let revised_rendered = renderer.render(&causes[1]);
    assert!(
        revised_rendered.contains("first.jai:1,1:"),
        "{revised_rendered}"
    );
    assert!(
        revised_rendered.contains("revised_token"),
        "{revised_rendered}"
    );
    assert!(
        !revised_rendered.contains("primary_token"),
        "{revised_rendered}"
    );
    let nested_rendered = renderer.render(&causes[2]);
    assert!(
        nested_rendered.contains("first.jai:1,9:"),
        "{nested_rendered}"
    );
    assert!(
        nested_rendered.contains("revised_token"),
        "{nested_rendered}"
    );
}

#[test]
fn deduplication_keeps_distinct_source_revisions_and_generated_origins() {
    let mut db = SourceDb::new();
    let physical = db.add_file("main.jai", b"x\n".to_vec());
    let first_revision = db.get(physical).unwrap().revision;
    let mut arena = DiagnosticSourceArena::default();
    let first_source = arena.capture_file(&db, physical).unwrap();
    db.replace(physical, b"y\n".to_vec());
    let second_source = arena.capture_file(&db, physical).unwrap();

    let root = db.add_file("root.jai", b"#run {}\n".to_vec());
    let first_generated = db.add_generated(GeneratedSource {
        path: "<generated>/one.jai".into(),
        source: b"one".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(root),
            call_site: TextRange::new(0, 4),
            definition_site: None,
            label: "one".into(),
        },
    });
    let second_generated = db.add_generated(GeneratedSource {
        path: "<generated>/two.jai".into(),
        source: b"two".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(root),
            call_site: TextRange::new(4, 8),
            definition_site: None,
            label: "two".into(),
        },
    });
    let first_generated_source = arena.capture_file(&db, first_generated).unwrap();
    let second_generated_source = arena.capture_file(&db, second_generated).unwrap();

    let identity =
        crate::DiagnosticIdentity::from_kind(crate::DiagnosticIdentityKind::SemaUnknownName);
    let revision_first =
        Diagnostic::in_file(physical, Severity::Error, TextRange::new(0, 1), "old")
            .with_identity(identity);
    let revision_second =
        Diagnostic::in_file(physical, Severity::Error, TextRange::new(0, 1), "new")
            .with_identity(identity);
    let generated_first = Diagnostic::in_file(
        first_generated,
        Severity::Error,
        TextRange::new(0, 1),
        "generated",
    )
    .with_identity(identity);
    let generated_second = Diagnostic::in_file(
        second_generated,
        Severity::Error,
        TextRange::new(0, 1),
        "generated",
    )
    .with_identity(identity);
    let primary = DiagnosticReportRecord {
        diagnostic: Diagnostic::new(Severity::Error, TextRange::new(2, 3), "primary"),
        source: None,
    };
    let group = DiagnosticCascadeGroup::new(primary).with_related([
        record(revision_first, first_source),
        record(revision_second, second_source),
        record(generated_first, first_generated_source),
        record(generated_second, second_generated_source),
    ]);
    let report = DiagnosticReport::new(
        arena,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: None,
            sequence: 0,
        },
        group,
    );
    assert_eq!(report.groups()[0].related.len(), 4);
    assert_eq!(
        first_revision,
        report.sources.get(first_source).unwrap().revision
    );
}

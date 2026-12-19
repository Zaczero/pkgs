use super::*;

#[test]
pub(super) fn deduplicates_only_within_a_group() {
    let mut sources = SourceDb::new();
    let file = sources.add_file("main.jai", b"x".to_vec());
    let first = Diagnostic::coded_in_file(
        file,
        crate::DiagnosticCode::SYNTAX_INVALID_UTF8,
        Severity::Error,
        TextRange::new(0, 1),
        "bad \"byte\"",
    )
    .with_identity(crate::DiagnosticIdentity::from_kind(
        crate::DiagnosticIdentityKind::SyntaxTestIdentity,
    ));
    let second = first.clone();
    let warning = Diagnostic::in_file(file, Severity::Warning, TextRange::new(0, 0), "warn");
    let primary = record(first, DiagnosticSourceRef(0));
    let duplicate = record(second, DiagnosticSourceRef(0));
    let warning = record(warning, DiagnosticSourceRef(0));
    let mut group = DiagnosticCascadeGroup::new(primary).with_related([duplicate, warning]);
    group.deduplicate();
    assert_eq!(group.related.len(), 2);
    assert_eq!(group.related[0].diagnostic.message, "bad \"byte\"");
}

#[test]
pub(super) fn retains_distinct_spans_of_one_failure() {
    let file = FileId(4);
    let depth = |range| {
        Diagnostic::coded_in_file(
            file,
            crate::DiagnosticCode::SYNTAX_DEPTH_LIMIT,
            Severity::Error,
            range,
            "type nesting exceeds the compiler limit; reduce nesting or split the declaration",
        )
        .with_identity(crate::DiagnosticIdentity::from_kind(
            crate::DiagnosticIdentityKind::TypeExpectedModifier,
        ))
    };
    let first = depth(TextRange::new(1, 2));
    let duplicate = first.clone();
    let second = depth(TextRange::new(9, 10));
    let arena = DiagnosticSourceArena::default();
    let mut group = DiagnosticCascadeGroup::new(DiagnosticReportRecord {
        diagnostic: first,
        source: None,
    })
    .with_related([
        DiagnosticReportRecord {
            diagnostic: duplicate,
            source: None,
        },
        DiagnosticReportRecord {
            diagnostic: second,
            source: None,
        },
    ]);
    group.deduplicate();
    assert_eq!(group.related.len(), 2);
    assert_eq!(
        group
            .related
            .iter()
            .map(|record| record.diagnostic.range())
            .collect::<Vec<_>>(),
        vec![TextRange::new(1, 2), TextRange::new(9, 10)]
    );
    let report = DiagnosticReport::new(
        arena,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: None,
            sequence: 0,
        },
        group,
    );
    assert_eq!(report.groups().len(), 1);
}

#[test]
pub(super) fn incomplete_file_merges_only_the_same_failure_occurrence() {
    let file = FileId(7053);
    let range = TextRange::new(0, 4);
    let cause = crate::SemanticCause::source(Diagnostic::in_file(
        file,
        Severity::Error,
        range,
        "issued failure",
    ));
    let occurrence = cause
        .diagnostic()
        .failure_occurrence()
        .expect("the source failure has an issued occurrence");
    let mut projection = cause.diagnostic().clone();
    projection.notes.push(Diagnostic::in_file(
        file,
        Severity::Note,
        range,
        "retained projection",
    ));
    let first = crate::SemanticCause::source(Diagnostic::in_file(
        file,
        Severity::Error,
        range,
        "independent equal failures",
    ));
    let second = crate::SemanticCause::source(Diagnostic::in_file(
        file,
        Severity::Error,
        range,
        "independent equal failures",
    ));
    let unissued = Diagnostic::in_file(file, Severity::Warning, range, "equal events");
    let mut diagnostics = vec![cause.diagnostic().clone(), unissued.clone()];

    append_diagnostic_occurrence(&mut diagnostics, projection);
    append_diagnostic_occurrence(&mut diagnostics, first.diagnostic().clone());
    append_diagnostic_occurrence(&mut diagnostics, second.diagnostic().clone());
    append_diagnostic_occurrence(&mut diagnostics, unissued.clone());
    append_diagnostic_occurrence(&mut diagnostics, unissued);

    let issued = diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.failure_occurrence() == Some(occurrence.clone()))
        .collect::<Vec<_>>();
    assert_eq!(issued.len(), 1, "{diagnostics:?}");
    assert_eq!(issued[0].notes.len(), 1);
    assert_eq!(issued[0].notes[0].message, "retained projection");

    let independent = diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.message == "independent equal failures")
        .collect::<Vec<_>>();
    assert_eq!(independent.len(), 2, "{diagnostics:?}");
    assert_ne!(
        independent[0].failure_occurrence(),
        independent[1].failure_occurrence()
    );
    assert_eq!(
        diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.message == "equal events")
            .count(),
        3,
        "{diagnostics:?}"
    );
}

#[test]
pub(super) fn groups_keep_same_record_independent_and_deduplicate_roles_locally() {
    let diagnostic = Diagnostic::in_file(
        FileId(1),
        Severity::Error,
        TextRange::new(4, 8),
        "same failure",
    )
    .with_identity(crate::DiagnosticIdentity::from_kind(
        crate::DiagnosticIdentityKind::TestIdentity,
    ));
    let record = |diagnostic: Diagnostic| DiagnosticReportRecord {
        diagnostic,
        source: None,
    };
    let first = DiagnosticCascadeGroup::new(record(diagnostic.clone()))
        .with_related([record(diagnostic.clone()), record(diagnostic.clone())]);
    let second = DiagnosticCascadeGroup::new(record(diagnostic));
    let report = DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), [
        (
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(0),
                unit: Some(crate::UnitId(0)),
                sequence: 0,
            },
            first,
        ),
        (
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(0),
                unit: Some(crate::UnitId(1)),
                sequence: 1,
            },
            second,
        ),
    ])
    .expect("the fixture reports groups");
    assert_eq!(report.groups().len(), 2);
    assert_eq!(report.groups()[0].related.len(), 1);
    assert_eq!(report.flattened().len(), 3);
}

#[test]
pub(super) fn group_order_does_not_depend_on_file_id_or_path() {
    let make = |file, message| {
        DiagnosticCascadeGroup::new(DiagnosticReportRecord {
            diagnostic: Diagnostic::in_file(file, Severity::Error, TextRange::new(0, 1), message),
            source: None,
        })
    };
    let report = DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), [
        (
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(1),
                unit: Some(crate::UnitId(1)),
                sequence: 0,
            },
            make(FileId(0), "prepared second"),
        ),
        (
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(0),
                unit: Some(crate::UnitId(0)),
                sequence: 1,
            },
            make(FileId(99), "prepared first"),
        ),
    ])
    .expect("the fixture reports groups");
    assert_eq!(
        report.groups()[0].primary.diagnostic.message,
        "prepared first"
    );
    assert_eq!(
        report.groups()[1].primary.diagnostic.message,
        "prepared second"
    );
}

#[test]
pub(super) fn keeps_equal_records_in_independent_groups() {
    let file = FileId(13);
    let diagnostic = identified(
        file,
        crate::DiagnosticIdentity::from_kind(crate::DiagnosticIdentityKind::SemaUnknownName),
        [],
        "same prose",
    );
    let first = DiagnosticCascadeGroup::new(record(diagnostic.clone(), DiagnosticSourceRef(0)));
    let second = DiagnosticCascadeGroup::new(record(diagnostic, DiagnosticSourceRef(0)));
    let report = DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), [
        (
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(0),
                unit: Some(UnitId(0)),
                sequence: 0,
            },
            first,
        ),
        (
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(0),
                unit: Some(UnitId(1)),
                sequence: 1,
            },
            second,
        ),
    ])
    .expect("the fixture reports groups");
    assert_eq!(report.groups().len(), 2);
    assert_eq!(
        report
            .groups()
            .iter()
            .map(|group| group.records().count())
            .sum::<usize>(),
        2
    );
}

#[test]
pub(super) fn keeps_related_and_cause_roles_separate() {
    let file = FileId(14);
    let diagnostic = identified(
        file,
        crate::DiagnosticIdentity::from_kind(crate::DiagnosticIdentityKind::SemaUnknownName),
        [],
        "same prose",
    );
    let group = DiagnosticCascadeGroup::new(record(diagnostic.clone(), DiagnosticSourceRef(0)))
        .with_related([
            record(diagnostic.clone(), DiagnosticSourceRef(0)),
            record(diagnostic, DiagnosticSourceRef(0)),
        ])
        .with_causes([record(
            identified(
                file,
                crate::DiagnosticIdentity::from_kind(
                    crate::DiagnosticIdentityKind::SemaUnknownName,
                ),
                [],
                "same prose",
            ),
            DiagnosticSourceRef(0),
        )]);
    let report = DiagnosticReport::new(
        DiagnosticSourceArena::default(),
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: None,
            sequence: 0,
        },
        group,
    );
    assert_eq!(report.groups()[0].related.len(), 1);
    assert_eq!(report.groups()[0].causes.len(), 1);
}

#[test]
pub(super) fn unpositioned_groups_follow_every_positioned_group_when_reports_join() {
    let group = |message: &str| {
        DiagnosticCascadeGroup::new(DiagnosticReportRecord {
            diagnostic: Diagnostic::new(Severity::Error, TextRange::new(0, 1), message),
            source: None,
        })
    };
    let order = |source_order, sequence| DiagnosticGroupOrder {
        source_order,
        unit: Some(crate::UnitId(0)),
        sequence,
    };
    let mut report = DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), [
        (
            order(DiagnosticSourceOrder::Unpositioned, 0),
            group("unpositioned"),
        ),
        (
            order(DiagnosticSourceOrder::Position(2), 1),
            group("third source"),
        ),
    ])
    .expect("the fixture reports groups");
    report.append(
        DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), [
            (
                order(DiagnosticSourceOrder::Position(u32::MAX), 2),
                group("last source"),
            ),
            (
                order(DiagnosticSourceOrder::Position(0), 3),
                group("first source"),
            ),
        ])
        .expect("the fixture reports groups"),
    );
    assert_eq!(
        report
            .groups()
            .iter()
            .map(|group| group.primary.diagnostic.message.as_str())
            .collect::<Vec<_>>(),
        [
            "first source",
            "third source",
            "last source",
            "unpositioned"
        ]
    );
}

#[test]
pub(super) fn nothing_to_report_is_no_report() {
    assert_eq!(
        DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), []),
        None
    );
}

#[test]
pub(super) fn unidentified_records_are_not_deduplicated_by_prose_or_code() {
    let note = |message: &str| DiagnosticReportRecord {
        diagnostic: Diagnostic::in_file(FileId(3), Severity::Note, TextRange::new(2, 5), message),
        source: None,
    };
    let mut coded = note("first explanation");
    coded.diagnostic.code = Some(crate::DiagnosticCode::MACRO_EXPANSION_CYCLE);
    let mut group = DiagnosticCascadeGroup::new(note("primary")).with_related([
        note("first explanation"),
        note("second explanation"),
        note("first explanation"),
        coded,
    ]);
    group.deduplicate();
    assert_eq!(
        group
            .related
            .iter()
            .map(|record| (record.diagnostic.code, record.diagnostic.message.as_str()))
            .collect::<Vec<_>>(),
        [
            (None, "first explanation"),
            (None, "second explanation"),
            (None, "first explanation"),
            (
                Some(crate::DiagnosticCode::MACRO_EXPANSION_CYCLE),
                "first explanation"
            ),
        ]
    );
}

#[test]
pub(super) fn ordered_report_groups_merge_duplicate_cause_primaries_and_keep_context() {
    let make_cause = |range| {
        crate::SemanticCause::internal(
            Diagnostic::in_file(
                FileId(31),
                Severity::Error,
                range,
                "qualified member `A.Runtime` is not a compile-time constant",
            )
            .with_identity(crate::DiagnosticIdentity::from_kind(
                crate::DiagnosticIdentityKind::ArrayExtentNotCompileTimeInteger,
            ))
            .with_arguments([DiagnosticArgument::text("A.Runtime")]),
        )
    };
    let first_cause = make_cause(TextRange::new(4, 18));
    let second_cause = make_cause(TextRange::new(4, 18));
    let order = |sequence| DiagnosticGroupOrder {
        source_order: DiagnosticSourceOrder::Position(0),
        unit: Some(crate::UnitId(1)),
        sequence,
    };
    let first = DiagnosticCascadeGroup::new(DiagnosticReportRecord {
        diagnostic: first_cause.diagnostic().clone(),
        source: None,
    });
    let second = DiagnosticCascadeGroup::new(DiagnosticReportRecord {
        diagnostic: first_cause.diagnostic().clone(),
        source: None,
    })
    .with_related([DiagnosticReportRecord {
        diagnostic: Diagnostic::in_file(
            FileId(31),
            Severity::Note,
            TextRange::new(40, 49),
            "dependent declaration also uses this extent",
        ),
        source: None,
    }]);
    let independent = DiagnosticCascadeGroup::new(DiagnosticReportRecord {
        diagnostic: second_cause.diagnostic().clone(),
        source: None,
    });

    let report = DiagnosticReport::from_ordered_groups(DiagnosticSourceArena::default(), [
        (order(0), first),
        (order(1), second),
        (order(2), independent),
    ])
    .expect("the fixture has diagnostic groups");

    assert_eq!(report.groups().len(), 2);
    assert_eq!(
        report.groups()[0].primary.diagnostic.failure_occurrence(),
        first_cause.diagnostic().failure_occurrence()
    );
    assert_eq!(report.groups()[0].related.len(), 1);
    assert_eq!(
        report.groups()[0].related[0].diagnostic.message,
        "dependent declaration also uses this extent"
    );
    assert_eq!(
        report.groups()[1].primary.diagnostic.failure_occurrence(),
        second_cause.diagnostic().failure_occurrence(),
        "identical kind, wording, arguments and source range do not merge distinct causes"
    );
    assert_eq!(report.error_count(), 2);
}

#[test]
pub(super) fn ordered_report_metadata_follows_the_canonical_primary_through_merging() {
    struct Metadata(&'static str);

    let make_cause = || {
        crate::SemanticCause::internal(
            Diagnostic::in_file(
                FileId(32),
                Severity::Error,
                TextRange::new(3, 8),
                "same failure",
            )
            .with_identity(crate::DiagnosticIdentity::from_kind(
                crate::DiagnosticIdentityKind::ArrayExtentNotCompileTimeInteger,
            )),
        )
    };
    let canonical_cause = make_cause();
    let independent_cause = make_cause();
    let order = |sequence| DiagnosticGroupOrder {
        source_order: DiagnosticSourceOrder::Position(0),
        unit: Some(crate::UnitId(2)),
        sequence,
    };
    let group = |diagnostic: Diagnostic| {
        DiagnosticCascadeGroup::new(DiagnosticReportRecord {
            diagnostic,
            source: None,
        })
    };
    let duplicate_with_context =
        group(canonical_cause.diagnostic().clone()).with_related([DiagnosticReportRecord {
            diagnostic: Diagnostic::in_file(
                FileId(32),
                Severity::Note,
                TextRange::new(12, 20),
                "equal-order dependent context",
            ),
            source: None,
        }]);
    let later_duplicate_with_context =
        group(canonical_cause.diagnostic().clone()).with_related([DiagnosticReportRecord {
            diagnostic: Diagnostic::in_file(
                FileId(32),
                Severity::Note,
                TextRange::new(22, 30),
                "later dependent context",
            ),
            source: None,
        }]);
    let unstamped = || {
        group(Diagnostic::in_file(
            FileId(32),
            Severity::Error,
            TextRange::new(3, 8),
            "same unstamped failure",
        ))
    };

    let (report, metadata) =
        DiagnosticReport::from_ordered_groups_with_metadata(DiagnosticSourceArena::default(), [
            (
                order(2),
                later_duplicate_with_context,
                Metadata("later arrival"),
            ),
            (
                order(1),
                group(canonical_cause.diagnostic().clone()),
                Metadata("canonical"),
            ),
            (
                order(1),
                duplicate_with_context,
                Metadata("equal-order duplicate"),
            ),
            (
                order(3),
                group(independent_cause.diagnostic().clone()),
                Metadata("independent"),
            ),
            (order(4), unstamped(), Metadata("unstamped first")),
            (order(4), unstamped(), Metadata("unstamped second")),
        ])
        .expect("the fixture contains groups");

    assert_eq!(report.groups().len(), 4);
    assert_eq!(
        report.groups()[0].primary.diagnostic.failure_occurrence(),
        canonical_cause.diagnostic().failure_occurrence()
    );
    assert_eq!(
        report.groups()[0]
            .related
            .iter()
            .map(|record| record.diagnostic.message.as_str())
            .collect::<Vec<_>>(),
        vec!["equal-order dependent context", "later dependent context",]
    );
    assert_eq!(
        report.groups()[1].primary.diagnostic.failure_occurrence(),
        independent_cause.diagnostic().failure_occurrence(),
        "same presentation does not merge distinct stamped causes"
    );
    assert_eq!(
        report.groups()[2].primary.diagnostic.message,
        "same unstamped failure"
    );
    assert_eq!(
        report.groups()[3].primary.diagnostic.message,
        "same unstamped failure"
    );
    assert_eq!(
        metadata.into_iter().map(|item| item.0).collect::<Vec<_>>(),
        vec![
            "canonical",
            "independent",
            "unstamped first",
            "unstamped second",
        ]
    );
}

#[test]
pub(super) fn ordered_report_metadata_preserves_selected_none_and_empty_reports() {
    let cause = crate::SemanticCause::internal(Diagnostic::new(
        Severity::Error,
        TextRange::new(1, 2),
        "shared failure",
    ));
    let group = || {
        DiagnosticCascadeGroup::new(DiagnosticReportRecord {
            diagnostic: cause.diagnostic().clone(),
            source: None,
        })
    };
    let order = |sequence| DiagnosticGroupOrder {
        source_order: DiagnosticSourceOrder::Unpositioned,
        unit: None,
        sequence,
    };

    assert!(
        DiagnosticReport::from_ordered_groups_with_metadata(
            DiagnosticSourceArena::default(),
            std::iter::empty::<(
                DiagnosticGroupOrder,
                DiagnosticCascadeGroup,
                Option<&'static str>,
            )>(),
        )
        .is_none()
    );

    let (report, metadata) =
        DiagnosticReport::from_ordered_groups_with_metadata(DiagnosticSourceArena::default(), [
            (order(0), group(), None),
            (order(1), group(), Some("later label")),
        ])
        .expect("the fixture contains groups");
    assert_eq!(report.groups().len(), 1);
    assert_eq!(metadata, vec![None]);

    let (_, metadata) =
        DiagnosticReport::from_ordered_groups_with_metadata(DiagnosticSourceArena::default(), [
            (order(1), group(), None),
            (order(0), group(), Some("selected label")),
        ])
        .expect("the fixture contains groups");
    assert_eq!(metadata, vec![Some("selected label")]);
}

#[test]
pub(super) fn report_append_merges_relocated_primary_context_and_counts_one_cause() {
    let cause = crate::SemanticCause::internal(Diagnostic::in_file(
        FileId(52),
        Severity::Error,
        TextRange::new(1, 7),
        "invalid declaration type",
    ));
    let root = cause.diagnostic().clone();
    drop(cause);
    let make = |file, range, sequence| {
        DiagnosticReport::new(
            DiagnosticSourceArena::default(),
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(0),
                unit: Some(crate::UnitId(2)),
                sequence,
            },
            DiagnosticCascadeGroup::new(DiagnosticReportRecord {
                diagnostic: {
                    let mut diagnostic = root.clone();
                    diagnostic.set_source_anchor(crate::SourceAnchor { file, span: range });
                    diagnostic
                },
                source: None,
            }),
        )
    };
    let mut report = make(FileId(52), TextRange::new(1, 7), 0);
    report.append(make(FileId(81), TextRange::new(20, 26), 1));

    assert_eq!(report.groups().len(), 1);
    assert_eq!(
        report.groups()[0].primary.diagnostic.file(),
        Some(FileId(52))
    );
    assert_eq!(report.groups()[0].related.len(), 1);
    assert_eq!(
        report.groups()[0].related[0].diagnostic.file(),
        Some(FileId(81))
    );
    assert_eq!(
        report.groups()[0].related[0].diagnostic.range(),
        TextRange::new(20, 26)
    );
    assert_eq!(report.error_count(), 1);
}

#[test]
pub(super) fn report_append_preserves_relocated_cause_sources_as_related_context() {
    let mut first_db = SourceDb::new();
    let first_file = first_db.add_file("first.jai", b"bad1\n".to_vec());
    let mut second_db = SourceDb::new();
    let second_file = second_db.add_file("second.jai", b"bad2\n".to_vec());
    assert_eq!(first_file, second_file);
    let cause = crate::SemanticCause::source(Diagnostic::in_file(
        first_file,
        Severity::Error,
        TextRange::new(0, 4),
        "invalid declaration type",
    ));

    let report = |db: &SourceDb, diagnostic: Diagnostic, sequence| {
        let (sources, mut records) = DiagnosticSourceArena::capture_diagnostics(db, [diagnostic]);
        DiagnosticReport::new(
            sources,
            DiagnosticGroupOrder {
                source_order: DiagnosticSourceOrder::Position(sequence),
                unit: Some(crate::UnitId(sequence)),
                sequence: u64::from(sequence),
            },
            DiagnosticCascadeGroup::new(records.pop().unwrap()),
        )
    };
    let mut first = report(&first_db, cause.diagnostic().clone(), 0);
    let second_diagnostic = cause
        .diagnostic()
        .clone()
        .with_source_anchor(crate::SourceAnchor {
            file: second_file,
            span: cause.diagnostic().range(),
        });
    let second = report(&second_db, second_diagnostic, 1);
    drop(cause);

    first.append(second);

    assert_eq!(first.groups().len(), 1);
    assert_eq!(first.groups()[0].related.len(), 1);
    assert_eq!(first.error_count(), 1);
    let rendered = DiagnosticRenderer::new(&first.sources).render_group(&first.groups()[0]);
    assert!(
        rendered.contains("first.jai:1,1: Error: invalid declaration type"),
        "{rendered}"
    );
    assert!(
        rendered.contains("second.jai:1,1: Info: invalid declaration type"),
        "{rendered}"
    );
    assert!(rendered.contains("bad1"), "{rendered}");
    assert!(rendered.contains("bad2"), "{rendered}");
}

#[test]
pub(super) fn attaching_an_existing_primary_cause_keeps_cause_role_and_related_context() {
    let cause = crate::SemanticCause::internal(Diagnostic::in_file(
        FileId(61),
        Severity::Error,
        TextRange::new(2, 8),
        "one terminal cause",
    ));
    let order = DiagnosticGroupOrder {
        source_order: DiagnosticSourceOrder::Position(0),
        unit: Some(crate::UnitId(3)),
        sequence: 0,
    };
    let mut primary = DiagnosticReport::new(
        DiagnosticSourceArena::default(),
        order,
        DiagnosticCascadeGroup::new(DiagnosticReportRecord {
            diagnostic: cause.diagnostic().clone(),
            source: None,
        }),
    );
    let attached = DiagnosticReport::new(
        DiagnosticSourceArena::default(),
        order,
        DiagnosticCascadeGroup::new(DiagnosticReportRecord {
            diagnostic: cause.diagnostic().clone(),
            source: None,
        })
        .with_related([DiagnosticReportRecord {
            diagnostic: Diagnostic::in_file(
                FileId(61),
                Severity::Note,
                TextRange::new(20, 28),
                "dependent use",
            ),
            source: None,
        }]),
    );
    primary.attach_causes(attached);

    assert_eq!(primary.groups().len(), 1);
    assert_eq!(primary.groups()[0].causes.len(), 1);
    assert_eq!(
        primary.groups()[0].causes[0]
            .diagnostic
            .failure_occurrence(),
        cause.diagnostic().failure_occurrence()
    );
    assert_eq!(primary.groups()[0].related.len(), 1);
    assert_eq!(
        primary.groups()[0].related[0].diagnostic.message,
        "dependent use"
    );
    assert_eq!(primary.error_count(), 1);
}

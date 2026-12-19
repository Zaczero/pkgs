use super::*;

#[test]
fn public_internal_message_retains_classification_after_its_cause_is_released() {
    let detail = "TYPECHECKED reflection root published image 673 belongs to another producer";
    let diagnostic = {
        let cause = crate::SemanticCause::internal(Diagnostic::new(
            Severity::Error,
            TextRange::new(3, 7),
            detail,
        ));
        cause.diagnostic().clone()
    };
    assert_eq!(diagnostic.message, detail);
    let message = diagnostic.public_message();
    assert!(message.contains("Internal compiler error"));
    assert!(message.contains(&crate::compiler_build_description()));
    assert!(!message.contains("TYPECHECKED"));
    assert!(!message.contains("673"));
    let reissued = crate::SemanticCause::source_from_diagnostic(diagnostic);
    assert!(!reissued.is_source());
    assert_eq!(
        reissued
            .diagnostic()
            .public_message()
            .matches("Internal compiler error")
            .count(),
        1
    );
}

#[test]
fn public_source_message_is_not_reclassified_by_its_wording() {
    let message = "Undeclared identifier 'TypeId(73)'.";
    let cause = crate::SemanticCause::source(Diagnostic::new(
        Severity::Error,
        TextRange::new(3, 7),
        message,
    ));
    assert_eq!(cause.diagnostic().public_message(), message);
}

#[test]
fn deduplicates_changed_prose_by_identity_arguments_source_and_range() {
    let file = FileId(11);
    let identity =
        crate::DiagnosticIdentity::from_kind(crate::DiagnosticIdentityKind::SemaUnknownName);
    let arguments = [DiagnosticArgument::name("missing")];
    let first = identified(file, identity, arguments.clone(), "unknown name `missing`");
    let changed = identified(file, identity, arguments, "name is not declared");
    let primary = DiagnosticReportRecord {
        diagnostic: Diagnostic::new(Severity::Error, TextRange::new(2, 3), "primary"),
        source: None,
    };
    let group = DiagnosticCascadeGroup::new(primary).with_related([
        record(first, DiagnosticSourceRef(0)),
        record(changed, DiagnosticSourceRef(0)),
    ]);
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
    assert_eq!(
        report.groups()[0].related[0].diagnostic.message,
        "unknown name `missing`"
    );
}

#[test]
fn diagnostics_do_not_infer_identity_from_prose() {
    let coded = |message: &str| {
        Diagnostic::coded(
            crate::DiagnosticCode::SYNTAX_INVALID_UTF8,
            Severity::Error,
            TextRange::new(0, 1),
            message,
        )
    };
    let first = coded("first wording");
    let second = coded("second wording");
    assert_eq!(first.identity, None);
    assert_eq!(second.identity, None);
    let identity =
        crate::DiagnosticIdentity::from_kind(crate::DiagnosticIdentityKind::SyntaxInvalidUtf8);
    assert_eq!(first.with_identity(identity).identity, Some(identity));
    assert_eq!(second.with_identity(identity).identity, Some(identity));
}

#[test]
fn keeps_same_prose_with_distinct_identities() {
    let file = FileId(12);
    let first = identified(
        file,
        crate::DiagnosticIdentity::from_kind(crate::DiagnosticIdentityKind::SyntaxInvalidUtf8),
        [],
        "same prose",
    );
    let second = identified(
        file,
        crate::DiagnosticIdentity::from_kind(
            crate::DiagnosticIdentityKind::SyntaxUnexpectedDelimiter,
        ),
        [],
        "same prose",
    );
    let primary = DiagnosticReportRecord {
        diagnostic: Diagnostic::new(Severity::Error, TextRange::new(2, 3), "primary"),
        source: None,
    };
    let group = DiagnosticCascadeGroup::new(primary).with_related([
        record(first, DiagnosticSourceRef(0)),
        record(second, DiagnosticSourceRef(0)),
    ]);
    let report = DiagnosticReport::new(
        DiagnosticSourceArena::default(),
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: None,
            sequence: 0,
        },
        group,
    );
    assert_eq!(report.groups()[0].related.len(), 2);
}

#[test]
fn keeps_distinct_argument_values_with_the_same_identity_and_prose() {
    let file = FileId(15);
    let identity =
        crate::DiagnosticIdentity::from_kind(crate::DiagnosticIdentityKind::SemaUnknownName);
    let first = identified(
        file,
        identity,
        [DiagnosticArgument::count(1)],
        "invalid call",
    );
    let second = identified(
        file,
        identity,
        [DiagnosticArgument::count(2)],
        "invalid call",
    );
    let primary = DiagnosticReportRecord {
        diagnostic: Diagnostic::new(Severity::Error, TextRange::new(2, 3), "primary"),
        source: None,
    };
    let group = DiagnosticCascadeGroup::new(primary).with_related([
        record(first, DiagnosticSourceRef(0)),
        record(second, DiagnosticSourceRef(0)),
    ]);
    let report = DiagnosticReport::new(
        DiagnosticSourceArena::default(),
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(0),
            unit: None,
            sequence: 0,
        },
        group,
    );
    assert_eq!(report.groups()[0].related.len(), 2);
}

#[test]
fn arguments_are_closed_owned_and_deterministic() {
    let arguments = [
        DiagnosticArgument::name("value"),
        DiagnosticArgument::count(3),
        DiagnosticArgument::type_display("s32"),
        DiagnosticArgument::path("src/main.jai"),
        DiagnosticArgument::operation("add"),
    ];
    let first = Diagnostic::new(Severity::Error, TextRange::new(0, 1), "message")
        .with_arguments(arguments.clone());
    let second = Diagnostic::new(Severity::Error, TextRange::new(0, 1), "different message")
        .with_arguments(arguments);
    assert_eq!(first.arguments, second.arguments);
    assert_eq!(first.identity, None);
    assert_eq!(first.file(), None);
}

#[test]
fn renderer_keeps_message_prose_separate_from_arguments() {
    let diagnostic = Diagnostic::new(Severity::Error, TextRange::new(0, 0), "missing {name}")
        .with_arguments([DiagnosticArgument::name("value")]);
    let rendered = DiagnosticRenderer::new(&DiagnosticSourceArena::default()).render(
        &DiagnosticReportRecord {
            diagnostic,
            source: None,
        },
    );
    expect!["Error: missing {name}"].assert_eq(&rendered);
}

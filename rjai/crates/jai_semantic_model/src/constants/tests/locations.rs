use super::*;

#[test]
fn unplaced_diagnostics_use_the_explicit_source_anchor() {
    let anchor = jai_base::SourceAnchor {
        file: jai_base::FileId(31),
        span: jai_base::TextRange::new(10, 15),
    };
    let relative = UnplacedDiagnostic::new(
        None,
        jai_base::Severity::Error,
        jai_base::TextRange::new(2, 7),
        "relative failure",
    )
    .placed_within(anchor);
    assert_eq!(relative.file(), Some(anchor.file));
    assert_eq!(relative.range(), jai_base::TextRange::new(12, 15));

    let whole = UnplacedDiagnostic::new(
        None,
        jai_base::Severity::Error,
        jai_base::TextRange::new(2, 3),
        "whole-expression failure",
    )
    .placed_at(anchor);
    assert_eq!(whole.file(), Some(anchor.file));
    assert_eq!(whole.range(), anchor.span);
}

#[test]
fn source_buffer_diagnostics_keep_relative_offsets_without_a_file_owner() {
    let diagnostic = source_buffer_diagnostic(
        UnplacedDiagnostic::new(
            None,
            jai_base::Severity::Error,
            jai_base::TextRange::new(2, 5),
            "source-buffer failure",
        ),
        jai_base::TextRange::new(20, 25),
    );

    assert_eq!(diagnostic.file(), None);
    assert_eq!(diagnostic.range(), jai_base::TextRange::new(22, 25));
}

#[test]
fn expression_relative_diagnostics_keep_the_selected_location_and_owner() {
    use std::sync::Arc;

    use jai_base::{
        DiagnosticLocation, DiagnosticSourceSpan, FileId, LineIndex, SourceFile, SourceKind,
        SourceOriginSnapshot, SourceRevision, UnitInstanceFingerprint,
    };

    let unlocated = DiagnosticLocation::Unlocated(jai_base::TextRange::new(20, 30));
    let whole = UnplacedDiagnostic::new(
        None,
        jai_base::Severity::Error,
        jai_base::TextRange::new(0, 0),
        "whole expression",
    )
    .placed_in_location(&unlocated)
    .unwrap();
    assert_eq!(whole.location(), &unlocated);

    let source: Arc<[u8]> = Arc::from(&b"prefix expression suffix"[..]);
    let snapshot = Arc::new(SourceOriginSnapshot::new(
        UnitInstanceFingerprint([17; 32]),
        SourceFile {
            id: FileId(701),
            path: "/project/provider.jai".into(),
            kind: SourceKind::Physical,
            revision: SourceRevision(4),
            lines: LineIndex::new(&source),
            source,
            origin: None,
        },
        &[],
    ));
    let expression =
        DiagnosticSourceSpan::new(Arc::clone(&snapshot), jai_base::TextRange::new(7, 17)).unwrap();
    let retained = DiagnosticLocation::Retained(expression);
    let translated = UnplacedDiagnostic::new(
        None,
        jai_base::Severity::Error,
        jai_base::TextRange::new(2, 5),
        "relative expression failure",
    )
    .placed_in_location(&retained)
    .unwrap();
    let DiagnosticLocation::Retained(span) = translated.location() else {
        panic!("relative placement must retain the source owner");
    };
    assert_eq!(span.range(), jai_base::TextRange::new(9, 12));
    assert!(Arc::ptr_eq(span.source(), &snapshot));

    let whole = UnplacedDiagnostic::new(
        None,
        jai_base::Severity::Error,
        jai_base::TextRange::new(0, 0),
        "whole retained expression",
    )
    .placed_in_location(&retained)
    .unwrap();
    let DiagnosticLocation::Retained(span) = whole.location() else {
        panic!("whole-expression placement must retain its source owner");
    };
    assert_eq!(span.range(), jai_base::TextRange::new(7, 17));
    assert!(Arc::ptr_eq(span.source(), &snapshot));
}

use std::sync::Arc;

use expect_test::expect;

use super::*;
use crate::{
    DiagnosticSourceSpan, FileId, GeneratedSource, SourceDb, SourceFile, SourceKind, SourceOrigin,
    SourceOriginParent, SourceOriginSnapshot, SourceRevision, TextRange, UnitInstanceFingerprint,
};
mod helpers;
mod origins;
mod preview_layout;
mod retained_sources;
mod structured_output;
use helpers::{identified, record, render_fixture, report_from_db, retained_source};
mod grouping;

#[test]
fn retained_failure_projection_preserves_each_explanation_once() {
    let first = Diagnostic::in_file(
        FileId(1),
        Severity::Note,
        TextRange::new(10, 20),
        "Candidate: 'choose'.",
    );
    let second = Diagnostic::in_file(
        FileId(1),
        Severity::Note,
        TextRange::new(30, 40),
        "Candidate: 'choose'.",
    );
    let mut primary = Diagnostic::in_file(
        FileId(1),
        Severity::Error,
        TextRange::new(50, 60),
        "Procedure call matches multiple possible overloads:",
    );
    primary.notes = vec![first.clone(), second.clone()];
    let cause = crate::SemanticCause::internal(primary);
    let mut diagnostic = cause.diagnostic().clone();
    diagnostic.merge_failure_occurrence_projection(cause.diagnostic().clone());
    assert_eq!(diagnostic.notes, [first.clone(), second.clone()]);

    let mut projection = cause.diagnostic().clone();
    projection.set_source_anchor(crate::SourceAnchor {
        file: FileId(2),
        span: TextRange::new(70, 80),
    });
    let extra = Diagnostic::in_file(
        FileId(2),
        Severity::Note,
        TextRange::new(90, 100),
        "instantiated here",
    );
    projection.notes.push(extra.clone());
    let mut context = projection.clone();
    context.notes.clear();
    diagnostic.merge_failure_occurrence_projection(projection.clone());
    diagnostic.merge_failure_occurrence_projection(projection);
    assert_eq!(diagnostic.notes, [first, second, context, extra]);
}

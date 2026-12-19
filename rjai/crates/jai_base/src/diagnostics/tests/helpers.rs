use super::*;

pub(super) fn record(
    diagnostic: Diagnostic,
    source: DiagnosticSourceRef,
) -> DiagnosticReportRecord {
    DiagnosticReportRecord {
        diagnostic,
        source: Some(source),
    }
}

pub(super) fn report_from_db(
    db: &SourceDb,
    file: FileId,
    message: &str,
    source_order: u32,
) -> DiagnosticReport {
    let (sources, mut records) =
        DiagnosticSourceArena::capture_diagnostics(db, [Diagnostic::in_file(
            file,
            Severity::Error,
            TextRange::new(0, 1),
            message,
        )]);
    DiagnosticReport::new(
        sources,
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(source_order),
            unit: Some(crate::UnitId(source_order)),
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(records.pop().unwrap()),
    )
}

pub(super) fn retained_source(
    file: FileId,
    revision: SourceRevision,
    owner: u8,
    path: &str,
    bytes: &[u8],
) -> Arc<SourceOriginSnapshot> {
    let source: Arc<[u8]> = Arc::from(bytes);
    Arc::new(SourceOriginSnapshot::new(
        UnitInstanceFingerprint([owner; 32]),
        SourceFile {
            id: file,
            path: path.to_owned(),
            kind: SourceKind::Physical,
            revision,
            lines: crate::LineIndex::new(&source),
            source,
            origin: None,
        },
        &[],
    ))
}

pub(super) fn render_fixture(
    path: &str,
    source: &[u8],
    severity: Severity,
    range: TextRange,
    message: &str,
    options: RenderOptions,
) -> String {
    let mut db = SourceDb::new();
    let file = db.add_file(path, source.to_vec());
    let arena = DiagnosticSourceArena::capture(&db);
    DiagnosticRenderer::with_options(&arena, options).render(&record(
        Diagnostic::in_file(file, severity, range, message),
        DiagnosticSourceRef(0),
    ))
}

pub(super) fn identified(
    file: FileId,
    identity: DiagnosticIdentity,
    arguments: impl IntoIterator<Item = DiagnosticArgument>,
    message: &str,
) -> Diagnostic {
    Diagnostic::in_file(file, Severity::Error, TextRange::new(0, 1), message)
        .with_identity(identity)
        .with_arguments(arguments)
}

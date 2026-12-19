//! Work accounting for resolving a shared ancestry before projecting rows.

use std::cell::Cell;

use super::*;

#[test]
fn shared_forward_ancestry_resolves_once_per_scope() {
    let path = "expansion-ancestry.jai";
    let bytes = b"call();\n";
    let source = jai_base::SourceFile {
        id: jai_base::FileId(1),
        path: path.into(),
        kind: jai_base::SourceKind::Physical,
        revision: jai_base::SourceRevision(0),
        source: std::sync::Arc::from(bytes.as_slice()),
        lines: jai_base::LineIndex::new(bytes),
        origin: None,
    };
    let snapshot = std::sync::Arc::new(jai_base::SourceOriginSnapshot::new(
        jai_base::UnitInstanceFingerprint::standalone(path, "test", "host", "user"),
        source,
        &[],
    ));
    let location = DebugSourcePosition::source(
        jai_base::DiagnosticSourceSpan::new(snapshot, jai_base::TextRange::new(0, 4)).unwrap(),
    );
    for depth in [16_u32, 256] {
        let root = DebugScopeId(depth);
        let scopes = (0..=depth)
            .map(|index| DebugScope {
                id: DebugScopeId(index),
                parent: (index < depth).then_some(DebugScopeId(index + 1)),
                location: location.clone(),
                kind: DebugScopeKind::Lexical,
                owner: DebugSourceOwner::Authored,
                inlined_at: Vec::new(),
            })
            .collect::<Vec<_>>();
        let visits = Cell::new(0);
        let answers = resolve_ancestry(
            &scopes,
            |scope| {
                visits.set(visits.get() + 1);
                scope.parent
            },
            |scope, parent| parent.or(Some(scope.id)),
        );
        assert_eq!(answers.as_slice(), vec![Some(root); scopes.len()]);
        assert_eq!(visits.get(), scopes.len());
    }
}

use std::sync::Arc;

use jai_base::{
    DebuggerSourceProjections, DiagnosticSourceSpan, HashMap, SourceCoordinateContext,
    SourceOriginSnapshot, SourceProjectionError,
};
use smallvec::SmallVec;

use crate::{DebugInlineOrigin, DebugSourcePosition};

pub struct DebugSourceView<'a> {
    origins: &'a [DebugInlineOrigin],
    projections: DebuggerSourceProjections,
}

impl<'a> DebugSourceView<'a> {
    pub fn new(
        contexts: impl IntoIterator<Item = Arc<SourceCoordinateContext>>,
        origins: &'a [DebugInlineOrigin],
    ) -> Result<Self, SourceProjectionError> {
        let bindings = origins
            .iter()
            .map(|origin| origin.region.clone())
            .collect::<Vec<_>>();
        let contexts = contexts
            .into_iter()
            .chain(
                origins
                    .iter()
                    .map(|origin| Arc::clone(origin.region.context())),
            )
            .chain(
                origins
                    .iter()
                    .filter_map(|origin| origin.call_site.context().cloned()),
            );
        Ok(Self {
            origins,
            projections: DebuggerSourceProjections::new(contexts, &bindings)?,
        })
    }

    pub fn project(
        &self,
        position: &DebugSourcePosition,
    ) -> Result<jai_base::ProjectedSourceRange, SourceProjectionError> {
        position.project_debugger(&self.projections)
    }

    pub fn origin_indices(
        &self,
        position: &DebugSourcePosition,
    ) -> Result<Vec<usize>, SourceProjectionError> {
        let DebugSourcePosition::Buffer { span, context } = position else {
            return Ok(Vec::new());
        };
        let projection = self.projections.get(context)?;
        let mut indices = self
            .origins
            .iter()
            .enumerate()
            .filter(|(_, origin)| projection.matches_region(&origin.region, span.range))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        indices.sort_by_key(|index| self.origins[*index].expansion_depth);
        Ok(indices)
    }

    pub fn origin_source(
        &self,
        origin: &DebugInlineOrigin,
    ) -> Result<DiagnosticSourceSpan, SourceProjectionError> {
        match origin.region.document() {
            Some(document) => Ok(document.clone()),
            None => origin
                .region
                .context()
                .materialized_range(origin.region.generated())
                .map(|range| range.primary),
        }
    }

    pub fn snapshots<'p>(
        &self,
        positions: impl IntoIterator<Item = &'p DebugSourcePosition>,
    ) -> Result<Vec<Arc<SourceOriginSnapshot>>, SourceProjectionError> {
        let mut snapshots: Vec<Arc<SourceOriginSnapshot>> = Vec::new();
        let mut by_source = HashMap::<_, SmallVec<[usize; 1]>>::default();
        let mut last = None;
        let mut add = |source: &Arc<SourceOriginSnapshot>| {
            // Rows within a body normally share one allocation. Never use
            // identity alone: independent content views can share a revision.
            if last.is_some_and(|i: usize| Arc::ptr_eq(&snapshots[i], source)) {
                return;
            }
            let candidates = by_source.entry(source.identity()).or_default();
            if let Some(&i) = candidates
                .iter()
                .find(|&&i| snapshots[i].as_ref() == source.as_ref())
            {
                last = Some(i);
                return;
            }
            last = Some(snapshots.len());
            candidates.push(snapshots.len());
            snapshots.push(Arc::clone(source));
        };
        for position in positions {
            if let DebugSourcePosition::Source(span) = position {
                add(span.source());
                continue;
            }
            let projected = self.project(position)?;
            for source in std::iter::once(projected.primary).chain(projected.related) {
                add(source.source());
            }
        }
        for origin in self.origins {
            add(self.origin_source(origin)?.source());
            let call_site = self.project(&origin.call_site)?;
            for source in std::iter::once(call_site.primary).chain(call_site.related) {
                add(source.source());
            }
        }
        Ok(snapshots)
    }
}

#[cfg(test)]
mod tests {
    use jai_base::{
        FileId, LineIndex, SourceFile, SourceKind, SourceRevision, TextRange,
        UnitInstanceFingerprint,
    };

    use super::*;

    #[test]
    fn snapshots_deduplicate_equal_views_without_collapsing_distinct_content() {
        let path = "views.jai";
        let snapshot = |id, bytes: &[u8]| {
            Arc::new(SourceOriginSnapshot::new(
                UnitInstanceFingerprint::standalone(path, "test", "host", "user"),
                SourceFile {
                    id: FileId(id),
                    path: path.into(),
                    kind: SourceKind::Physical,
                    revision: SourceRevision(0),
                    source: Arc::from(bytes),
                    lines: LineIndex::new(bytes),
                    origin: None,
                },
                &[],
            ))
        };
        let first = snapshot(1, b"left");
        let other = snapshot(2, b"other");
        let distinct = snapshot(1, b"right");
        let equal_first = snapshot(1, b"left");
        let equal_distinct = snapshot(1, b"right");
        assert_eq!(first.identity(), distinct.identity());
        assert_ne!(first, distinct);
        assert_eq!(first, equal_first);
        assert!(!Arc::ptr_eq(&first, &equal_first));

        let positions = [
            &first,
            &first,
            &other,
            &distinct,
            &equal_first,
            &equal_distinct,
        ]
        .map(|source| {
            DebugSourcePosition::source(
                DiagnosticSourceSpan::new(Arc::clone(source), TextRange::new(0, 1)).unwrap(),
            )
        });
        let sources = DebugSourceView::new([], &[])
            .unwrap()
            .snapshots(&positions)
            .unwrap();
        assert_eq!(sources.len(), 3);
        for (admitted, expected) in sources.iter().zip([&first, &other, &distinct]) {
            assert!(Arc::ptr_eq(admitted, expected));
        }
    }
}

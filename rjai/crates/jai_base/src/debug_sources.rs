use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use crate::{
    DebuggerSourceProjection, GeneratedDebugSourceBinding, SourceCoordinateContext,
    SourceOriginSnapshot, SourceProjectionError, SourceSnapshotIdentity,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugSourceDocument {
    pub source: Arc<SourceOriginSnapshot>,
    pub path: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DebugDocumentId(usize);

impl DebugDocumentId {
    pub fn index(self) -> usize {
        self.0
    }
}

/// Output-local document identities retain their complete issuing snapshots.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DebugSourceDocuments {
    documents: Vec<DebugSourceDocument>,
    by_source: BTreeMap<SourceSnapshotIdentity, Vec<DebugDocumentId>>,
}

impl DebugSourceDocuments {
    pub fn from_documents(
        documents: impl IntoIterator<Item = DebugSourceDocument>,
    ) -> Result<Self, SourceProjectionError> {
        let mut result = Self::default();
        for document in documents {
            result.insert(document)?;
        }
        Ok(result)
    }

    pub fn find(&self, source: &Arc<SourceOriginSnapshot>) -> Option<DebugDocumentId> {
        self.by_source
            .get(&source.identity())?
            .iter()
            .copied()
            .find(|id| {
                let offered = &self.documents[id.0].source;
                Arc::ptr_eq(offered, source) || offered == source
            })
    }

    pub fn resolve(
        &self,
        source: &Arc<SourceOriginSnapshot>,
    ) -> Result<DebugDocumentId, SourceProjectionError> {
        self.find(source)
            .ok_or(SourceProjectionError::MissingDebuggerDocument {
                source: source.identity(),
            })
    }

    pub fn insert(
        &mut self,
        document: DebugSourceDocument,
    ) -> Result<DebugDocumentId, SourceProjectionError> {
        if let Some(id) = self.find(&document.source) {
            if self.documents[id.0].path != document.path {
                return Err(SourceProjectionError::ConflictingDebuggerDocument {
                    source: document.source.identity(),
                });
            }
            return Ok(id);
        }
        let id = DebugDocumentId(self.documents.len());
        self.by_source
            .entry(document.source.identity())
            .or_default()
            .push(id);
        self.documents.push(document);
        Ok(id)
    }

    pub fn get(&self, id: DebugDocumentId) -> Option<&DebugSourceDocument> {
        self.documents.get(id.0)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (DebugDocumentId, &DebugSourceDocument)> {
        self.documents
            .iter()
            .enumerate()
            .map(|(index, document)| (DebugDocumentId(index), document))
    }

    pub fn is_empty(&self) -> bool {
        self.documents.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub struct DebuggerSourceProjections {
    projections: Vec<DebuggerSourceProjection>,
    by_source: BTreeMap<SourceSnapshotIdentity, Vec<usize>>,
}

impl DebuggerSourceProjections {
    pub fn new(
        contexts: impl IntoIterator<Item = Arc<SourceCoordinateContext>>,
        bindings: &[GeneratedDebugSourceBinding],
    ) -> Result<Self, SourceProjectionError> {
        let mut result = Self::default();
        for context in contexts {
            if result.find(&context).is_some() {
                continue;
            }
            let key = context.origin().identity();
            let projection = DebuggerSourceProjection::new(context, bindings.iter().cloned())?;
            result
                .by_source
                .entry(key)
                .or_default()
                .push(result.projections.len());
            result.projections.push(projection);
        }
        Ok(result)
    }

    fn find(&self, context: &Arc<SourceCoordinateContext>) -> Option<usize> {
        self.by_source
            .get(&context.origin().identity())?
            .iter()
            .copied()
            .find(|index| {
                let admitted = self.projections[*index].context();
                Arc::ptr_eq(admitted, context) || admitted == context
            })
    }

    pub fn get(
        &self,
        context: &Arc<SourceCoordinateContext>,
    ) -> Result<&DebuggerSourceProjection, SourceProjectionError> {
        self.find(context)
            .map(|index| &self.projections[index])
            .ok_or(SourceProjectionError::WrongBuffer {
                file: context.origin().source.id,
                revision: context.origin().source.revision,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documents_distinguish_same_file_revision_across_owners_and_content_views() {
        let make = |owner, name: &str, bytes: &[u8]| {
            Arc::new(SourceOriginSnapshot::new(
                crate::UnitInstanceFingerprint([owner; 32]),
                crate::SourceFile {
                    id: crate::FileId(7),
                    revision: crate::SourceRevision(3),
                    kind: crate::SourceKind::Generated,
                    path: name.into(),
                    source: Arc::from(bytes),
                    lines: crate::LineIndex::new(bytes),
                    origin: None,
                },
                &[],
            ))
        };
        let first = make(11, "same.jai", b"first\n");
        let second = make(12, "same.jai", b"second\n");
        let view = make(11, ".added_strings.jai", b"view\n");
        let documents = DebugSourceDocuments::from_documents([
            DebugSourceDocument {
                source: Arc::clone(&first),
                path: "/artifact/a/source.jai".into(),
            },
            DebugSourceDocument {
                source: Arc::clone(&second),
                path: "/artifact/b/source.jai".into(),
            },
            DebugSourceDocument {
                source: Arc::clone(&view),
                path: "/artifact/c/.added_strings.jai".into(),
            },
        ])
        .unwrap();
        assert_ne!(
            documents.resolve(&first).unwrap(),
            documents.resolve(&second).unwrap()
        );
        assert_ne!(
            documents.resolve(&first).unwrap(),
            documents.resolve(&view).unwrap()
        );
        let independent = Arc::new(first.as_ref().clone());
        assert_eq!(
            documents.resolve(&independent).unwrap(),
            documents.resolve(&first).unwrap()
        );
        assert_eq!(
            documents
                .get(documents.resolve(&second).unwrap())
                .unwrap()
                .source
                .source
                .source
                .as_ref(),
            b"second\n"
        );
    }
}

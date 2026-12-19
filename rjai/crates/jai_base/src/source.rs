use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

const PATH_ESCAPE: char = '\u{e000}';

use serde::{Deserialize, Serialize};

use crate::{TextRange, TicketSource};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct FileId(pub u32);

/// A monotonically increasing source revision. Replacing a file preserves its `FileId` and
/// advances this value, so caches can key on identity plus revision without comparing bytes.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[repr(transparent)]
pub struct SourceRevision(pub u64);

/// A live source issuance, resolved only in its owning sealed source chain.
///
/// The ordinal comes from the compilation's issuance-order counter; unrelated
/// sessions and tests cannot advance it. The owner qualifies that live domain.
/// This token must not be serialized or enter frozen images, content/cache
/// fingerprints, emitted objects, debug information, diagnostics, or Code and
/// Type_Info records visible to programs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceIssuanceId {
    ordinal: u64,
    owner: u64,
}

impl std::fmt::Debug for SourceIssuanceId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SourceIssuanceId(..)")
    }
}

/// The source-version allocator owned by one compilation's semantic authority.
pub struct SourceIssuanceCounter {
    owner: u64,
    next: TicketSource,
}

impl SourceIssuanceCounter {
    /// Qualify this counter with its existing semantic owner identity.
    pub fn new(owner: u64) -> Self {
        Self {
            owner,
            next: TicketSource::new(),
        }
    }

    /// Reserve the next source version in this compilation's issuance order.
    pub fn issue(&self) -> SourceIssuanceId {
        let ordinal = self
            .next
            .try_issue()
            .expect("source issuance space exhausted")
            .get();
        SourceIssuanceId {
            ordinal,
            owner: self.owner,
        }
    }
}

impl std::fmt::Debug for SourceIssuanceCounter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SourceIssuanceCounter(..)")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SourceFile {
    pub id: FileId,
    /// Reversible canonical key; use `path_from_string` before host I/O.
    pub path: String,
    pub kind: SourceKind,
    pub revision: SourceRevision,
    pub source: Arc<[u8]>,
    pub lines: LineIndex,
    pub origin: Option<SourceOrigin>,
}

/// A source file crosses process boundaries without its line index, which
/// the receiver rebuilds from the bytes.
impl Serialize for SourceFile {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (
            self.id,
            &self.path,
            &self.kind,
            self.revision,
            &*self.source,
            &self.origin,
        )
            .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SourceFile {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (id, path, kind, revision, source, origin): (_, _, _, _, Vec<u8>, _) =
            Deserialize::deserialize(deserializer)?;
        let source: Arc<[u8]> = source.into();
        Ok(Self {
            id,
            path,
            kind,
            revision,
            lines: LineIndex::new(&source),
            source,
            origin,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeneratedSource {
    pub path: String,
    pub source: Vec<u8>,
    pub origin: SourceOrigin,
}

mod paths;
#[cfg(test)]
mod tests;
use paths::{normalize_path, normalize_path_string};
pub use paths::{
    path_display, path_display_for_machine, path_from_bytes, path_from_string, path_to_bytes,
    path_to_string,
};
mod database;
mod identity_map;
mod line_index;
mod origins;
pub use database::{
    SourceAppendError, SourceDb, SourceDbAdmission, SourceDbAppend, SourceDbAppendBatch,
    SourceDbAppendLease,
};
pub use identity_map::{Vfs, VfsFile, VfsLayer};
pub use line_index::{LineIndex, LinePosition};
pub use origins::{
    DiagnosticSource, DiagnosticSourceArena, DiagnosticSourceOrigin, DiagnosticSourceRef,
    DiagnosticSourceSpan, DiagnosticSourceSpanError, SourceKind, SourceOrigin, SourceOriginParent,
    SourceOriginSnapshot, SourceRangeReplacement, SourceSnapshotIdentity,
};

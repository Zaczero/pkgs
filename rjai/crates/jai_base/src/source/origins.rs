use super::*;

/// Snapshot-local reference to immutable diagnostic source bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct DiagnosticSourceRef(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SourceKind {
    Physical,
    Generated,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SourceOrigin {
    pub parent: SourceOriginParent,
    pub call_site: TextRange,
    pub definition_site: Option<TextRange>,
    pub label: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SourceOriginParent {
    /// A parent in the source database that owns the generated file.
    Local(FileId),
    /// An immutable source image owned by another semantic source domain.
    External(Arc<SourceOriginSnapshot>),
}

/// An owner-qualified source revision within one semantic source domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SourceSnapshotIdentity {
    pub owner: crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>,
    pub file: FileId,
    pub revision: SourceRevision,
}

/// Complete source ownership for a generated source parent crossing into a
/// different source database.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SourceOriginSnapshot {
    pub owner: crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>,
    pub source: SourceFile,
    /// The bounded same-database parent chain referenced by `source.origin`.
    pub parents: Vec<SourceFile>,
}

/// One range in a materialized source buffer and the range it replaced in the
/// same physical source file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SourceRangeReplacement {
    pub(crate) generated_file: FileId,
    pub(crate) generated_range: TextRange,
    pub(crate) parent_file: FileId,
    pub(crate) parent_range: TextRange,
    pub(crate) expansion_depth: usize,
}

/// A diagnostic range paired with the immutable source image that owns it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DiagnosticSourceSpan {
    source: Arc<SourceOriginSnapshot>,
    range: TextRange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DiagnosticSourceSpanError {
    #[error("diagnostic source range starts at {} after its end at {}", .range.start, .range.end)]
    ReversedRange { range: TextRange },
    #[error("diagnostic source range {}..{} exceeds {source_length} source bytes", .range.start, .range.end)]
    OutOfBounds {
        range: TextRange,
        source_length: usize,
    },
}

/// Immutable source record retained by a diagnostic report.  `SourceDb` is an
/// editor-facing mutable database; diagnostics must not consult it after their
/// report crosses an ingress boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiagnosticSource {
    pub source: DiagnosticSourceRef,
    pub file: FileId,
    pub revision: SourceRevision,
    pub semantic_owner: Option<crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>>,
    pub path: String,
    pub kind: SourceKind,
    pub bytes: Arc<[u8]>,
    pub lines: LineIndex,
    /// Original prepared-source ancestry when the parent snapshot is not part
    /// of this bounded report arena.
    pub source_origin: Option<SourceOrigin>,
    pub origin: Option<DiagnosticSourceOrigin>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DiagnosticSourceOrigin {
    pub parent: DiagnosticSourceRef,
    pub call_site: TextRange,
    pub definition_site: Option<TextRange>,
    pub label: String,
}

/// Bounded immutable source storage owned by one diagnostic report.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagnosticSourceArena {
    sources: Vec<DiagnosticSource>,
    by_identity: BTreeMap<(FileId, SourceRevision), Vec<DiagnosticSourceRef>>,
}

pub(super) fn same_origin_metadata(left: &SourceOrigin, right: &SourceOrigin) -> bool {
    // Parent FileIds are local to their source databases; compare resolved snapshots instead.
    left.call_site == right.call_site
        && left.definition_site == right.definition_site
        && left.label == right.label
}

pub(super) fn source_origin_matches_diagnostic(
    source: &SourceOrigin,
    diagnostic: &DiagnosticSourceOrigin,
) -> bool {
    source.call_site == diagnostic.call_site
        && source.definition_site == diagnostic.definition_site
        && source.label == diagnostic.label
}

pub(super) fn same_diagnostic_origin_metadata(
    left: &DiagnosticSourceOrigin,
    right: &DiagnosticSourceOrigin,
) -> bool {
    left.call_site == right.call_site
        && left.definition_site == right.definition_site
        && left.label == right.label
}

pub(super) fn origin_chain_is_resolved(
    arena: &DiagnosticSourceArena,
    source: &DiagnosticSource,
) -> bool {
    let mut source = source;
    let mut visited = BTreeSet::new();
    loop {
        if !visited.insert(source.source) {
            return true;
        }
        match (&source.source_origin, &source.origin) {
            (Some(_), None) => return false,
            (Some(source_origin), Some(origin)) => {
                if !source_origin_matches_diagnostic(source_origin, origin) {
                    return false;
                }
                let Some(parent) = arena.get(origin.parent) else {
                    return false;
                };
                let parent_matches = match &source_origin.parent {
                    SourceOriginParent::Local(file) => {
                        parent.file == *file && parent.semantic_owner == source.semantic_owner
                    },
                    SourceOriginParent::External(snapshot) => {
                        parent.semantic_owner == Some(snapshot.owner)
                            && source_file_matches_diagnostic(&snapshot.source, parent)
                    },
                };
                if !parent_matches {
                    return false;
                }
                source = parent;
            },
            (None, Some(origin)) => {
                let Some(parent) = arena.get(origin.parent) else {
                    return false;
                };
                source = parent;
            },
            (None, None) => return true,
        }
    }
}

pub(super) fn source_file_matches_diagnostic(file: &SourceFile, source: &DiagnosticSource) -> bool {
    source.file == file.id
        && source.revision == file.revision
        && source.path == file.path
        && source.kind == file.kind
        && source.bytes == file.source
        && source.lines == file.lines
        && match (&source.source_origin, &file.origin) {
            (None, None) => true,
            (Some(source_origin), Some(file_origin)) => {
                same_origin_metadata(source_origin, file_origin)
            },
            _ => false,
        }
}

pub(super) fn source_origin_parent_matches_diagnostic(
    origin: &SourceOrigin,
    owner: Option<crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>>,
    parent: &DiagnosticSource,
) -> bool {
    match &origin.parent {
        SourceOriginParent::Local(file) => parent.file == *file && parent.semantic_owner == owner,
        SourceOriginParent::External(snapshot) => {
            parent.semantic_owner == Some(snapshot.owner)
                && source_file_matches_diagnostic(&snapshot.source, parent)
        },
    }
}

impl SourceOriginSnapshot {
    pub fn identity(&self) -> SourceSnapshotIdentity {
        SourceSnapshotIdentity {
            owner: self.owner,
            file: self.source.id,
            revision: self.source.revision,
        }
    }

    pub fn new(
        owner: impl Into<crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>>,
        source: SourceFile,
        parents: &[SourceFile],
    ) -> Self {
        let by_file = parents
            .iter()
            .map(|parent| (parent.id, parent))
            .collect::<BTreeMap<_, _>>();
        let mut bounded = Vec::new();
        let mut seen = BTreeSet::from([source.id]);
        let mut next = source
            .origin
            .as_ref()
            .and_then(|origin| match &origin.parent {
                SourceOriginParent::Local(file) => Some(*file),
                SourceOriginParent::External(_) => None,
            });
        while let Some(file) = next {
            if !seen.insert(file) {
                break;
            }
            let Some(parent) = by_file.get(&file).copied() else {
                break;
            };
            next = parent
                .origin
                .as_ref()
                .and_then(|origin| match &origin.parent {
                    SourceOriginParent::Local(file) => Some(*file),
                    SourceOriginParent::External(_) => None,
                });
            bounded.push(parent.clone());
        }
        Self {
            owner: owner.into(),
            source,
            parents: bounded,
        }
    }
}

impl SourceRangeReplacement {
    pub const fn new(
        generated_file: FileId,
        generated_range: TextRange,
        parent_file: FileId,
        parent_range: TextRange,
        expansion_depth: usize,
    ) -> Self {
        Self {
            generated_file,
            generated_range,
            parent_file,
            parent_range,
            expansion_depth,
        }
    }
}

impl DiagnosticSourceSpan {
    pub fn new(
        source: Arc<SourceOriginSnapshot>,
        range: TextRange,
    ) -> Result<Self, DiagnosticSourceSpanError> {
        if range.start > range.end {
            return Err(DiagnosticSourceSpanError::ReversedRange { range });
        }
        if range.end as usize > source.source.source.len() {
            return Err(DiagnosticSourceSpanError::OutOfBounds {
                range,
                source_length: source.source.source.len(),
            });
        }
        Ok(Self { source, range })
    }

    pub fn source(&self) -> &Arc<SourceOriginSnapshot> {
        &self.source
    }

    pub const fn range(&self) -> TextRange {
        self.range
    }

    pub fn anchor(&self) -> crate::SourceAnchor {
        crate::SourceAnchor {
            file: self.source.source.id,
            span: self.range,
        }
    }
}

impl DiagnosticSourceArena {
    #[cfg(test)]
    pub fn capture(db: &SourceDb) -> Self {
        let mut arena = Self::default();
        for file in &db.files {
            arena.capture_file(db, file.id);
        }
        arena
    }
    pub fn from_source(
        file: FileId,
        revision: SourceRevision,
        path: impl Into<String>,
        kind: SourceKind,
        bytes: Arc<[u8]>,
    ) -> Self {
        let source = DiagnosticSourceRef(0);
        Self {
            sources: vec![DiagnosticSource {
                source,
                file,
                revision,
                semantic_owner: None,
                path: path.into(),
                kind,
                lines: LineIndex::new(&bytes),
                bytes,
                source_origin: None,
                origin: None,
            }],
            by_identity: BTreeMap::from([((file, revision), vec![source])]),
        }
    }

    /// Records that the single source was generated from `origin`, capturing
    /// the chain of parents it names from `parents`.
    pub fn with_origin(mut self, origin: SourceOrigin, parents: &[SourceFile]) -> Self {
        self.sources[0].source_origin = Some(origin.clone());
        self.sources[0].origin = None;
        let parent_by_file = parents
            .iter()
            .map(|parent| (parent.id, parent))
            .collect::<BTreeMap<_, _>>();
        let parent_ref = match &origin.parent {
            SourceOriginParent::Local(file) => parent_by_file.get(file).copied().map(|parent| {
                self.capture_source_file(parent, &parent_by_file, &mut BTreeMap::new())
            }),
            SourceOriginParent::External(snapshot) => {
                Some(self.capture_external_snapshot(snapshot, &mut BTreeMap::new()))
            },
        };
        if let Some(parent_ref) = parent_ref {
            self.sources[0].origin = Some(DiagnosticSourceOrigin {
                parent: parent_ref,
                call_site: origin.call_site,
                definition_site: origin.definition_site,
                label: origin.label,
            });
        }
        self
    }

    fn capture_source_file(
        &mut self,
        file: &SourceFile,
        files: &BTreeMap<FileId, &SourceFile>,
        capturing: &mut BTreeMap<usize, DiagnosticSourceRef>,
    ) -> DiagnosticSourceRef {
        self.capture_source_file_with_owner(file, None, files, capturing)
    }

    fn capture_source_file_with_owner(
        &mut self,
        file: &SourceFile,
        owner: Option<crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>>,
        files: &BTreeMap<FileId, &SourceFile>,
        capturing: &mut BTreeMap<usize, DiagnosticSourceRef>,
    ) -> DiagnosticSourceRef {
        let key = std::ptr::from_ref(file) as usize;
        if let Some(source) = capturing.get(&key) {
            return *source;
        }
        if let Some(source) = self.find_source_file(file, owner, files) {
            return source;
        }
        let source = self.push_source_file(file, owner);
        capturing.insert(key, source);
        let origin = file.origin.as_ref().and_then(|origin| {
            let parent = match &origin.parent {
                SourceOriginParent::Local(parent_file) => {
                    let parent_file = files.get(parent_file).copied()?;
                    Some(self.capture_source_file_with_owner(parent_file, owner, files, capturing))
                },
                SourceOriginParent::External(snapshot) => {
                    Some(self.capture_external_snapshot(snapshot, capturing))
                },
            }?;
            Some(DiagnosticSourceOrigin {
                parent,
                call_site: origin.call_site,
                definition_site: origin.definition_site,
                label: origin.label.clone(),
            })
        });
        capturing.remove(&key);
        self.sources[source.0 as usize].origin = origin;
        source
    }

    fn capture_external_snapshot(
        &mut self,
        snapshot: &SourceOriginSnapshot,
        capturing: &mut BTreeMap<usize, DiagnosticSourceRef>,
    ) -> DiagnosticSourceRef {
        let mut files = snapshot
            .parents
            .iter()
            .map(|parent| (parent.id, parent))
            .collect::<BTreeMap<_, _>>();
        files.insert(snapshot.source.id, &snapshot.source);
        self.capture_source_file_with_owner(
            &snapshot.source,
            Some(snapshot.owner),
            &files,
            capturing,
        )
    }

    fn push_source_file(
        &mut self,
        file: &SourceFile,
        owner: Option<crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>>,
    ) -> DiagnosticSourceRef {
        let source = DiagnosticSourceRef(self.sources.len() as u32);
        self.by_identity
            .entry((file.id, file.revision))
            .or_default()
            .push(source);
        self.sources.push(DiagnosticSource {
            source,
            file: file.id,
            revision: file.revision,
            semantic_owner: owner,
            path: file.path.clone(),
            kind: file.kind.clone(),
            bytes: Arc::clone(&file.source),
            lines: file.lines.clone(),
            source_origin: file.origin.clone(),
            origin: None,
        });
        source
    }

    fn find_source_file(
        &self,
        file: &SourceFile,
        owner: Option<crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>>,
        files: &BTreeMap<FileId, &SourceFile>,
    ) -> Option<DiagnosticSourceRef> {
        self.by_identity
            .get(&(file.id, file.revision))?
            .iter()
            .copied()
            .find(|source| {
                self.source_matches_file(*source, file, owner, files, &mut BTreeSet::new())
            })
    }

    fn source_matches_file(
        &self,
        source_ref: DiagnosticSourceRef,
        file: &SourceFile,
        owner: Option<crate::SourceOwnerIdentity<crate::UnitInstanceFingerprint>>,
        files: &BTreeMap<FileId, &SourceFile>,
        visited: &mut BTreeSet<(DiagnosticSourceRef, usize)>,
    ) -> bool {
        let Some(source) = self.get(source_ref) else {
            return false;
        };
        if source.semantic_owner != owner
            || source.revision != file.revision
            || source.path != file.path
            || source.kind != file.kind
            || source.bytes != file.source
            || source.lines != file.lines
            || source.source_origin.is_some() != file.origin.is_some()
            || !origin_chain_is_resolved(self, source)
            || source
                .source_origin
                .as_ref()
                .zip(file.origin.as_ref())
                .is_some_and(|(source_origin, file_origin)| {
                    !same_origin_metadata(source_origin, file_origin)
                })
        {
            return false;
        }

        let Some(origin) = &source.origin else {
            return file.origin.is_none();
        };
        let Some(file_origin) = &file.origin else {
            return false;
        };
        if !source_origin_matches_diagnostic(file_origin, origin) {
            return false;
        }
        let pair = (source_ref, std::ptr::from_ref(file) as usize);
        // A source reference must map to one node in the other chain. A set of
        // visited pairs alone would equate a self-cycle with a longer cycle.
        if visited.iter().any(|(visited_source, visited_file)| {
            (*visited_source == source_ref && *visited_file != pair.1)
                || (*visited_file == pair.1 && *visited_source != source_ref)
        }) {
            return false;
        }
        if !visited.insert(pair) {
            return true;
        }
        match &file_origin.parent {
            SourceOriginParent::Local(parent_file) => {
                let Some(parent_file) = files.get(parent_file).copied() else {
                    return false;
                };
                self.source_matches_file(origin.parent, parent_file, owner, files, visited)
            },
            SourceOriginParent::External(snapshot) => {
                let mut parent_files = snapshot
                    .parents
                    .iter()
                    .map(|parent| (parent.id, parent))
                    .collect::<BTreeMap<_, _>>();
                parent_files.insert(snapshot.source.id, &snapshot.source);
                self.source_matches_file(
                    origin.parent,
                    &snapshot.source,
                    Some(snapshot.owner),
                    &parent_files,
                    visited,
                )
            },
        }
    }

    pub fn capture_file(&mut self, db: &SourceDb, file: FileId) -> Option<DiagnosticSourceRef> {
        let file = db.get(file)?;
        let files = db
            .files
            .iter()
            .map(|file| (file.id, file))
            .collect::<BTreeMap<_, _>>();
        Some(self.capture_source_file(file, &files, &mut BTreeMap::new()))
    }

    /// Capture only the source snapshots referenced by a report. The returned
    /// records retain the caller's order and each record points at its own
    /// file revision rather than resolving by FileId during rendering.
    pub fn capture_diagnostics(
        db: &SourceDb,
        diagnostics: impl IntoIterator<Item = crate::Diagnostic>,
    ) -> (Self, Vec<crate::DiagnosticReportRecord>) {
        let mut arena = Self::default();
        let records = diagnostics
            .into_iter()
            .map(|diagnostic| {
                let mut record = crate::DiagnosticReportRecord {
                    diagnostic,
                    source: None,
                };
                if !record.bind_retained_source(&mut arena) {
                    record.source = record
                        .diagnostic
                        .file()
                        .and_then(|file| arena.capture_file(db, file));
                }
                record
            })
            .collect();
        (arena, records)
    }

    /// Capture a semantic source snapshot and the bounded prepared ancestry
    /// retained with it. This is the ingress for diagnostics whose semantic
    /// buffer is newer or otherwise distinct from the mutable SourceDb.
    pub fn capture_snapshot(
        &mut self,
        file: &SourceFile,
        parents: &[SourceFile],
    ) -> DiagnosticSourceRef {
        let mut files = parents
            .iter()
            .map(|parent| (parent.id, parent))
            .collect::<BTreeMap<_, _>>();
        files.insert(file.id, file);
        self.capture_source_file(file, &files, &mut BTreeMap::new())
    }

    pub fn capture_source_origin_snapshot(
        &mut self,
        snapshot: &SourceOriginSnapshot,
    ) -> DiagnosticSourceRef {
        self.capture_external_snapshot(snapshot, &mut BTreeMap::new())
    }

    /// Rebuild an arena from an already validated immutable transport image.
    /// Source references are positional; a FileId and revision may identify
    /// multiple snapshots captured from independent source databases.
    pub fn from_sources(sources: Vec<DiagnosticSource>) -> Option<Self> {
        let mut by_identity = BTreeMap::new();
        for (index, source) in sources.iter().enumerate() {
            let source_ref = DiagnosticSourceRef(u32::try_from(index).ok()?);
            if source.source != source_ref {
                return None;
            }
            by_identity
                .entry((source.file, source.revision))
                .or_insert_with(Vec::new)
                .push(source_ref);
        }
        let arena = Self {
            sources,
            by_identity,
        };
        for source in &arena.sources {
            if source.source_origin.as_ref().is_some_and(|origin| {
                matches!(&origin.parent, SourceOriginParent::External(_)) && source.origin.is_none()
            }) {
                return None;
            }
            if let Some(origin) = &source.origin {
                let parent = arena.get(origin.parent)?;
                if source.source_origin.as_ref().is_some_and(|source_origin| {
                    !source_origin_matches_diagnostic(source_origin, origin)
                        || !source_origin_parent_matches_diagnostic(
                            source_origin,
                            source.semantic_owner,
                            parent,
                        )
                }) {
                    return None;
                }
            }
        }
        Some(arena)
    }

    pub fn get(&self, source: DiagnosticSourceRef) -> Option<&DiagnosticSource> {
        self.sources.get(source.0 as usize)
    }
    pub(crate) fn as_slice(&self) -> &[DiagnosticSource] {
        &self.sources
    }
    pub(crate) fn into_sources(self) -> Vec<DiagnosticSource> {
        self.sources
    }
    pub fn iter(&self) -> impl Iterator<Item = &DiagnosticSource> {
        self.sources.iter()
    }
    pub fn len(&self) -> usize {
        self.sources.len()
    }
    pub fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Reserve source-record storage before merging a bounded source arena.
    pub fn try_reserve_source_records(
        &mut self,
        additional: usize,
    ) -> Result<(), std::collections::TryReserveError> {
        self.sources.try_reserve(additional)
    }

    pub fn merge(&mut self, other: &Self) -> Vec<DiagnosticSourceRef> {
        let mut source_map = vec![None; other.sources.len()];
        let mut merging = BTreeSet::new();
        for index in 0..other.sources.len() {
            self.merge_source(
                other,
                DiagnosticSourceRef(index as u32),
                &mut source_map,
                &mut merging,
            );
        }
        source_map
            .into_iter()
            .map(|source| source.expect("every source was merged"))
            .collect()
    }

    /// Copy only the requested source records and their ancestry into a
    /// bounded immutable arena. The returned references correspond to the
    /// input order; repeated references remain repeated.
    pub fn project(
        &self,
        references: impl IntoIterator<Item = DiagnosticSourceRef>,
    ) -> Option<(Self, Vec<DiagnosticSourceRef>)> {
        let mut projected = Self::default();
        let mut source_map = vec![None; self.sources.len()];
        let mut merging = BTreeSet::new();
        let mut mapped = Vec::new();
        for reference in references {
            self.get(reference)?;
            mapped.push(projected.merge_source(self, reference, &mut source_map, &mut merging));
        }
        Some((projected, mapped))
    }

    fn merge_source(
        &mut self,
        other: &Self,
        source_ref: DiagnosticSourceRef,
        source_map: &mut [Option<DiagnosticSourceRef>],
        merging: &mut BTreeSet<DiagnosticSourceRef>,
    ) -> DiagnosticSourceRef {
        let index = source_ref.0 as usize;
        if let Some(source) = source_map[index] {
            return source;
        }
        let source = &other.sources[index];
        let identity = (source.file, source.revision);
        let existing = self
            .by_identity
            .get(&identity)
            .into_iter()
            .flatten()
            .copied()
            .find(|candidate| {
                // An in-progress copy cannot prove equivalence before its ancestry is remapped.
                if merging.contains(candidate) {
                    return false;
                }
                self.sources_equivalent(*candidate, other, source_ref, &mut BTreeSet::new())
            });
        if let Some(existing) = existing {
            source_map[index] = Some(existing);
            return existing;
        }

        let target = DiagnosticSourceRef(self.sources.len() as u32);
        self.by_identity.entry(identity).or_default().push(target);
        self.sources.push(DiagnosticSource {
            source: target,
            file: source.file,
            revision: source.revision,
            semantic_owner: source.semantic_owner,
            path: source.path.clone(),
            kind: source.kind.clone(),
            bytes: Arc::clone(&source.bytes),
            lines: source.lines.clone(),
            source_origin: source.source_origin.clone(),
            origin: None,
        });
        source_map[index] = Some(target);
        merging.insert(target);

        let origin = source.origin.as_ref().and_then(|origin| {
            other.get(origin.parent)?;
            let parent = self.merge_source(other, origin.parent, source_map, merging);
            Some(DiagnosticSourceOrigin {
                parent,
                call_site: origin.call_site,
                definition_site: origin.definition_site,
                label: origin.label.clone(),
            })
        });
        self.sources[target.0 as usize].origin = origin;
        merging.remove(&target);
        target
    }

    fn sources_equivalent(
        &self,
        left_ref: DiagnosticSourceRef,
        right_arena: &Self,
        right_ref: DiagnosticSourceRef,
        visited: &mut BTreeSet<(DiagnosticSourceRef, DiagnosticSourceRef)>,
    ) -> bool {
        let (Some(left), Some(right)) = (self.get(left_ref), right_arena.get(right_ref)) else {
            return false;
        };
        if left.semantic_owner != right.semantic_owner
            || left.revision != right.revision
            || left.path != right.path
            || left.kind != right.kind
            || left.bytes != right.bytes
            || left.lines != right.lines
            || left.source_origin.is_some() != right.source_origin.is_some()
            || !origin_chain_is_resolved(self, left)
            || !origin_chain_is_resolved(right_arena, right)
            || left
                .source_origin
                .as_ref()
                .zip(right.source_origin.as_ref())
                .is_some_and(|(left, right)| !same_origin_metadata(left, right))
        {
            return false;
        }

        match (&left.origin, &right.origin) {
            (None, None) => true,
            (Some(left_origin), Some(right_origin)) => {
                if !same_diagnostic_origin_metadata(left_origin, right_origin) {
                    return false;
                }
                if visited.iter().any(|(visited_left, visited_right)| {
                    (*visited_left == left_ref && *visited_right != right_ref)
                        || (*visited_right == right_ref && *visited_left != left_ref)
                }) {
                    return false;
                }
                if !visited.insert((left_ref, right_ref)) {
                    return true;
                }
                self.sources_equivalent(
                    left_origin.parent,
                    right_arena,
                    right_origin.parent,
                    visited,
                )
            },
            _ => false,
        }
    }
}

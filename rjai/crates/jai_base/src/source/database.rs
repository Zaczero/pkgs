use super::*;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceDb {
    pub(super) files: Vec<SourceFile>,
    paths: BTreeMap<String, FileId>,
    next_revision: u64,
    closed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SourceAppendError {
    #[error("source snapshot {0:?} changed")]
    ChangedSnapshot(FileId),
    #[error("source file identifiers are exhausted")]
    FileIdExhausted,
    #[error("the prepared source set is closed to new acquisition")]
    Closed,
    #[error("source revisions are exhausted")]
    RevisionExhausted,
    #[error("source allocation failed: {0}")]
    Capacity(String),
    #[error("source append batch is stale")]
    StaleBatch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceDbAdmission {
    pub path: PathBuf,
    pub source: Vec<u8>,
    pub kind: SourceKind,
    pub origin: Option<SourceOrigin>,
    pub addressable: bool,
}

#[derive(Debug)]
pub struct SourceDbAppendBatch {
    base_len: usize,
    base_staged_len: usize,
    base_revision: u64,
    files: Vec<SourceFile>,
    paths: BTreeMap<String, FileId>,
    file_ids: Vec<FileId>,
    next_revision: u64,
}

/// A private SourceDb suffix. Existing files and path owners remain untouched
/// until `commit`; repeated addressable acquisitions return their exact
/// admitted snapshot.
#[derive(Debug)]
pub struct SourceDbAppend<'db> {
    db: &'db mut SourceDb,
    files: Vec<SourceFile>,
    paths: BTreeMap<String, FileId>,
    next_revision: u64,
    prepared_paths: Option<BTreeMap<String, FileId>>,
}

impl SourceDbAppendBatch {
    pub fn get<'a>(&'a self, prefix: &'a SourceDb, file: FileId) -> Option<&'a SourceFile> {
        if prefix.closed {
            return prefix.get(file);
        }
        let index = file.0 as usize;
        if index < self.base_len {
            prefix.get(file)
        } else {
            self.files.get(index.checked_sub(self.base_len)?)
        }
    }
}

impl SourceDb {
    pub fn new() -> Self {
        Self {
            next_revision: 1,
            ..Self::default()
        }
    }

    /// Index immutable, potentially sparse snapshots without assigning new IDs.
    /// The optional key is the authenticated address, not the display label.
    /// A closed database permits empty append transactions but cannot add files.
    pub fn from_closed_snapshots(
        snapshots: impl IntoIterator<Item = (SourceFile, Option<String>)>,
    ) -> Result<Self, SourceAppendError> {
        let mut paths = BTreeMap::new();
        let mut files = Vec::new();
        for (file, address) in snapshots {
            if let Some(address) = address
                && let Some(previous) = paths.insert(normalize_path_string(&address), file.id)
            {
                return Err(SourceAppendError::ChangedSnapshot(previous));
            }
            files.push(file);
        }
        files.sort_unstable_by_key(|file| file.id);
        if let Some(pair) = files.windows(2).find(|pair| pair[0].id == pair[1].id) {
            return Err(SourceAppendError::ChangedSnapshot(pair[0].id));
        }
        Ok(Self {
            files,
            paths,
            closed: true,
            ..Self::default()
        })
    }

    /// Visit the retained snapshots in FileId order, including sparse IDs.
    pub fn iter(&self) -> impl Iterator<Item = &SourceFile> {
        self.files.iter()
    }

    /// Whether the database holds immutable snapshots and refuses new sources.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    pub fn add_file(&mut self, path: impl AsRef<Path>, source: impl Into<Vec<u8>>) -> FileId {
        self.upsert(path, source.into(), SourceKind::Physical, None)
    }

    pub fn add_generated(&mut self, generated: GeneratedSource) -> FileId {
        self.upsert_encoded(
            generated.path,
            generated.source,
            SourceKind::Generated,
            Some(generated.origin),
        )
    }

    /// Store one non-addressable source occurrence while retaining its
    /// diagnostic label. Equal labels and bytes do not identify one emission.
    pub fn add_anonymous(
        &mut self,
        path: impl AsRef<Path>,
        source: impl Into<Vec<u8>>,
        kind: SourceKind,
        origin: Option<SourceOrigin>,
    ) -> Result<FileId, SourceAppendError> {
        let mut append = self.begin_append();
        let file = append.append_anonymous(path, source, kind, origin)?;
        append.commit();
        Ok(file)
    }

    /// Admit an immutable file snapshot without revising an existing path.
    pub fn admit_file(
        &mut self,
        path: impl AsRef<Path>,
        source: impl Into<Vec<u8>>,
        kind: SourceKind,
        origin: Option<SourceOrigin>,
    ) -> Result<FileId, SourceAppendError> {
        let mut append = self.begin_append();
        let file = append.admit_addressable(path, source, kind, origin)?;
        append.commit();
        Ok(file)
    }

    /// Snapshot the VFS view under the requested virtual path. The database keeps the requested
    /// path for diagnostics while the VFS decides which layer supplies its bytes.
    pub fn load_vfs(&mut self, vfs: &Vfs, path: impl AsRef<Path>) -> Option<FileId> {
        if self.closed {
            return None;
        }
        let path = normalize_path(path.as_ref());
        let file = vfs.get(&path)?.clone();
        Some(self.upsert(path, file.source, file.kind, file.origin))
    }

    pub fn admit_vfs(
        &mut self,
        vfs: &Vfs,
        path: impl AsRef<Path>,
    ) -> Result<Option<FileId>, SourceAppendError> {
        let mut append = self.begin_append();
        match append.admit_vfs(vfs, path)? {
            Some(file) => {
                append.commit();
                Ok(Some(file))
            },
            None => Ok(None),
        }
    }

    pub fn replace(&mut self, id: FileId, source: impl Into<Vec<u8>>) -> Option<SourceRevision> {
        if self.closed {
            return None;
        }
        self.files.get(id.0 as usize)?;
        let revision = self.new_revision();
        let source: Arc<[u8]> = source.into().into();
        let file = &mut self.files[id.0 as usize];
        file.lines = LineIndex::new(&source);
        file.source = source;
        file.revision = revision;
        Some(revision)
    }

    pub fn get(&self, id: FileId) -> Option<&SourceFile> {
        if self.closed {
            self.files
                .binary_search_by_key(&id, |file| file.id)
                .ok()
                .map(|index| &self.files[index])
        } else {
            self.files.get(id.0 as usize)
        }
    }
    pub fn source(&self, id: FileId) -> Option<&[u8]> {
        self.get(id).map(|file| file.source.as_ref())
    }
    pub fn file_id(&self, path: impl AsRef<Path>) -> Option<FileId> {
        self.paths.get(&normalize_path(path.as_ref())).copied()
    }
    pub fn len(&self) -> usize {
        self.files.len()
    }
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub fn begin_append(&mut self) -> SourceDbAppend<'_> {
        SourceDbAppend {
            next_revision: self.next_revision,
            db: self,
            files: Vec::new(),
            paths: BTreeMap::new(),
            prepared_paths: None,
        }
    }

    fn upsert(
        &mut self,
        path: impl AsRef<Path>,
        source: Vec<u8>,
        kind: SourceKind,
        origin: Option<SourceOrigin>,
    ) -> FileId {
        self.upsert_encoded(normalize_path(path.as_ref()), source, kind, origin)
    }

    fn upsert_encoded(
        &mut self,
        path: String,
        source: Vec<u8>,
        kind: SourceKind,
        origin: Option<SourceOrigin>,
    ) -> FileId {
        assert!(!self.closed, "cannot upsert into a closed source database");
        let path = normalize_path_string(&path);
        if let Some(id) = self.paths.get(&path).copied() {
            let revision = self.new_revision();
            let file = &mut self.files[id.0 as usize];
            file.kind = kind;
            file.source = Arc::from(source.as_slice());
            file.lines = LineIndex::new(&source);
            file.revision = revision;
            file.origin = origin;
            return id;
        }
        let id = FileId(self.files.len() as u32);
        let revision = self.new_revision();
        self.files.push(SourceFile {
            id,
            path: path.clone(),
            kind,
            revision,
            source: Arc::from(source.as_slice()),
            lines: LineIndex::new(&source),
            origin,
        });
        self.paths.insert(path, id);
        id
    }

    fn new_revision(&mut self) -> SourceRevision {
        let revision = SourceRevision(self.next_revision);
        self.next_revision = self.next_revision.saturating_add(1);
        revision
    }
}

impl SourceDbAppend<'_> {
    pub fn detach(self) -> SourceDbAppendBatch {
        SourceDbAppendBatch {
            base_len: self.db.files.len(),
            base_staged_len: 0,
            base_revision: self.db.next_revision,
            file_ids: self.files.iter().map(|file| file.id).collect(),
            files: self.files,
            paths: self.paths,
            next_revision: self.next_revision,
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &SourceFile> {
        self.db.files.iter().chain(&self.files)
    }

    pub fn get(&self, id: FileId) -> Option<&SourceFile> {
        if self.db.closed {
            return self.db.get(id);
        }
        let index = id.0 as usize;
        if index < self.db.files.len() {
            self.db.files.get(index)
        } else {
            self.files.get(index.checked_sub(self.db.files.len())?)
        }
    }

    pub fn file_id(&self, path: impl AsRef<Path>) -> Option<FileId> {
        let path = normalize_path(path.as_ref());
        self.paths
            .get(&path)
            .copied()
            .or_else(|| self.db.paths.get(&path).copied())
    }

    pub fn prepare_batch(
        &self,
        admissions: Vec<SourceDbAdmission>,
    ) -> Result<SourceDbAppendBatch, SourceAppendError> {
        if self.db.closed && !admissions.is_empty() {
            return Err(SourceAppendError::Closed);
        }
        let mut batch = SourceDbAppendBatch {
            base_len: self.db.files.len(),
            base_staged_len: self.files.len(),
            base_revision: self.next_revision,
            files: Vec::new(),
            paths: self.paths.clone(),
            file_ids: Vec::with_capacity(admissions.len()),
            next_revision: self.next_revision,
        };
        for admission in admissions {
            let path = normalize_path(&admission.path);
            if admission.addressable {
                let existing_id = batch
                    .paths
                    .get(&path)
                    .copied()
                    .or_else(|| self.db.paths.get(&path).copied());
                if let Some(id) = existing_id {
                    let existing = batch
                        .files
                        .iter()
                        .find(|file| file.id == id)
                        .or_else(|| self.get(id))
                        .expect("addressable source index names an admitted row");
                    if existing.path != path
                        || existing.kind != admission.kind
                        || existing.source.as_ref() != admission.source.as_slice()
                        || existing.origin != admission.origin
                    {
                        return Err(SourceAppendError::ChangedSnapshot(id));
                    }
                    batch.file_ids.push(id);
                    continue;
                }
            }
            let index = self
                .db
                .files
                .len()
                .checked_add(self.files.len())
                .and_then(|index| index.checked_add(batch.files.len()))
                .ok_or(SourceAppendError::FileIdExhausted)?;
            let id = FileId(u32::try_from(index).map_err(|_| SourceAppendError::FileIdExhausted)?);
            let revision = batch.next_revision;
            batch.next_revision = revision
                .checked_add(1)
                .ok_or(SourceAppendError::RevisionExhausted)?;
            let source: Arc<[u8]> = admission.source.into();
            batch.files.push(SourceFile {
                id,
                path: path.clone(),
                kind: admission.kind,
                revision: SourceRevision(revision),
                lines: LineIndex::new(&source),
                source,
                origin: admission.origin,
            });
            if admission.addressable {
                batch.paths.insert(path, id);
            }
            batch.file_ids.push(id);
        }
        Ok(batch)
    }

    pub fn batch_file_ids<'a>(&self, batch: &'a SourceDbAppendBatch) -> &'a [FileId] {
        &batch.file_ids
    }

    pub fn get_with_batch<'a>(
        &'a self,
        batch: &'a SourceDbAppendBatch,
        id: FileId,
    ) -> Option<&'a SourceFile> {
        if self.db.closed {
            return self.db.get(id);
        }
        let index = id.0 as usize;
        if index < self.db.files.len() {
            return self.db.files.get(index);
        }
        let index = index.checked_sub(self.db.files.len())?;
        if index < self.files.len() {
            return self.files.get(index);
        }
        batch.files.get(index.checked_sub(self.files.len())?)
    }

    pub fn prepare_commit(&mut self) -> Result<(), SourceAppendError> {
        if self.prepared_paths.is_some() {
            return Ok(());
        }
        self.db
            .files
            .try_reserve(self.files.len())
            .map_err(|error| SourceAppendError::Capacity(error.to_string()))?;
        let mut paths = self.db.paths.clone();
        for (path, file) in &self.paths {
            if let Some(previous) = paths.insert(path.clone(), *file)
                && previous != *file
            {
                return Err(SourceAppendError::ChangedSnapshot(*file));
            }
        }
        self.prepared_paths = Some(paths);
        Ok(())
    }

    pub fn adopt_batch(&mut self, batch: SourceDbAppendBatch) -> Result<(), SourceAppendError> {
        self.prepare_batch_adoption(&batch)?;
        self.adopt_prepared_batch(batch);
        Ok(())
    }

    pub fn adopt_prepared_batch(&mut self, mut batch: SourceDbAppendBatch) {
        assert!(
            !self.db.closed || batch.files.is_empty(),
            "cannot grow a closed source database"
        );
        debug_assert!(self.validate_batch(&batch).is_ok());
        self.files.append(&mut batch.files);
        self.paths = batch.paths;
        self.next_revision = batch.next_revision;
        self.prepared_paths = None;
    }

    pub fn validate_batch(&self, batch: &SourceDbAppendBatch) -> Result<(), SourceAppendError> {
        if self.db.closed && !batch.files.is_empty() {
            return Err(SourceAppendError::Closed);
        }
        if batch.base_len != self.db.files.len()
            || batch.base_staged_len != self.files.len()
            || batch.base_revision != self.next_revision
        {
            return Err(SourceAppendError::StaleBatch);
        }
        Ok(())
    }

    pub fn prepare_batch_adoption(
        &mut self,
        batch: &SourceDbAppendBatch,
    ) -> Result<(), SourceAppendError> {
        self.validate_batch(batch)?;
        self.files
            .try_reserve(batch.files.len())
            .map_err(|error| SourceAppendError::Capacity(error.to_string()))
    }

    /// Reuse an addressable acquisition only when it is the same immutable
    /// snapshot. Changed bytes or provenance require a separate replacement
    /// lifecycle and cannot revise an admitted file during append.
    pub fn admit_addressable(
        &mut self,
        path: impl AsRef<Path>,
        source: impl Into<Vec<u8>>,
        kind: SourceKind,
        origin: Option<SourceOrigin>,
    ) -> Result<FileId, SourceAppendError> {
        if self.db.closed {
            return Err(SourceAppendError::Closed);
        }
        let path = normalize_path(path.as_ref());
        let source = source.into();
        if let Some(id) = self
            .paths
            .get(&path)
            .copied()
            .or_else(|| self.db.paths.get(&path).copied())
        {
            let existing = self.get(id).expect("path owner names an admitted file");
            if existing.path == path
                && existing.kind == kind
                && existing.source.as_ref() == source.as_slice()
                && existing.origin == origin
            {
                return Ok(id);
            }
            return Err(SourceAppendError::ChangedSnapshot(id));
        }
        self.append(path, source, kind, origin, true)
    }

    /// Add a distinct anonymous emission. `path` remains its diagnostic label
    /// and is deliberately not entered into the addressable path index.
    pub fn append_anonymous(
        &mut self,
        path: impl AsRef<Path>,
        source: impl Into<Vec<u8>>,
        kind: SourceKind,
        origin: Option<SourceOrigin>,
    ) -> Result<FileId, SourceAppendError> {
        self.append(
            normalize_path(path.as_ref()),
            source.into(),
            kind,
            origin,
            false,
        )
    }

    pub fn append_generated(
        &mut self,
        generated: GeneratedSource,
    ) -> Result<FileId, SourceAppendError> {
        self.append_anonymous(
            generated.path,
            generated.source,
            SourceKind::Generated,
            Some(generated.origin),
        )
    }

    /// Admit a VFS snapshot without revising an already admitted path.
    pub fn admit_vfs(
        &mut self,
        vfs: &Vfs,
        path: impl AsRef<Path>,
    ) -> Result<Option<FileId>, SourceAppendError> {
        if self.db.closed {
            return Err(SourceAppendError::Closed);
        }
        let path = normalize_path(path.as_ref());
        let Some(file) = vfs.get(&path) else {
            return Ok(None);
        };
        self.admit_addressable(
            &path,
            file.source.clone(),
            file.kind.clone(),
            file.origin.clone(),
        )
        .map(Some)
    }

    fn append(
        &mut self,
        path: String,
        source: Vec<u8>,
        kind: SourceKind,
        origin: Option<SourceOrigin>,
        addressable: bool,
    ) -> Result<FileId, SourceAppendError> {
        if self.db.closed {
            return Err(SourceAppendError::Closed);
        }
        let index = self
            .db
            .files
            .len()
            .checked_add(self.files.len())
            .ok_or(SourceAppendError::FileIdExhausted)?;
        let id = FileId(u32::try_from(index).map_err(|_| SourceAppendError::FileIdExhausted)?);
        let revision = self.next_revision;
        self.next_revision = revision
            .checked_add(1)
            .ok_or(SourceAppendError::RevisionExhausted)?;
        let source: Arc<[u8]> = source.into();
        self.files.push(SourceFile {
            id,
            path: path.clone(),
            kind,
            revision: SourceRevision(revision),
            lines: LineIndex::new(&source),
            source,
            origin,
        });
        if addressable {
            self.paths.insert(path, id);
        }
        self.prepared_paths = None;
        Ok(id)
    }

    /// Publish only the prepared suffix and its new addressable path owners.
    pub fn commit(mut self) {
        self.prepare_commit()
            .expect("source append commit was prepared before publication");
        let Self {
            db,
            files,
            prepared_paths,
            next_revision,
            ..
        } = self;
        db.files.extend(files);
        db.paths = prepared_paths.expect("commit preparation installed the path index");
        db.next_revision = next_revision;
    }
}

pub struct SourceDbAppendLease<'slot, 'db> {
    slot: &'slot mut Option<SourceDbAppendBatch>,
    append: Option<SourceDbAppend<'db>>,
}

impl<'slot, 'db> SourceDbAppendLease<'slot, 'db> {
    pub fn take(
        slot: &'slot mut Option<SourceDbAppendBatch>,
        db: &'db mut SourceDb,
    ) -> Result<Self, SourceAppendError> {
        let batch = slot.as_ref().expect("retained database append");
        if db.closed && !batch.files.is_empty() {
            return Err(SourceAppendError::Closed);
        }
        if batch.base_len != db.files.len()
            || batch.base_staged_len != 0
            || batch.base_revision != db.next_revision
        {
            return Err(SourceAppendError::StaleBatch);
        }
        let batch = slot.take().expect("validated database append");
        Ok(Self {
            slot,
            append: Some(SourceDbAppend {
                db,
                files: batch.files,
                paths: batch.paths,
                next_revision: batch.next_revision,
                prepared_paths: None,
            }),
        })
    }

    pub fn publish(mut self) {
        self.append.take().expect("leased database append").commit();
    }
}

impl<'db> std::ops::Deref for SourceDbAppendLease<'_, 'db> {
    type Target = SourceDbAppend<'db>;

    fn deref(&self) -> &Self::Target {
        self.append.as_ref().expect("leased database append")
    }
}

impl std::ops::DerefMut for SourceDbAppendLease<'_, '_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.append.as_mut().expect("leased database append")
    }
}

impl Drop for SourceDbAppendLease<'_, '_> {
    fn drop(&mut self) {
        if let Some(append) = self.append.take() {
            *self.slot = Some(append.detach());
        }
    }
}

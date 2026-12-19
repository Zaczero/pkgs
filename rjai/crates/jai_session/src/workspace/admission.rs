//! Physical source acquisition and authored namespace admission. Import and
//! load search never opens inactive branches or speculatively reads bodies.

use std::fs::{File, FileType};
use std::io::{self, Read};
use std::path::Path;
use std::sync::Arc;

use jai_base::SourceOriginSnapshot;
use jai_core::{Counter, Phase, PhaseSpan};
use jai_intern::{NominalDecl, NominalKind};
use jai_ir::{
    ConditionalBranch, FileStatement, MandatoryKind, RootBinding, ScopeVisibility, SpliceDemand,
    SyntaxAnchor,
};

use super::*;
use crate::build::{SessionError, absolute_path, host_path};

#[derive(Default)]
pub(super) struct Group {
    declarations: Vec<LocalDeclId>,
    pub roots: Vec<MandatoryRoot>,
}

/// Resolve an entry or import root against the initial working directory.
/// Unlike a source-relative directive, a Windows drive-relative operand
/// explicitly selects that drive's working directory.
pub(super) fn initial_path(cwd: Option<&Path>, path: &Path) -> Result<PathBuf, SessionError> {
    if path.is_absolute() {
        return Ok(path.to_owned());
    }
    #[cfg(windows)]
    if matches!(
        path.components().next(),
        Some(std::path::Component::Prefix(_))
    ) {
        return absolute_path(path);
    }
    Ok(cwd
        .expect("relative input captured the session directory")
        .join(path))
}

/// After exact named lookup, try just the shipped entry under the final
/// (installed or remapped) root. Never fold case in user directories, paths
/// or arbitrary submodules. Source identity still belongs to the opened file.
pub(crate) fn stock_module_alias(roots: &[PathBuf], name: &str) -> Option<PathBuf> {
    let entry = match name {
        "macOS" => "macos/module.jai",
        "macOS/Toolchain" => "macos/Toolchain/module.jai",
        _ => return None,
    };
    Some(roots.last()?.join(entry))
}

/// Candidate spellings for a named module, in import search order.
/// Preserve a name's dots when constructing the `.jai` file form.
pub fn module_candidates(root: &Path, name: impl AsRef<Path>) -> [PathBuf; 3] {
    let requested = root.join(name);
    let mut file = requested.clone();
    if file.extension().is_none_or(|ext| ext != "jai") {
        file.add_extension("jai");
    }
    [requested.join("module.jai"), file, requested]
}

/// Look up a disk module in exact import order without opening its source.
pub(crate) fn resolve_module_path(
    roots: &[PathBuf],
    name: &str,
) -> Result<Option<PathBuf>, SessionError> {
    for path in roots
        .iter()
        .flat_map(|root| module_candidates(root, name))
        .chain(stock_module_alias(roots, name))
    {
        if is_regular_source(&path)? {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

pub(crate) fn is_regular_source(path: &Path) -> Result<bool, SessionError> {
    match path.metadata() {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(false)
        },
        Err(e) => Err(SessionError::source(path, e)),
    }
}

/// The two entry shapes that can supply names for offline module lookup.
/// A `.jai` suffix alone does not establish that the entry is a source file.
pub(crate) enum ModuleEntry<'a> {
    Directory,
    JaiSuffix(&'a str),
}

/// Identify directory modules before interpreting the `.jai` suffix. The
/// caller chooses how to handle probe errors and whether to verify a file
/// spelling or descend into a directory module.
pub(crate) fn classify_module_entry<'a>(
    path: &Path,
    kind: FileType,
    leaf: &'a str,
    regular: impl FnOnce(&Path) -> Result<bool, SessionError>,
) -> Result<Option<ModuleEntry<'a>>, SessionError> {
    if !kind.is_file() && regular(&path.join("module.jai"))? {
        Ok(Some(ModuleEntry::Directory))
    } else {
        Ok(leaf.strip_suffix(".jai").map(ModuleEntry::JaiSuffix))
    }
}

/// Suggest only a change to the final component of a named module. Check
/// exact lookup on plausible spellings without opening or admitting sources.
pub(crate) fn similar_module(
    roots: &[PathBuf],
    name: &str,
    spellable: impl Fn(&str) -> bool,
) -> Option<String> {
    let requested = Path::new(name);
    let leaf = requested.file_name()?.to_str()?;
    let prefix = name.strip_suffix(leaf)?;
    let parent = requested.parent()?;
    if name.chars().any(char::is_control)
        || !spellable(name)
        || !requested
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
    {
        return None;
    }
    let mut installed = Vec::new();
    if prefix.is_empty() {
        installed.push("Compiler".to_owned());
    }
    for root in roots {
        let Ok(entries) = std::fs::read_dir(root.join(parent)) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.chars().any(char::is_control) {
                continue;
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            let best_effort = |path: &Path| is_regular_source(path).or(Ok(false));
            let candidate = match classify_module_entry(&path, kind, name, best_effort) {
                Ok(Some(ModuleEntry::Directory)) => name,
                Ok(Some(ModuleEntry::JaiSuffix(stem)))
                    if kind.is_file() || is_regular_source(&path).unwrap_or(false) =>
                {
                    // The resolver does not append another `.jai` to a name
                    // that already ends with that extension.
                    if stem.is_empty() || stem.ends_with(".jai") {
                        name
                    } else {
                        stem
                    }
                },
                _ => continue,
            };
            installed.push(candidate.to_owned());
        }
    }
    let best = jai_core::spelling::closest_matching(
        leaf,
        installed.iter().map(String::as_str),
        |candidate| {
            let full = format!("{prefix}{candidate}");
            spellable(&full)
                && (full == "Compiler"
                    || resolve_module_path(roots, &full).is_ok_and(|path| path.is_some()))
        },
    )?;
    Some(format!("{prefix}{best}"))
}

/// Compare module candidates without reading their bodies. A directory or
/// a file in place of a directory is a miss; an inaccessible file is not.
pub fn module_candidate_identity(path: &Path) -> Result<Option<(u64, u64)>, SessionError> {
    match path.metadata() {
        Ok(meta) if meta.is_file() => jai_base::io::file_identity(&meta).map(Some),
        Ok(_) => Ok(None),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        },
        Err(error) => Err(error),
    }
    .map_err(|error| SessionError::source(path, error))
}

// These private #compiler providers belong beside the winning Basic entry,
// which need not be the first spelling admitted for that physical file.
const BASIC_RESOURCES: [(&str, &[u8]); 2] = [
    (
        "Memory_Observation.jai",
        include_bytes!("../../../../modules/Basic/Memory_Observation.jai"),
    ),
    (
        "Memory_Debugger.jai",
        include_bytes!("../../../../modules/Basic/Memory_Debugger.jai"),
    ),
];

#[derive(Default, PartialEq, Eq)]
enum Resource {
    #[default]
    Unseen,
    /// An exact snapshot, not necessarily the file beside the selected Basic.
    Pending(FileId),
    Provider(FileId),
}

#[derive(Default)]
pub(super) struct BasicResources {
    entry: Option<PathBuf>,
    resources: [Resource; BASIC_RESOURCES.len()],
}

impl BasicResources {
    pub(super) fn contains(&self, file: FileId) -> bool {
        self.resources.contains(&Resource::Provider(file))
    }
}

/// Physical source bytes retained per workspace (one charge per file identity),
/// or per standalone driver/documentation read outside a workspace.
pub(super) const SOURCE_LIMIT: jai_base::ResourceLimit = jai_base::ResourceLimit {
    variable: "JAI_SOURCE_BYTES",
    default: 256 * 1024 * 1024,
};

const MAX_SOURCE_BYTES: u64 = u32::MAX as u64;

pub(super) fn check_source_size(path: &Path, len: usize) -> Result<(), SessionError> {
    if len as u64 > MAX_SOURCE_BYTES {
        return Err(SessionError::source(
            path,
            io::Error::other("Jai source exceeds the 32-bit byte-coordinate domain"),
        ));
    }
    Ok(())
}

/// A physical source selected before executing guest code. The descriptor
/// pins the inode even if the spelling is renamed or replaced.
pub(crate) struct PhysicalSource {
    input: File,
    len: u64,
    identity: (u64, u64),
}

impl PhysicalSource {
    pub(crate) fn open(path: &Path) -> Result<Option<Self>, SessionError> {
        let input = match File::open(path) {
            Ok(file) => file,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(None);
            },
            // Windows File::open rejects directories. Only skip the candidate
            // if metadata confirms a directory, never on a denied file.
            #[cfg(windows)]
            Err(error)
                if error.kind() == io::ErrorKind::PermissionDenied
                    && std::fs::metadata(path).is_ok_and(|metadata| metadata.is_dir()) =>
            {
                return Ok(None);
            },
            Err(error) => return Err(SessionError::source(path, error)),
        };
        let metadata = input
            .metadata()
            .map_err(|error| SessionError::source(path, error))?;
        if metadata.is_dir() {
            return Ok(None);
        }
        if !metadata.is_file() {
            return Err(SessionError::source(
                path,
                io::Error::other("not a regular Jai source"),
            ));
        }
        let identity = jai_base::io::file_identity(&metadata)
            .map_err(|error| SessionError::source(path, error))?;
        Ok(Some(Self {
            input,
            len: metadata.len(),
            identity,
        }))
    }

    pub(crate) fn read(&self, path: &Path) -> Result<Vec<u8>, SessionError> {
        self.read_with_budget(path, SOURCE_LIMIT.configured())
    }

    fn read_with_budget(&self, path: &Path, remaining: usize) -> Result<Vec<u8>, SessionError> {
        let probe = MAX_SOURCE_BYTES.min(remaining as u64) + 1;
        // Metadata is a reservation hint, not an assertion about what a read
        // returns. Cap eager allocation for sparse or concurrently grown files.
        const MAX_RESERVATION: u64 = 16 * 1024 * 1024;
        let capacity = self.len.saturating_add(1).min(MAX_RESERVATION).min(probe) as usize;
        let mut bytes = Vec::with_capacity(capacity);
        // Use the reader adapter rather than File::read_to_end, which would
        // query file metadata again. Reject only an observed oversized source.
        (&self.input)
            .take(probe)
            .read_to_end(&mut bytes)
            .map_err(|error| SessionError::source(path, error))?;
        check_source_size(path, bytes.len())?;
        if bytes.len() > remaining {
            return Err(SessionError::source(
                path,
                io::Error::new(
                    io::ErrorKind::FileTooLarge,
                    format!(
                        "physical source byte budget exceeded ({}; {remaining} bytes remaining)",
                        SOURCE_LIMIT.variable
                    ),
                ),
            ));
        }
        Ok(bytes)
    }

    pub(crate) fn identity(&self) -> (u64, u64) {
        self.identity
    }
}

impl Workspace {
    /// Cache admitted sources and their inode aliases, not search misses.
    /// A metaprogram may create a missing candidate and explicitly load it.
    pub(super) fn acquire(&mut self, path: &Path) -> Result<Option<FileId>, SessionError> {
        self.acquire_source(path, None)
    }

    fn acquire_source(
        &mut self,
        path: &Path,
        selected: Option<&PhysicalSource>,
    ) -> Result<Option<FileId>, SessionError> {
        // Windows joins can replace even an absolute base with a drive-relative
        // path (C:foo). Never redirect a lexical directive to a process drive cwd.
        if !path.is_absolute() {
            return Err(SessionError::Entry(format!(
                "expected a fully rooted source path, got `{}`",
                path.display()
            )));
        }
        if let Some(&known) = self.paths.get(path) {
            return Ok(Some(known));
        }
        let opened;
        let source = if let Some(selected) = selected {
            selected
        } else {
            opened = PhysicalSource::open(path)?;
            let Some(source) = &opened else {
                return Ok(None);
            };
            source
        };
        let physical = source.identity();
        if let Some(&id) = self.physical.get(&physical) {
            self.admit_physical_path(path, id)?;
            return Ok(Some(id));
        }
        let bytes = source.read_with_budget(path, self.remaining_source_bytes)?;
        let installed = self.installed_plugin_module(path, physical, &bytes)?;
        self.remaining_source_bytes -= bytes.len();
        let file = self.admit_source(path, bytes.into());
        if let Some(stock) = installed {
            self.plugins.module = Some(file);
            if path != stock {
                self.paths.insert(stock, file);
            }
        }
        self.physical.insert(physical, file);
        if let Some(inputs) = &self.protected_sources {
            inputs.admit(physical);
        }
        self.admit_physical_path(path, file)?;
        Ok(Some(file))
    }

    fn admit_physical_path(&mut self, path: &Path, file: FileId) -> Result<(), SessionError> {
        self.paths.insert(path.to_owned(), file);
        for (index, (_, stock)) in BASIC_RESOURCES.iter().enumerate() {
            let slot = &mut self.basic_resources.resources[index];
            if !matches!(slot, Resource::Provider(_))
                && self.sources[file.0 as usize].bytes.as_ref() == *stock
            {
                *slot = Resource::Pending(file);
                return self.bind_basic_resource(index);
            }
        }
        Ok(())
    }

    // The #load and named import can arrive in either order. Only inspect a
    // sibling after admitting matching bytes. Resolve symlinks and `..` as
    // the filesystem does, then keep the answer stable through lowering.
    fn bind_basic_resource(&mut self, index: usize) -> Result<(), SessionError> {
        let slot = &mut self.basic_resources.resources[index];
        let (Some(entry), Resource::Pending(candidate)) = (&self.basic_resources.entry, &*slot)
        else {
            return Ok(());
        };
        let (name, stock) = BASIC_RESOURCES[index];
        let path = entry.with_file_name(name);
        let file = if let Some(&known) = self.paths.get(&path) {
            known
        } else {
            let Some(metadata) = jai_base::io::if_present(path.metadata())
                .map_err(|error| SessionError::source(&path, error))?
            else {
                return Ok(());
            };
            let identity = jai_base::io::file_identity(&metadata)
                .map_err(|error| SessionError::source(&path, error))?;
            let Some(&known) = self.physical.get(&identity) else {
                return Ok(());
            };
            known
        };
        // Several copies may have been loaded before the import. Recheck
        // only if the sibling is not the snapshot we just compared.
        if file == *candidate || self.sources[file.0 as usize].bytes.as_ref() == stock {
            self.paths.entry(path).or_insert(file);
            *slot = Resource::Provider(file);
        }
        Ok(())
    }

    pub(crate) fn admitted_physical_source(&self, file: FileId, source: &PhysicalSource) -> bool {
        self.physical.get(&source.identity()) == Some(&file)
    }

    pub(super) fn admit_source(&mut self, path: &Path, bytes: std::sync::Arc<[u8]>) -> FileId {
        self.admit_source_with_origin(path, bytes, None, SourceBasis::Authored)
    }

    pub(super) fn admit_generated_source(
        &mut self,
        path: &Path,
        bytes: Arc<[u8]>,
        origin: Option<jai_base::SourceOrigin>,
        directory: Option<PathBuf>,
    ) -> FileId {
        self.admit_source_with_origin(path, bytes, origin, SourceBasis::Generated(directory))
    }

    pub(super) fn admit_source_with_origin(
        &mut self,
        path: &Path,
        bytes: Arc<[u8]>,
        origin: Option<jai_base::SourceOrigin>,
        basis: SourceBasis,
    ) -> FileId {
        let file = FileId(u32::try_from(self.sources.len()).expect("source ID overflow"));
        let start = self.epoch.and_then(|epoch| self.trace.timestamp(epoch));
        self.trace.add(Counter::BytesLexed, bytes.len() as u64);
        let ir = IrFile::parse(file, bytes.clone());
        self.trace.add(Counter::FilesParsed, 1);
        if let Some(start_ns) = start
            && let Some(end_ns) = self.epoch.and_then(|epoch| self.trace.timestamp(epoch))
        {
            self.trace.record(PhaseSpan {
                phase: Phase::Parse,
                worker: jai_core::telemetry::COORDINATOR_WORKER,
                flags: 0,
                entity_id: file.0,
                start_ns,
                end_ns,
            });
        }
        for diag in ir.diagnostics() {
            self.diags.push(diag.clone());
        }
        let module_sites = ir
            .module_directives()
            .enumerate()
            .map(|(index, site)| (site.directive_token, index))
            .collect();
        self.sources.push(Source {
            ir: Some(ir),
            module_sites,
            ..Source::new(SourceText {
                basis,
                path: path.to_owned(),
                bytes,
                origin: origin.map(Arc::new),
                owner: FileOwner::Unassigned,
            })
        });
        file
    }

    pub(super) fn source_capture(&self, id: ScopeFileId) -> &Arc<SourceOriginSnapshot> {
        if let Some(retained) = self.source_origins.get(id.to_u32()) {
            return retained;
        }
        let file = self.files[id];
        let retained = Arc::new(self.source(id).owned_snapshot(file.file, file.instance));
        match self.source_origins.insert(id.to_u32(), retained) {
            Ok(()) | Err(_) => {},
        }
        self.source_origins
            .get(id.to_u32())
            .expect("source provenance published")
    }

    /// A target guard belongs at each import into the stock module tree. Walk
    /// actual resolved edges only on failure, after all imports have settled:
    /// one POSIX instance can explain several independent user imports.
    pub(crate) fn report_target_guard(&self, diag: &Diag, emit: &mut impl FnMut(Diag)) -> bool {
        let Some((file, _)) = diag.location else {
            return false;
        };
        let Some(source) = self.sources.get(file.0 as usize) else {
            return false;
        };
        // The module chooses its guard with #if. Only redirect assertions
        // from the shipped guard sources, never from a matching import name.
        const GUARDS: &[&[u8]] = &[
            include_bytes!("../../../../modules/POSIX/requires_linux.jai"),
            include_bytes!("../../../../modules/POSIX/requires_unix.jai"),
            include_bytes!("../../../../modules/POSIX/requires_native.jai"),
            include_bytes!("../../../../modules/POSIX/requires_macos.jai"),
        ];
        if source.origin.is_some() || !GUARDS.contains(&source.bytes.as_ref()) {
            return false;
        }
        let mut pending = Vec::new();
        for (&id, &unit) in &self.import_files {
            let mutation = self.mutations[id];
            if self.files[unit].file == file
                && mutation.root.kind == MandatoryKind::Load
                && let Some(root) = self
                    .source(mutation.file)
                    .path
                    .parent()
                    .and_then(Path::parent)
            {
                pending.push((self.files[unit].module, root));
            }
        }
        let mut seen = jai_base::HashSet::default();
        let mut emitted = false;
        while let Some((module, root)) = pending.pop() {
            if !seen.insert(module) {
                continue;
            }
            for (&id, &unit) in &self.import_files {
                let mutation = self.mutations[id];
                if self.files[unit].module != module || mutation.root.kind == MandatoryKind::Load {
                    continue;
                }
                let importer = self.files[mutation.file];
                if importer.module != PROGRAM && self.source(mutation.file).path.starts_with(root) {
                    pending.push((importer.module, root));
                    continue;
                }
                let Some((name, _)) = self.modules[module].import else {
                    continue;
                };
                let mut error = diagnostic(
                    importer.file,
                    mutation.root.span,
                    diag.code,
                    format!("module `{name}` is unavailable on `{}`", self.target.name()),
                );
                error
                    .notes
                    .push(jai_core::DiagNote::note(None, &diag.message));
                emit(error);
                emitted = true;
            }
        }
        emitted
    }

    pub(super) fn resolve_module(&mut self, name: &str) -> Result<Option<FileId>, SessionError> {
        if let Some(&file) = self.module_resolutions.get(name) {
            return Ok(Some(file));
        }
        if name == "Compiler" {
            let path = Path::new("<compiler>/Compiler.jai");
            let source = jai_compiler_schema::compiler_module_source();
            let file = self.admit_source(path, source.as_bytes().into());
            self.compiler_file = Some(file);
            self.module_resolutions.insert(name.to_owned(), file);
            return Ok(Some(file));
        }
        for index in 0..self.module_dirs.len() {
            for path in module_candidates(&self.module_dirs[index], name) {
                if let Some(file) = self.acquire(&path)? {
                    if name == "Basic" {
                        self.basic_resources.entry = Some(path);
                        for index in 0..BASIC_RESOURCES.len() {
                            self.bind_basic_resource(index)?;
                        }
                    }
                    self.module_resolutions.insert(name.to_owned(), file);
                    return Ok(Some(file));
                }
            }
        }
        if let Some(path) = stock_module_alias(&self.module_dirs, name)
            && let Some(file) = self.acquire(&path)?
        {
            self.module_resolutions.insert(name.to_owned(), file);
            return Ok(Some(file));
        }
        Ok(None)
    }

    pub(crate) fn provide_module(
        &mut self,
        request: MutatorId,
        kind: u8,
        payload: Vec<u8>,
        response_site: Option<jai_base::DiagnosticSourceSpan>,
    ) -> Result<FileId, SessionError> {
        let file = match kind {
            0 => self.resolve_module(
                std::str::from_utf8(&payload)
                    .map_err(|_| SessionError::Entry("module name is not UTF-8".into()))?,
            )?,
            1 | 2 => {
                let mut path = absolute_path(&host_path(&payload)?)?;
                if kind == 2 {
                    path.push("module.jai");
                }
                self.acquire(&path)?
            },
            3 if u32::try_from(payload.len()).is_ok() => Some(
                self.admit_generated_source(
                    &PathBuf::from(format!("<provided-import>/{}.jai", self.sources.len())),
                    payload.into(),
                    response_site.map(|site| jai_base::SourceOrigin {
                        parent: jai_base::SourceOriginParent::External(Arc::clone(site.source())),
                        call_site: site.range(),
                        definition_site: None,
                        label: "provide_import".into(),
                    }),
                    self.source_directory(
                        self.files[self.mutations[request].file].file,
                        insertions::SourceSite::Directive(self.mutations[request].root.span.start),
                    )
                    .map(Path::to_owned),
                ),
            ),
            _ => {
                return Err(SessionError::Entry(
                    "invalid provided import kind or source length".into(),
                ));
            },
        };
        file.ok_or_else(|| SessionError::Entry("selected import provider was not found".into()))
    }

    pub(crate) fn attachment_file(&self, parent: ScopeFileId, file: FileId) -> Option<ScopeFileId> {
        self.units.get(&(self.files[parent].module, file)).copied()
    }

    pub(crate) fn message_file(&self, unit: ScopeFileId) -> (&Path, bool) {
        let source = self.source(unit);
        (&source.path, source.is_generated())
    }

    pub(crate) fn program_file(&self, file: FileId) -> Option<ScopeFileId> {
        self.units.get(&(PROGRAM, file)).copied()
    }

    /// The lexical view was captured at the miss. Validate named aliases only
    /// now, against the actual results of mandatory (possibly remapped or
    /// parameterized) imports. Never start a check to improve a diagnostic.
    #[cold]
    pub(crate) fn add_import_hints(&self, diagnostics: &mut [Diag]) {
        use jai_core::diag::{ImportSearch, QualifierSource};
        use jai_core::{DiagNote, DiagNoteKind};
        let aliases = std::cell::OnceCell::new();
        for diag in diagnostics.iter_mut() {
            diag.notes.retain_mut(|note| {
                let DiagNoteKind::FindImport {
                    qualifiers,
                    use_kind,
                    search,
                } = &note.kind
                else {
                    return true;
                };
                let member = SymId::intern(&note.message);
                let mut valid = qualifiers.iter().filter(|q| {
                    let QualifierSource::Pending(file, span) = q.source else {
                        return true;
                    };
                    let index = aliases.get_or_init(|| {
                        let mut index = Map::default();
                        for (id, import) in self.mutations.iter_enumerated() {
                            if import.root.kind != MandatoryKind::Import {
                                continue;
                            }
                            let key = (self.files[import.file].file, import.root.span);
                            let module = self.import_results.get(&id).copied();
                            // Multiple instances of the same physical alias must agree.
                            index
                                .entry(key)
                                .and_modify(|prior| {
                                    if *prior != module {
                                        *prior = None;
                                    }
                                })
                                .or_insert(module);
                        }
                        index
                    });
                    index.get(&(file, span)).is_some_and(|module| {
                        module.is_some_and(|m| {
                            jai_check::exported_for_use(self, m, member, use_kind, true)
                        })
                    })
                });
                // Sorted by rank, then spelling. Equal repairs from different
                // spellings are one answer; distinct equal-ranked repairs tie.
                let Some(best) = valid.next() else {
                    return matches!(search, ImportSearch::Unqualified { .. });
                };
                if valid
                    .take_while(|q| q.rank == best.rank)
                    .any(|q| q.name != best.name)
                {
                    return false;
                }
                *note = DiagNote::help(if best.source == QualifierSource::Field {
                    format!("did you mean `{}`?", best.name)
                } else {
                    format!("use `{}.{member}`", best.name)
                });
                true
            });
        }
        crate::doc::add_hints(&self.module_dirs, self.target, diagnostics, |file, name| {
            // A disk outline cannot establish the effect of a replacement or
            // repair a miss inside the very module it would ask us to import.
            if !self.import_remaps.is_empty()
                && self.import_remaps.keys().any(|(_, from)| from == name)
            {
                return false;
            }
            let Some(entry) = self.module_resolutions.get(name) else {
                return true;
            };
            !self.files.iter().any(|unit| {
                unit.file == file
                    && self.modules[self.owning_module(unit.module)]
                        .import
                        .is_some_and(|(_, source)| source == *entry)
            })
        });
    }

    /// Recover one shortest active import chain only when reporting an error.
    /// A file shared by multiple instances has no unambiguous owner here.
    #[cold]
    pub(crate) fn explain_imports(&self, diagnostics: &mut [Diag]) {
        let mut edges = Map::<ScopeFileId, Vec<(ScopeFileId, MutatorId)>>::default();
        let mut parents = Map::default();
        let mut queue = std::collections::VecDeque::new();
        for (id, mutation) in self.mutations.iter_enumerated() {
            let Some(&target) = self.import_files.get(&id) else {
                continue;
            };
            if self.files[target].module == PROGRAM {
                continue;
            }
            edges.entry(mutation.file).or_default().push((target, id));
            if self.files[mutation.file].module == PROGRAM {
                queue.push_back(mutation.file);
            }
        }
        while let Some(file) = queue.pop_front() {
            for (target, id) in edges.remove(&file).unwrap_or_default() {
                parents.entry(target).or_insert_with(|| {
                    queue.push_back(target);
                    id
                });
            }
        }
        let mut reported = jai_base::HashSet::default();
        for diag in diagnostics {
            let Some((file, _)) = diag.location else {
                continue;
            };
            if diag.severity != jai_core::DiagSeverity::Error
                || !matches!(
                    self.sources.get(file.0 as usize).map(|s| s.owner),
                    Some(FileOwner::One(_))
                )
            {
                continue;
            }
            let Some((mut unit, _)) = self
                .files
                .iter_enumerated()
                .find(|(_, unit)| unit.file == file)
            else {
                continue;
            };
            while let Some(&id) = parents.get(&unit) {
                if !reported.insert(id) {
                    break;
                }
                let mutation = self.mutations[id];
                // Keep import edges within authored code, but never add one
                // back to a compiler-owned caller after diagnostic projection.
                if self
                    .plugins
                    .is_private_source(self.files[mutation.file].file)
                {
                    break;
                }
                // The generated source already points at the literal. Keep
                // walking to outer imports without repeating the entire body.
                if self
                    .inline_import_sources
                    .get(&(self.files[mutation.file].file, mutation.root.token))
                    == Some(&self.files[unit].file)
                {
                    unit = mutation.file;
                    continue;
                }
                let action = if mutation.root.kind == MandatoryKind::Load {
                    "loaded"
                } else {
                    "imported"
                };
                diag.notes.push(jai_core::DiagNote::note(
                    Some((self.files[mutation.file].file, mutation.root.span)),
                    format!("{action} here for `{}`", self.target.name()),
                ));
                unit = mutation.file;
            }
        }
    }

    pub(super) fn similar_module(&self, name: &str) -> Option<String> {
        similar_module(&self.module_dirs, name, |_| true)
    }

    pub(crate) fn open(
        &mut self,
        path: &Path,
        selected: Option<&PhysicalSource>,
        module_root_variable: Option<&str>,
    ) -> Result<Vec<FacetKey>, SessionError> {
        let entry = initial_path(self.cwd.as_deref(), path)?;
        let file = self.acquire_source(&entry, selected)?.ok_or_else(|| {
            if std::fs::metadata(&entry).is_ok_and(|m| m.is_dir()) {
                SessionError::Entry(format!(
                    "`{}` is a directory; expected a .jai source file",
                    path.display()
                ))
            } else {
                SessionError::source(
                    path,
                    io::Error::new(io::ErrorKind::NotFound, "entry source not found"),
                )
            }
        })?;
        let mut demands = self.bootstrap(module_root_variable)?;
        demands.push(FacetKey::FileIndex(self.admit_file(file, PROGRAM)));
        Ok(demands)
    }

    pub(crate) fn add_extra_sources(
        &mut self,
        sources: &[(String, String)],
        roots: &mut Vec<FacetKey>,
    ) -> Result<(), SessionError> {
        for (name, source) in sources {
            let (_, root) = self.add_named_program_source(Path::new(name), source)?;
            roots.push(root);
        }
        Ok(())
    }

    /// The generated CLI has a lexical base, not a physical filename. Capture
    /// it before a plugin can change the process directory in its init hook.
    pub(crate) fn add_default_entry(
        &mut self,
        path: &Path,
        source: Arc<[u8]>,
    ) -> Result<(FileId, FacetKey), SessionError> {
        let directory = self.cwd.clone().expect("virtual entry captures cwd");
        let entry =
            self.add_program_source(path, source, SourceBasis::Generated(Some(directory)))?;
        self.plugins.host = plugins::Host::DefaultBuild(entry.0);
        Ok(entry)
    }

    pub(crate) fn add_check_observer(
        &mut self,
        source: Vec<u8>,
    ) -> Result<(FileId, FacetKey), SessionError> {
        let entry = self.add_program_source(
            Path::new("<automatic Check>"),
            source,
            SourceBasis::Generated(None),
        )?;
        self.plugins.host = plugins::Host::Observer(entry.0);
        Ok(entry)
    }

    pub(crate) fn add_named_program_source(
        &mut self,
        path: &Path,
        text: &str,
    ) -> Result<(FileId, FacetKey), SessionError> {
        self.add_program_source(path, text.as_bytes(), SourceBasis::Authored)
    }

    fn add_program_source(
        &mut self,
        path: &Path,
        source: impl AsRef<[u8]> + Into<Arc<[u8]>>,
        basis: SourceBasis,
    ) -> Result<(FileId, FacetKey), SessionError> {
        check_source_size(path, source.as_ref().len())?;
        let file = self.admit_source_with_origin(path, source.into(), None, basis);
        Ok((file, FacetKey::FileIndex(self.admit_file(file, PROGRAM))))
    }

    /// Seed the location view before any #location or #caller_location query.
    pub(crate) fn add_snippet(
        &mut self,
        path: &Path,
        prefix: &str,
        text: &str,
        suffix: &str,
    ) -> Result<(FileId, FacetKey), SessionError> {
        let source = format!("{prefix}{text}{suffix}");
        let (file, root) = self.add_named_program_source(path, &source)?;
        self.sources[file.0 as usize]
            .lines
            .set(jai_base::LineIndex::after_prefix(
                source.as_bytes(),
                prefix.len() as u32,
            ))
            .expect("fresh snippet");
        Ok((file, root))
    }

    pub(crate) fn add_build_file(
        &mut self,
        path: &Path,
    ) -> Result<(FileId, FacetKey), SessionError> {
        // A compiler operation uses the process directory at issuance,
        // not the workspace's earlier bootstrap directory.
        let absolute = absolute_path(path)?;
        let file = self.acquire(&absolute)?.ok_or_else(|| {
            SessionError::Entry(format!(
                "cannot open build file `{}`: no such file or directory",
                path.display()
            ))
        })?;
        Ok((file, FacetKey::FileIndex(self.admit_file(file, PROGRAM))))
    }

    /// The VM clones the issuing source snapshot, preserving its byte allocation.
    /// A file number alone is workspace-local; reported snapshots can even share
    /// bytes with another workspace, but never issue calls here.
    pub(crate) fn build_string_directory(
        &self,
        origin: &jai_base::SourceOrigin,
    ) -> Result<Option<PathBuf>, SessionError> {
        if let jai_base::SourceOriginParent::External(parent) = &origin.parent
            && let Some(source) = self.sources.get(parent.source.id.0 as usize)
            && matches!(source.owner, FileOwner::One(_) | FileOwner::Shared)
            && Arc::ptr_eq(&source.bytes, &parent.source.source)
        {
            return Ok(self
                .source_directory(
                    parent.source.id,
                    insertions::SourceSite::Call(origin.call_site),
                )
                .map(Path::to_owned));
        }
        Err(SessionError::Entry(
            "add_build_string call site does not belong to the issuing workspace".into(),
        ))
    }

    pub(crate) fn add_build_string(
        &mut self,
        bytes: Vec<u8>,
        origin: Option<jai_base::SourceOrigin>,
        target: BuildStringTarget,
    ) -> Result<(FileId, FacetKey), SessionError> {
        if origin
            .as_ref()
            .is_some_and(|origin| matches!(&origin.parent, jai_base::SourceOriginParent::Local(_)))
        {
            return Err(SessionError::Entry(
                "build string provenance requires an external source parent".into(),
            ));
        }
        let path = PathBuf::from(format!("<build-string>/{}.jai", self.sources.len()));
        check_source_size(&path, bytes.len())?;
        let (module, scope, directory) = match target {
            BuildStringTarget::Program { directory } => (PROGRAM, None, directory),
            BuildStringTarget::Attachment((parent, file_scope)) => (
                self.files[parent].module,
                file_scope.then_some(self.files[parent].scope),
                self.source(parent).directory().map(Path::to_owned),
            ),
        };
        let file = self.admit_generated_source(&path, bytes.into(), origin, directory);
        let unit = self.admit_file(file, module);
        if let Some(scope) = scope {
            self.files[unit].scope = scope;
        }
        Ok((file, FacetKey::FileIndex(unit)))
    }

    pub(crate) fn bootstrap(
        &mut self,
        module_root_variable: Option<&str>,
    ) -> Result<Vec<FacetKey>, SessionError> {
        let mut demands = Vec::new();
        if let Some(file) = self.resolve_module("Preload")? {
            let preload = self.new_module(true);
            let key = self.module_key(file, None);
            self.module_paths.insert(key, preload);
            let unit = self.admit_file(file, preload);
            let size = RuntimeDefinition::TemporaryStorageSize;
            self.bind(
                unit,
                PRELOAD,
                SymId::intern(size.source_name()),
                TextRange::new(0, 0),
                bootstrap::Binding::Runtime(size),
            );
            // The handler is ordinary Jai source: importing Thread can select
            // its branches before a root #run changes stack_trace. Capture
            // the workspace's starting policy here, without freezing that
            // editable option. LLVM uses its final value for probes and fills.
            let stack_bounds = self.stack_trace && self.target.target() == Target::LinuxX64;
            self.bind(
                unit,
                PRELOAD,
                SymId::intern("__runtime_support_stack_bounds"),
                TextRange::new(0, 0),
                bootstrap::Binding::Constant(
                    if stack_bounds {
                        ConstId::TRUE
                    } else {
                        ConstId::FALSE
                    },
                    TypeId::BOOL,
                    None,
                ),
            );
            demands.push(FacetKey::FileIndex(unit));
        } else if let (Some(variable), Some(root)) = (module_root_variable, self.module_dirs.last())
        {
            let problem: String = match std::fs::metadata(root) {
                Ok(metadata) if metadata.is_dir() => "cannot find required module `Preload`".into(),
                Ok(_) => "not a directory".into(),
                Err(error) => error.to_string(),
            };
            return Err(SessionError::Entry(format!(
                "`{variable}` is set to `{}`: {problem}; unset `{variable}` to use the installed modules",
                root.display()
            )));
        }
        if let Some(runtime) = self.resolve_module("Runtime_Support")? {
            demands.push(self.bootstrap_runtime(runtime));
        }
        Ok(demands)
    }

    pub(super) fn admit_file(&mut self, file: FileId, module: ModuleInstanceId) -> ScopeFileId {
        if let Some(&unit) = self.units.get(&(module, file)) {
            return unit;
        }
        let provenance = match self.modules[module].origin {
            ModuleOrigin::Authored => None,
            ModuleOrigin::Instance(key) => Some(format!("module-instance:{}", key.to_u32())),
            ModuleOrigin::Local(_) => {
                // Only an edge back to an issuing source closes a cycle.
                // Siblings in an outer group have their own storage, whether
                // admitted earlier or later by a conditional load.
                let mut ancestor = module;
                while let ModuleOrigin::Local(issuer) = self.modules[ancestor].origin {
                    if self.files[issuer].file == file {
                        return issuer;
                    }
                    ancestor = self.files[issuer].module;
                }
                Some(format!("local-load:{}", module.to_u32()))
            },
        };
        self.new_file_unit(file, module, provenance.as_deref().unwrap_or("authored"))
    }

    pub(super) fn new_file_unit(
        &mut self,
        file: FileId,
        module: ModuleInstanceId,
        provenance: &str,
    ) -> ScopeFileId {
        let scope = self.new_scope(Some(self.modules[module].private), ScopeKind::File);
        let source = &self.sources[file.0 as usize];
        let instance = UnitInstanceFingerprint::standalone(
            &jai_base::path_to_string(&source.path),
            "jai-clean",
            self.target.name(),
            provenance,
        );
        let unit = self.files.push(FileUnit {
            file,
            module,
            scope,
            instance,
        });
        let owner = &mut self.sources[file.0 as usize].text.owner;
        *owner = match *owner {
            FileOwner::Unassigned => FileOwner::One(instance),
            _ => FileOwner::Shared,
        };
        self.units.insert((module, file), unit);
        let span = TextRange::new(0, 0);
        self.register(
            unit,
            span,
            FacetKey::FileIndex(unit),
            Lane::Coordinator,
            0,
            0,
        );
        unit
    }

    fn host_import_scope(&mut self, unit: ScopeFileId) -> ScopeId {
        let module = self.files[unit].module;
        if let Some(scope) = self.modules[module].host_imports {
            return scope;
        }
        let scope = self.new_scope(None, ScopeKind::Block);
        self.modules[module].host_imports = Some(scope);
        scope
    }

    pub(super) fn host_run_scope(&mut self, unit: ScopeFileId, parent: ScopeId) -> ScopeId {
        let imports = self.host_import_scope(unit);
        self.new_scope(Some(parent), ScopeKind::HostRun(imports))
    }

    pub(super) fn index_file(&mut self, unit: ScopeFileId) -> Vec<FacetKey> {
        let file = self.files[unit].file;
        let outline = self.sources[file.0 as usize].outline_ir().outline();
        let common = self
            .parameter_scopes
            .get(&file)
            .filter(|scope| scope.unit == unit);
        if common.is_some_and(|scope| !scope.common) {
            // Inline formal types own only headers, not another file outline.
            return Vec::new();
        }
        let common = common.is_some();
        // Discover arms in source order, not declaration-first: an earlier
        // arm in a #through chain may contain only directives.
        for (id, row) in outline.branches() {
            if row.common != common {
                continue;
            }
            self.branches
                .entry((unit, row.conditional))
                .or_default()
                .push((row.when, id));
        }
        for (id, row) in outline.declarations() {
            if row.common != common {
                continue;
            }
            let group = self.groups.entry((unit, row.branch)).or_default();
            group.declarations.push(id);
        }
        let mut host_import = false;
        for &root in outline.roots() {
            if root.common != common {
                continue;
            }
            host_import |= root.kind == MandatoryKind::HostImport;
            self.groups
                .entry((unit, root.branch))
                .or_default()
                .roots
                .push(root);
        }
        if host_import {
            // Conditional producers need a destination before their guards
            // settle. Reserving it opens no module and admits no requests.
            self.host_import_scope(unit);
        }
        let mut demands = self.admit_group(unit, None);
        if self.modules[self.files[unit].module].exports == PRELOAD {
            self.seed_target_tags(unit);
        }
        self.settle_parameter_guards(unit, None, &mut demands);
        demands
    }

    pub(super) fn select_branches(
        &mut self,
        unit: ScopeFileId,
        conditional: SyntaxAnchor,
        selected: impl Fn(ConditionalBranch) -> bool,
    ) -> Vec<FacetKey> {
        let mut demands = Vec::new();
        if let Some(branches) = self.branches.remove(&(unit, conditional)) {
            for (when, branch) in branches {
                if selected(when) {
                    demands.extend(self.admit_group(unit, Some(branch)));
                }
            }
        }
        self.settle_parameter_guards(unit, Some(conditional), &mut demands);
        demands
    }

    pub(super) fn visibility_scope(
        &self,
        unit: ScopeFileId,
        visibility: ScopeVisibility,
    ) -> ScopeId {
        let file = self.files[unit];
        match visibility {
            ScopeVisibility::Export => self.modules[file.module].exports,
            ScopeVisibility::Module => self.modules[file.module].private,
            ScopeVisibility::File => file.scope,
        }
    }

    /// Publish an authored or compiler-provided binding into its destination.
    /// A declaration in a peer scope never acknowledges this namespace's promise.
    pub(super) fn declare_source_name(
        &mut self,
        scope: ScopeId,
        name: SymId,
        def: DefId,
    ) -> Result<(), &jai_check::BypassedLookup> {
        self.scopes[scope].declare(name, def)?;
        self.name_published(scope, name);
        Ok(())
    }

    pub(super) fn name_published(&mut self, scope: ScopeId, name: SymId) {
        // A lexical capture or specialization installs bindings during a
        // pure batch. Only source namespaces publish to the coordinator's
        // wake list; a fresh local scope cannot satisfy an earlier reader.
        if matches!(
            self.scopes[scope].kind,
            ScopeKind::File
                | ScopeKind::ModulePrivate(_)
                | ScopeKind::ModuleExport
                | ScopeKind::Preload { .. }
        ) && self.intercept_names.remove(&name)
        {
            self.opened_names.push(WaitTarget::InterceptName(name));
        }
        self.opened_names
            .extend(self.scopes[scope].fulfill_placeholder(name));
    }

    pub(super) fn demand_definition(&self, decl: Decl, demands: &mut Vec<FacetKey>) {
        if let Some(proc) = decl.proc {
            demands.push(self.proc_facet(proc));
        }
        if let Some((nominal, _)) = decl.nominal {
            demands.push(FacetKey::AggregateShape(nominal));
        }
    }

    fn admit_group(&mut self, unit: ScopeFileId, parent: Option<BranchId>) -> Vec<FacetKey> {
        let Some(group) = self.groups.remove(&(unit, parent)) else {
            return Vec::new();
        };
        let mut demands = Vec::new();
        // Only effects that reference declarations need a definition lookup.
        let mut definitions = Map::<SyntaxAnchor, SmallVec<[(u32, DefId); 1]>>::default();
        for root in &group.roots {
            if root.binding != RootBinding::Standalone
                || matches!(root.kind, MandatoryKind::Discard(_))
            {
                definitions.entry(root.syntax).or_default();
            }
        }
        let eager = match self.dead_code_elimination {
            DeadCodeElimination::NONE => true,
            DeadCodeElimination::MODULES_ONLY => self.is_program_file(unit),
            DeadCodeElimination::ALL => false,
        };
        let mut previous = None;
        for authored in group.declarations {
            let row = self
                .source(unit)
                .outline_ir()
                .outline()
                .declaration(authored)
                .expect("outline declaration");
            let (syntax, kind, name, span, visibility) =
                (row.syntax, row.kind, row.name, row.span, row.visibility);
            let published_name = row.published_name();
            let no_reset = kind == DeclKind::Global && row.no_reset;
            let link_always = row.link_always;
            let force_value = no_reset || row.splice == Some(SpliceDemand::Value);
            let force_header = link_always || row.splice == Some(SpliceDemand::Header);
            let def =
                DefId::from_u32(u32::try_from(self.defs.len()).expect("declaration overflow"));
            if let Some(bindings) = definitions.get_mut(&syntax) {
                bindings.push((row.target, def));
            }
            // Outline targets of one declaration are consecutive in source order.
            // They share syntax occurrences even when none owns a file effect.
            let header = match previous {
                Some((anchor, header)) if anchor == syntax => header,
                _ => self.reserve_fragment(unit),
            };
            previous = Some((syntax, header));
            let proc = (kind == DeclKind::Proc).then(|| {
                let body = self.reserve_fragment(unit);
                self.issue_procedure(Procedure {
                    origin: ProcOrigin::Declaration(def),
                    file: unit,
                    span,
                    body,
                })
            });
            let scope = self.visibility_scope(unit, visibility);
            let nominal_kind = match kind {
                DeclKind::Struct => Some(NominalKind::Struct),
                DeclKind::Union => Some(NominalKind::Union),
                DeclKind::Enum => Some(NominalKind::Enum),
                _ => None,
            };
            let nominal = nominal_kind.map(|kind| {
                let file = self.files[unit].file;
                let nominal = self.pool.register_nominal(NominalDecl {
                    kind,
                    name,
                    file,
                    range: span,
                    parent: None,
                    template: None,
                });
                self.nominal_defs.insert(nominal, def);
                let body = self.reserve_fragment(unit);
                self.register(
                    unit,
                    span,
                    FacetKey::Nominal(NominalKey::Decl(def)),
                    Lane::Pure,
                    0,
                    def.to_u32(),
                );
                self.register(
                    unit,
                    span,
                    FacetKey::AggregateShape(nominal),
                    Lane::Pure,
                    2,
                    def.to_u32(),
                );
                if self.compiler_file == Some(file)
                    && COMPILER_MESSAGE_RECORDS.contains(&name.as_str())
                {
                    self.compiler_records.insert(name, nominal);
                }
                if self.modules[self.files[unit].module].exports == PRELOAD {
                    self.descriptors.insert(name, nominal);
                    match name.as_str() {
                        "Any_Struct" => self.abi.any = Some(nominal),
                        "Context" => {
                            self.abi.context = Some(nominal);
                            demands.push(FacetKey::AggregateShape(nominal));
                        },
                        "Type_Info" => self.abi.type_info = Some(nominal),
                        _ => {},
                    }
                }
                (nominal, body)
            });
            self.defs.push(Decl {
                file: unit,
                authored: Some(authored),
                scope: self.files[unit].scope,
                name,
                kind,
                span,
                header,
                proc,
                nominal,
            });
            if let Some(name) = published_name
                && let Err(conflict) = self.declare_source_name(scope, name, def)
            {
                let blame = conflict.span;
                self.diags.push(diagnostic(
                    self.files[unit].file,
                    blame,
                    "SCOPE_MUTATION",
                    format!("admitting {name} would change an earlier lookup"),
                ));
            }
            self.trace.add(Counter::DeclsIndexed, 1);
            self.register(
                unit,
                span,
                FacetKey::Header(HeaderKey::Decl(def)),
                Lane::Pure,
                1,
                def.to_u32(),
            );
            if matches!(kind, DeclKind::Const | DeclKind::Global | DeclKind::Alias) {
                self.register(
                    unit,
                    span,
                    FacetKey::Value(def),
                    Lane::Pure,
                    3,
                    def.to_u32(),
                );
            }
            if let Some(proc) = proc {
                self.register(
                    unit,
                    span,
                    FacetKey::Body(proc, 0),
                    Lane::Pure,
                    4,
                    proc.to_u32(),
                );
            }
            if no_reset {
                self.no_reset_globals.push(def);
            }
            if force_value {
                demands.push(FacetKey::Value(def));
            }
            if eager || force_header {
                demands.push(FacetKey::Header(HeaderKey::Decl(def)));
            }
            if eager {
                self.demand_definition(self.defs[def], &mut demands);
                if kind == DeclKind::Global && !force_value {
                    demands.push(FacetKey::Value(def));
                }
            }
        }
        for root in group.roots {
            let invalid = match root.kind {
                MandatoryKind::InvalidFileStatement(kind) => Some(match kind {
                    FileStatement::RuntimeIf => "use `#if` instead of `if` at file scope",
                    FileStatement::Assignment => "assignment is not allowed at file scope; use `::` for a constant or `:=` for a variable",
                    FileStatement::Call => "cannot call a procedure at file scope; move the call into a procedure or use `#run`",
                    FileStatement::Block => "unexpected block at file scope; use `#run` to execute it at compile time",
                    FileStatement::Other => "expected a declaration or directive at file scope",
                }.into()),
                MandatoryKind::InvalidRunModifier => Some(jai_check::body::invalid_run_modifier(&self.source(unit).bytes, root.span)),
                MandatoryKind::InvalidImport => Some("#import must stand alone or be the entire initializer; bind the module separately before using its members".into()),
                MandatoryKind::InvalidImportBinding => Some("a module alias requires an unannotated constant declaration (`::`)".into()),
                MandatoryKind::InvalidImportArity => Some("a declaration with #import requires one shared initializer or one initializer per name".into()),
                MandatoryKind::ExcessType => Some("more types than declaration targets".into()),
                _ => None,
            };
            if let Some(message) = invalid {
                self.diags.push(diagnostic(
                    self.files[unit].file,
                    root.span,
                    "JAI_CHECK",
                    message,
                ));
                continue;
            }
            if let MandatoryKind::Discard(target) = root.kind {
                // No name or storage. Reuse normal operand checking, including
                // result arity, with the original declaration and ordinal.
                // Discard roots for the same declaration are consecutive in
                // token order. Share lowering with its named siblings too.
                let header = match previous {
                    Some((syntax, header)) if syntax == root.syntax => header,
                    _ => match definitions[&root.syntax].first() {
                        Some(&(_, def)) => self.defs[def].header,
                        None => self.reserve_fragment(unit),
                    },
                };
                previous = Some((root.syntax, header));
                let def = self.defs.push(Decl {
                    file: unit,
                    authored: None,
                    scope: self.files[unit].scope,
                    name: SymId::UNDERSCORE,
                    kind: DeclKind::Const,
                    span: root.span,
                    header,
                    proc: None,
                    nominal: None,
                });
                self.declaration_sources
                    .insert(def, DeclarationBinding::outline(root.syntax, target));
                let key = FacetKey::Header(HeaderKey::Decl(def));
                self.register(unit, root.span, key, Lane::Pure, 1, def.to_u32());
                demands.push(key);
                continue;
            }
            if root.kind == MandatoryKind::Placeholder {
                let file = self.files[unit].file;
                if let Some(name) = self.source(unit).outline_ir().placeholder_name(root) {
                    let scope = self.visibility_scope(unit, root.visibility);
                    if self.scopes[scope].reserve_placeholder(name, (file, root.span)) {
                        self.placeholder_scopes.push(scope);
                    }
                } else {
                    self.diags.push(diagnostic(
                        file,
                        root.span,
                        "PLACEHOLDER",
                        "#placeholder requires exactly one identifier".into(),
                    ));
                }
                continue;
            }
            if root.kind.run_use().is_some() {
                let eval = EvalId::from_u32(
                    u32::try_from(self.evaluations.len()).expect("evaluation overflow"),
                );
                let body = self.reserve_fragment(unit);
                let proc = self.issue_procedure(Procedure {
                    origin: ProcOrigin::Run(eval),
                    file: unit,
                    span: root.span,
                    body,
                });
                let mut scope = self.files[unit].scope;
                if matches!(root.kind, MandatoryKind::HostRun(_)) {
                    scope = self.host_run_scope(unit, scope);
                }
                self.evaluations.push(EvalSite {
                    proc,
                    scope,
                    source: EvalSource::Mandatory(root),
                });
                self.eval_sites.insert((unit, root.span.start), eval);
                self.register(
                    unit,
                    root.span,
                    FacetKey::Body(proc, 0),
                    Lane::Pure,
                    4,
                    proc.to_u32(),
                );
                let key = FacetKey::ComptimeEval(EvalKey::Site(eval));
                self.register(unit, root.span, key, Lane::Coordinator, 5, eval.to_u32());
                demands.push(self.proc_facet(proc));
                demands.push(key);
                continue;
            }
            let bindings = definitions
                .get(&root.syntax)
                .map_or(&[][..], |v| v.as_slice());
            let selected = match root.binding {
                RootBinding::Standalone | RootBinding::Discard => &[][..],
                RootBinding::Group | RootBinding::Shared => bindings,
                RootBinding::Single if bindings.len() <= 1 => bindings,
                RootBinding::Single => {
                    self.diags.push(diagnostic(
                        self.files[unit].file,
                        root.span,
                        "JAI_CHECK",
                        "a named #program_export or #entry_point requires a single binding".into(),
                    ));
                    continue;
                },
                RootBinding::Target(target) => {
                    let Ok(index) = bindings.binary_search_by_key(&target, |&(ordinal, _)| ordinal)
                    else {
                        self.diags.push(diagnostic(
                            self.files[unit].file,
                            root.span,
                            "JAI_CHECK",
                            "import initializer requires a corresponding binding".into(),
                        ));
                        continue;
                    };
                    &bindings[index..=index]
                },
            };
            // One authored directive has one syntax fragment, even when each
            // exported binding waits independently on its own storage.
            let fragment = self.reserve_fragment(unit);
            if selected.is_empty() || root.kind == MandatoryKind::Import {
                // An import evaluates its arguments once, irrespective of how
                // many names receive the resulting module instance.
                let id = self.admit_mutation(unit, root, fragment, None);
                self.bound_imports
                    .extend(selected.iter().map(|&(_, def)| (def, id)));
                demands.push(FacetKey::ScopeMutator(id));
            } else {
                for &(_, def) in selected {
                    let id = self.admit_mutation(unit, root, fragment, Some(def));
                    demands.push(FacetKey::ScopeMutator(id));
                }
            }
        }
        demands
    }

    fn admit_mutation(
        &mut self,
        unit: ScopeFileId,
        root: MandatoryRoot,
        fragment: FragmentId,
        declaration: Option<DefId>,
    ) -> MutatorId {
        let scope = if root.kind == MandatoryKind::HostImport {
            self.host_run_scope(unit, self.files[unit].scope)
        } else {
            self.visibility_scope(unit, root.visibility)
        };
        let id =
            MutatorId::from_u32(u32::try_from(self.mutations.len()).expect("mutator overflow"));
        let assertion = (root.kind == MandatoryKind::Assert).then(|| {
            let proc = self.issue_procedure(Procedure {
                origin: ProcOrigin::Assert(id),
                file: unit,
                span: root.span,
                body: fragment,
            });
            self.register(
                unit,
                root.span,
                FacetKey::Body(proc, 0),
                Lane::Pure,
                4,
                proc.to_u32(),
            );
            proc
        });
        self.mutations.push(Mutation {
            file: unit,
            root,
            scope,
            fragment,
            assertion,
            declaration,
            local_import: None,
        });
        let key = FacetKey::ScopeMutator(id);
        if root.kind == MandatoryKind::ContextContribution {
            self.register_context_producer(unit, id, root.span);
        }
        self.register_impact(id, unit, root);
        self.register(unit, root.span, key, Lane::Coordinator, 5, id.to_u32());
        id
    }
}

impl SourceText {
    pub(crate) fn snippet(path: &Path, text: &str) -> Self {
        Self {
            path: path.into(),
            bytes: text.as_bytes().into(),
            owner: FileOwner::Unassigned,
            basis: SourceBasis::Generated(None),
            origin: None,
        }
    }

    /// Eval's single VM admits only this workspace. Rebind the retained
    /// callback site and any generated parents to the projected argument.
    pub(crate) fn project_callback(
        sources: &[Self],
        diagnostic: &mut jai_base::Diagnostic,
        entry: FileId,
        project: impl Fn(&mut TextRange) + Copy,
    ) {
        for note in &mut diagnostic.notes {
            Self::project_callback(sources, note, entry, project);
        }
        if let Some(site) = diagnostic.location().retained_source() {
            let id = site.source().source.id;
            if id.0 < entry.0 {
                return;
            }
            let mut range = site.range();
            if id == entry {
                project(&mut range);
            }
            let mut snapshot = site.source().clone();
            Arc::make_mut(&mut snapshot).source = sources[id.0 as usize].snapshot(id);
            diagnostic.set_location(jai_base::DiagnosticLocation::Retained(
                jai_base::DiagnosticSourceSpan::new(snapshot, range).expect("projected eval site"),
            ));
        }
    }

    /// #insert snapshots retain their own copy of the parent source. In a
    /// single-workspace eval their parents are always earlier in this table;
    /// repair direct and transitive origins in admission order, not by walking
    /// the chain anew for every descendant.
    pub(crate) fn project_snippet(
        sources: &mut [Self],
        entry: FileId,
        text: &str,
        project: impl Fn(&mut TextRange),
    ) {
        let start = entry.0 as usize;
        sources[start].bytes = text.as_bytes().into();
        let mut entry_snapshot = None;
        for index in start + 1..sources.len() {
            let (parents, rest) = sources.split_at_mut(index);
            let Some(origin) = rest[0].origin.as_mut() else {
                continue;
            };
            let origin = Arc::make_mut(origin);
            let jai_base::SourceOriginParent::External(snapshot) = &mut origin.parent else {
                continue;
            };
            let parent = snapshot.source.id;
            if parent == entry {
                project(&mut origin.call_site);
                *snapshot = Arc::clone(entry_snapshot.get_or_insert_with(|| {
                    Arc::new(SourceOriginSnapshot {
                        owner: snapshot.owner,
                        source: parents[start].snapshot(entry),
                        parents: Vec::new(),
                    })
                }));
            } else if parent.0 > entry.0
                && let Some(source) = parents.get(parent.0 as usize)
            {
                Arc::make_mut(snapshot).source.origin = source.origin.as_deref().cloned();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{Runner, SessionStep};

    const MAIN: EntryRequest = EntryRequest {
        name: SymId::MAIN,
        startup: RuntimeStartupIntent::Hosted,
    };

    #[test]
    fn physical_source_budget_charges_each_identity_once() {
        jai_base::run_on_compiler_stack(|| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules/Basic");
            let first = root.join(BASIC_RESOURCES[0].0);
            let second = root.join(BASIC_RESOURCES[1].0);
            let mut workspace = Workspace::new(
                &first,
                &SessionConfig::default(),
                &crate::BuildOptions::default(),
            )
            .unwrap();
            workspace.remaining_source_bytes =
                BASIC_RESOURCES[0].1.len() + BASIC_RESOURCES[1].1.len() - 1;
            let file = workspace.acquire(&first).unwrap().unwrap();
            assert_eq!(
                workspace
                    .acquire(&root.join("../Basic").join(BASIC_RESOURCES[0].0))
                    .unwrap(),
                Some(file)
            );
            let SessionError::Source { error, .. } = workspace.acquire(&second).unwrap_err() else {
                panic!("expected a source error")
            };
            assert_eq!(error.kind(), io::ErrorKind::FileTooLarge);
            assert!(error.to_string().contains(SOURCE_LIMIT.variable));
            workspace.remaining_source_bytes += 1;
            assert!(workspace.acquire(&second).unwrap().is_some());
            assert_eq!(workspace.remaining_source_bytes, 0);
        });
    }

    #[test]
    fn build_string_requires_the_issuing_snapshot() {
        let path = Path::new("/issuer/main.jai");
        let workspace = || {
            Workspace::new(
                path,
                &SessionConfig::default(),
                &crate::BuildOptions::default(),
            )
            .unwrap()
        };
        let mut issuer = workspace();
        let file = issuer.admit_source(path, (&b"x :: 1;"[..]).into());
        let unit = issuer.admit_file(file, PROGRAM);
        let origin = jai_base::SourceOrigin {
            parent: jai_base::SourceOriginParent::External(Arc::clone(issuer.source_capture(unit))),
            call_site: TextRange::new(0, 0),
            definition_site: None,
            label: "add_build_string".into(),
        };
        assert_eq!(
            issuer.build_string_directory(&origin).unwrap().as_deref(),
            path.parent()
        );
        let mut other = workspace();
        let same_id = other.admit_source(path, (&b"x :: 1;"[..]).into());
        assert_eq!(file, same_id);
        other.admit_file(same_id, PROGRAM);
        assert!(other.build_string_directory(&origin).is_err());
        let mut reporter = workspace();
        reporter.retain_report_source(issuer.source(unit).text.clone());
        assert!(reporter.build_string_directory(&origin).is_err());
    }

    #[test]
    fn grouped_targets_share_syntax_even_when_the_last_is_demanded_first() {
        let path = Path::new("/group.jai");
        let mut world = Workspace::new(
            path,
            &SessionConfig::default(),
            &crate::BuildOptions::default(),
        )
        .unwrap();
        let file = world.admit_source(path, (&b"x, y, z := 1, true, 3;"[..]).into());
        let unit = world.admit_file(file, PROGRAM);
        world.index_file(unit);
        assert_eq!(world.defs.len(), 3);
        let x = DefId::from_u32(0);
        assert!(world.fragments.get(world.defs[x].header.to_u32()).is_none());
        let last = world.declaration_fragment(DefId::from_u32(2)).unwrap();
        assert!(std::ptr::eq(last, world.declaration_fragment(x).unwrap()));
        assert!(std::ptr::eq(
            last,
            world.declaration_fragment(DefId::from_u32(1)).unwrap()
        ));
    }

    #[test]
    fn native_reflection_preflight_checks_qualified_preload_shapes() {
        use std::fmt::Write as _;

        use jai_semantic_model::{
            TYPE_INFO_FLAG_ENUM_NAMES, TYPE_INFO_RECORD_NAMES, TYPE_INFO_STRUCT_MEMBER_RECORD_NAME,
            TYPE_INFO_TAGGED_UNION_BINDING_RECORD_NAME,
        };

        use crate::workspace::native_demands::NativeDemands;

        jai_base::run_on_compiler_stack(|| {
            let path = Path::new("/reflection.jai");
            let mut workspace = Workspace::new(
                path,
                &SessionConfig::default(),
                &crate::BuildOptions::default(),
            )
            .unwrap();
            let records = TYPE_INFO_RECORD_NAMES.into_iter().chain([
                TYPE_INFO_STRUCT_MEMBER_RECORD_NAME,
                TYPE_INFO_TAGGED_UNION_BINDING_RECORD_NAME,
            ]);
            let mut preload = String::new();
            for record in records.clone() {
                let members = match record {
                    "Type_Info_Struct_Member" => "Flags :: enum_flags u32 { CONSTANT :: 1; }",
                    "Type_Info_Procedure" => "Flags :: enum_flags u32 { HAS_NO_CONTEXT :: 8; }",
                    _ => "",
                };
                writeln!(preload, "{record} :: struct {{ {members} }}").unwrap();
            }
            for name in TYPE_INFO_FLAG_ENUM_NAMES {
                writeln!(preload, "{name} :: enum_flags u32 {{ FIRST :: 1; }}").unwrap();
            }
            let preload_file =
                workspace.admit_source(Path::new("/Preload.jai"), preload.into_bytes().into());
            let preload = workspace.new_module(true);
            let preload_unit = workspace.admit_file(preload_file, preload);
            let program = workspace.admit_source(
                path,
                (&br#"#program_export "main" main :: () -> s32 #c_call {
                    reflected := type_info(s32);
                    return 0;
                }"#[..])
                    .into(),
            );
            let program_unit = workspace.admit_file(program, PROGRAM);
            let mut runner = Runner::new(
                workspace,
                [preload_unit, program_unit].map(FacetKey::FileIndex),
                1,
                false,
                false,
                None,
            );
            let mut comptime = Comptime::new(&crate::SessionConfig::default());
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}

            let world = runner.workspace();
            let members = world.descriptor("Type_Info_Struct_Member").unwrap();
            assert_eq!(
                world.preload_descriptor("Type_Info_Struct_Member.Flags"),
                Err(FacetKey::AggregateShape(members)),
            );
            let (_, native) = world
                .native_roots(Some((
                    MAIN,
                    world.program_entry(MAIN.name).unwrap().unwrap(),
                )))
                .unwrap();
            let mut demands = NativeDemands::new(world, &native);
            loop {
                let batch = demands.next_batch(runner.workspace());
                if batch.is_empty() {
                    break;
                }
                for &key in &batch {
                    assert!(runner.demand_unpublished(key));
                }
                while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
                demands.revisit(batch);
            }
            let (world, scheduled) = runner.into_parts();
            assert!(
                scheduled.diagnostics.is_empty(),
                "{:?}",
                scheduled.diagnostics
            );
            assert!(world.diags.is_empty(), "{:?}", world.diags);
            let member_flags = "Type_Info_Struct_Member.Flags";
            let proc_flags = "Type_Info_Procedure.Flags";
            for name in records
                .chain(TYPE_INFO_FLAG_ENUM_NAMES.iter().copied())
                .chain([member_flags, proc_flags])
            {
                let nominal = world
                    .descriptor(name)
                    .unwrap_or_else(|| panic!("missing {name}"));
                assert!(world.aggregate_shape(nominal).is_ok(), "unready {name}");
                assert_eq!(
                    world.abi_type(AbiType::Descriptor(name)),
                    Some(world.pool.nominal(nominal).ty),
                );
            }
            assert_ne!(world.descriptor(member_flags), world.descriptor(proc_flags));
            assert_eq!(world.descriptor("Flags"), None);
            assert_eq!(world.descriptor("Type_Info_Procedure.Other"), None);
        });
    }

    #[test]
    fn body_revision_keeps_both_exact_publications_and_updates_startup_selection() {
        jai_base::run_on_compiler_stack(|| {
            let path = Path::new("/revision.jai");
            let mut workspace = Workspace::new(
                path,
                &SessionConfig::default(),
                &crate::BuildOptions::default(),
            )
            .unwrap();
            let file = workspace.admit_source(
                path,
                (&br#"
#program_export "main" main :: () -> s32 #c_call { return 1; }
replacement :: () -> s32 #c_call { return 2; }
"#[..])
                    .into(),
            );
            let unit = workspace.admit_file(file, PROGRAM);
            let root = FacetKey::FileIndex(unit);
            let mut runner = Runner::new(workspace, [root], 1, false, false, None);
            let mut comptime = Comptime::new(&crate::SessionConfig::default());
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
            let (mut workspace, first) = runner.into_parts();
            assert!(first.diagnostics.is_empty(), "{:?}", first.diagnostics);
            let old = workspace.program_entry(SymId::MAIN).unwrap().unwrap();
            let FacetKey::Body(proc, 0) = old else {
                panic!("initial entry revision");
            };
            let original = LowerFacts::body(&workspace, old).unwrap().body.fragment;
            let source = workspace.source(unit).outline_ir();
            let local = source.outline().lookup(SymId::intern("replacement"))[0];
            let replacement = source.lower_procedure_body(local).unwrap();
            let syntax = replacement.context();
            let replacement = replacement.instantiated(
                jai_ir::FragmentOrigin::BodyRevision {
                    previous: original,
                    site: NodeRef {
                        fragment: original,
                        index: 0,
                    },
                },
                syntax,
            );
            let fragment = workspace.reserve_fragment(unit);
            assert!(
                workspace
                    .fragments
                    .insert(fragment.to_u32(), Box::new(replacement))
                    .is_ok()
            );
            let revision = workspace.install_body_revision(proc, fragment);
            assert_eq!(revision, 1);
            let new = FacetKey::Body(proc, revision);
            assert_eq!(workspace.proc_facet(proc), new);
            assert!(LowerFacts::body(&workspace, new).is_none());
            assert_eq!(
                LowerFacts::body(&workspace, old).unwrap().body.fragment,
                original
            );
            let mut runner = Runner::new(workspace, [new], 1, false, false, None);
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
            let (workspace, second) = runner.into_parts();
            assert!(second.diagnostics.is_empty(), "{:?}", second.diagnostics);
            let first = LowerFacts::body(&workspace, old).unwrap();
            let second = LowerFacts::body(&workspace, new).unwrap();
            assert_eq!((first.body.revision, first.body.fragment), (0, original));
            assert_eq!((second.body.revision, second.body.fragment), (1, fragment));
            let (_, plan) = workspace
                .native_roots(Some((
                    MAIN,
                    workspace.program_entry(MAIN.name).unwrap().unwrap(),
                )))
                .unwrap();
            assert_eq!(plan.entry, Some(new));
            assert_eq!(plan.exports[0].body, new);
        });
    }
}

//! Dynamic-library ownership: loading, identity caching, unloading and symbol lookup.

use std::collections::BTreeMap;
use std::ffi::CString;
use std::mem::ManuallyDrop;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use jai_semantic_model::LinkerLibraryIdentity;
use libloading::Library;

#[cfg(not(any(windows, target_os = "macos")))]
use self::filename::LAST_SONAME_VERSION;
use crate::error::format_loader_error;
use crate::{FfiError, LibraryId, SymbolAddress};

mod filename;
#[cfg(all(test, any(windows, target_os = "macos")))]
mod host_tests;
mod loader;
pub use loader::NativeLoaderAdmission;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum LibraryIdentity {
    External(LinkerLibraryIdentity),
    Bundled(
        jai_module_libraries::ModuleLibraryIdentity,
        jai_module_libraries::ProviderAbi,
    ),
}

#[derive(Debug)]
enum LibraryState {
    Loading {
        reservation: Arc<()>,
    },
    Open(Arc<NativeLibrary>),
    CloseFailed {
        error: Box<loader::Error>,
        image: Option<PathBuf>,
    },
}

#[derive(Debug)]
struct NativeLibrary {
    library: ManuallyDrop<Library>,
    handle: usize,
    input: ManuallyDrop<Option<jai_module_libraries::SelectedProviderArtifact>>,
}

impl NativeLibrary {
    fn open(
        path: &Path,
        input: Option<jai_module_libraries::SelectedProviderArtifact>,
        fp: &crate::NativeEnvironment,
    ) -> Result<Self, loader::Error> {
        let (library, handle) = loader::open(path, fp)?;
        Ok(Self {
            // Passive owner destruction cannot establish native quiescence.
            library: ManuallyDrop::new(library),
            handle,
            input: ManuallyDrop::new(input),
        })
    }

    fn close(self, fp: &crate::NativeEnvironment) -> Result<(), loader::Error> {
        let _input = ManuallyDrop::into_inner(self.input);
        loader::close(ManuallyDrop::into_inner(self.library), fp)
    }
}

#[derive(Debug)]
struct LoadedLibrary {
    identity: String,
    cache_key: LibraryIdentity,
    state: LibraryState,
    input: Option<jai_module_libraries::SelectedProviderArtifact>,
}

impl LoadedLibrary {
    fn unavailable(&self) -> Option<String> {
        match &self.state {
            LibraryState::Loading { .. } => Some("library load is already in progress".into()),
            LibraryState::CloseFailed { error, image } => Some(close_failure_message(
                format_loader_error(error),
                image.as_deref(),
                true,
            )),
            LibraryState::Open(_) => None,
        }
    }
}

#[derive(Debug)]
#[must_use]
pub enum LibraryLoadPreparation {
    Ready(LibraryId),
    Open(PreparedLibraryLoad),
}

/// A reserved load whose native constructors run without a library-store borrow.
#[derive(Debug)]
#[must_use]
pub struct PreparedLibraryLoad {
    id: LibraryId,
    reservation: Arc<()>,
    cache_key: LibraryIdentity,
    identity: String,
    candidates: Vec<PathBuf>,
    input: Option<jai_module_libraries::SelectedProviderArtifact>,
}

impl PreparedLibraryLoad {
    /// Non-reused identity in the reserving store. Not usable for lookup until completion.
    pub fn id(&self) -> LibraryId {
        self.id
    }

    /// Run the reserved load on this thread using the caller's native state.
    ///
    /// The final state is captured even if a native candidate reports failure;
    /// the returned completion retains any successfully opened image.
    pub fn perform(
        self,
        admission: NativeLoaderAdmission,
        fp: &crate::NativeEnvironment,
    ) -> LibraryLoadCompletion {
        let result = (|| {
            let _in_progress =
                loader::Scope::load(&self.cache_key, admission).map_err(|message| {
                    FfiError::Load {
                        identity: self.identity.clone(),
                        message: message.into(),
                    }
                })?;
            let mut message = String::new();
            for candidate in &self.candidates {
                match NativeLibrary::open(candidate, self.input.clone(), fp) {
                    Ok(library) => return Ok(Arc::new(library)),
                    Err(error) if message.is_empty() => message = format_loader_error(&error),
                    Err(error) => {
                        if cfg!(any(windows, target_os = "macos")) {
                            message.push_str(&format!(
                                "; also tried `{}`: {}",
                                candidate.display(),
                                format_loader_error(&error)
                            ));
                        }
                    },
                }
            }
            #[cfg(not(any(windows, target_os = "macos")))]
            if self.candidates.len() > 1
                && let LibraryIdentity::External(LinkerLibraryIdentity::LogicalName(name)) =
                    &self.cache_key
            {
                let prefix = if name.starts_with("lib") {
                    ""
                } else {
                    ", with and without the `lib` prefix"
                };
                message.push_str(&format!(
                    "; also tried `.so` and `.so.0` through `.so.{LAST_SONAME_VERSION}`{prefix}"
                ));
            }
            Err(FfiError::Load {
                identity: self.identity,
                message,
            })
        })();
        LibraryLoadCompletion {
            id: self.id,
            reservation: self.reservation,
            result,
        }
    }
}

/// The raw native outcome remains owned until its reserved store slot accepts it.
#[derive(Debug)]
#[must_use]
pub struct LibraryLoadCompletion {
    id: LibraryId,
    reservation: Arc<()>,
    result: Result<Arc<NativeLibrary>, FfiError>,
}

/// An issued dependent-use claim that keeps one loaded library from closing.
///
/// Parent decision D3: this is new custody in the existing FFI library owner.
/// Prepared lookups and loaded symbols retain claims; loading and a raw
/// `SymbolAddress` alone do not.
#[derive(Clone, Debug)]
pub struct LibraryLease {
    owner: Arc<NativeLibrary>,
}

impl LibraryLease {
    pub(crate) fn same_library(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owner, &other.owner)
    }
}

/// A resolved symbol coupled to the library that owns its code.
#[derive(Clone, Debug)]
pub struct LoadedSymbol {
    address: SymbolAddress,
    lease: LibraryLease,
}

impl LoadedSymbol {
    pub fn address(&self) -> SymbolAddress {
        self.address
    }

    /// True only for the same address resolved under the same retained library.
    pub fn same_binding(&self, other: &Self) -> bool {
        self.address == other.address && self.lease.same_library(&other.lease)
    }

    pub fn lease(&self) -> LibraryLease {
        self.lease.clone()
    }
}

/// A symbol lookup retaining its native image without borrowing the library store.
#[derive(Debug)]
#[must_use]
pub struct PreparedSymbolLookup {
    identity: String,
    name: CString,
    lease: LibraryLease,
}

impl PreparedSymbolLookup {
    /// Resolve this symbol on the entering thread using the caller's native state.
    ///
    /// Resolver effects are captured before the result or error is returned.
    pub fn perform(
        self,
        admission: NativeLoaderAdmission,
        fp: &crate::NativeEnvironment,
    ) -> Result<LoadedSymbol, FfiError> {
        let scope =
            loader::Scope::symbol(&self.lease, &self.name, admission).map_err(|message| {
                FfiError::Symbol {
                    identity: self.identity.clone(),
                    symbol: self.name.to_string_lossy().into_owned(),
                    message: message.into(),
                }
            })?;
        #[cfg(unix)]
        // Compiler lookup owns and clears this thread's loader error state.
        // SAFETY: dlerror reads and clears the current pthread's loader error.
        let _previous_error = unsafe { libc::dlerror() };
        let address = loader::symbol(&self.lease, &self.name, fp)
            .map(|symbol| symbol as usize as u64)
            .map_err(|error| FfiError::Symbol {
                identity: self.identity.clone(),
                symbol: self.name.to_string_lossy().into_owned(),
                message: format_loader_error(&error),
            });
        #[cfg(unix)]
        // SAFETY: clear this completed lookup's error before returning to native code.
        let _lookup_error = unsafe { libc::dlerror() };
        let address = address?;
        let address = SymbolAddress::from_raw(address).ok_or_else(|| FfiError::Symbol {
            identity: self.identity,
            symbol: self.name.to_string_lossy().into_owned(),
            message: "symbol address is null".into(),
        })?;
        drop(scope);
        Ok(LoadedSymbol {
            address,
            lease: self.lease,
        })
    }
}

#[derive(Debug)]
pub struct LibraryStore {
    libraries: Vec<Option<LoadedLibrary>>,
    identities: BTreeMap<LibraryIdentity, LibraryId>,
    provider_inputs: Arc<jai_module_libraries::ProviderInputs>,
}

impl LibraryStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Construct a store whose bundled-host loads use this immutable provider input.
    pub fn with_provider_inputs(
        provider_inputs: Arc<jai_module_libraries::ProviderInputs>,
    ) -> Self {
        Self {
            libraries: Vec::new(),
            identities: BTreeMap::new(),
            provider_inputs,
        }
    }

    /// Load a source-admitted library request without reclassifying its path.
    pub fn load_request(
        &mut self,
        request: &jai_semantic_model::ResolvedLibraryRequest,
    ) -> Result<LibraryId, FfiError> {
        match self.prepare_load(request)? {
            LibraryLoadPreparation::Ready(id) => Ok(id),
            LibraryLoadPreparation::Open(load) => self
                .complete_load(load.perform(
                    NativeLoaderAdmission::Ordinary,
                    &crate::NativeEnvironment::ordinary(),
                ))
                .expect("a synchronous load completes into its own reserved store"),
        }
    }

    pub fn prepare_load(
        &mut self,
        request: &jai_semantic_model::ResolvedLibraryRequest,
    ) -> Result<LibraryLoadPreparation, FfiError> {
        match request {
            jai_semantic_model::ResolvedLibraryRequest::Bundled(provider) => {
                let abi =
                    jai_module_libraries::ProviderAbi::current_process().map_err(|error| {
                        FfiError::Load {
                            identity: provider.module_name().to_owned(),
                            message: error.to_string(),
                        }
                    })?;
                let key = LibraryIdentity::Bundled(*provider, abi);
                // A bundled key supplies no new filename spelling. The cached
                // entry retains the selection validated before its first load.
                if let Some(id) = self.identities.get(&key).copied() {
                    return self.cached_load(id);
                }
                let selected = self
                    .provider_inputs
                    .select(*provider, jai_module_libraries::ProviderUse::HostLoad)
                    .map_err(|error| FfiError::Load {
                        identity: provider.module_name().to_owned(),
                        message: error.to_string(),
                    })?;
                let identity = format!("{} ({})", provider.module_name(), abi.canonical_name());
                filename::validate_literal(selected.path())?;
                Ok(self.prepare_selected(
                    key,
                    identity,
                    vec![selected.path().to_owned()],
                    Some(selected),
                ))
            },
            jai_semantic_model::ResolvedLibraryRequest::External(identity) => {
                self.prepare_external(identity)
            },
        }
    }

    /// Load compiler-selected literal filename candidates. Logical names use
    /// host naming conventions. Source paths are not searched as system names.
    /// Application loader expressions use ordinary foreign calls, not this
    /// compiler-library boundary.
    fn prepare_external(
        &mut self,
        request: &LinkerLibraryIdentity,
    ) -> Result<LibraryLoadPreparation, FfiError> {
        if matches!(request, LinkerLibraryIdentity::Path(path) | LinkerLibraryIdentity::PreferArchive(path) | LinkerLibraryIdentity::ImportLibrary(path) if path.as_os_str().is_empty())
            || matches!(
                request,
                LinkerLibraryIdentity::LogicalName(name)
                    | LinkerLibraryIdentity::SystemFilename(name)
                    if name.is_empty()
            )
        {
            return Err(FfiError::InvalidLibraryPath(PathBuf::from(
                request.to_string(),
            )));
        }
        let candidates = filename::candidates(request)?;
        // The canonical key is not the load operand. Check the actual spelling
        // even when a symlink would lead to an already-cached ordinary filename.
        for candidate in &candidates {
            filename::validate_literal(candidate)?;
        }
        let selected = match request {
            LinkerLibraryIdentity::Path(_)
            | LinkerLibraryIdentity::PreferArchive(_)
            | LinkerLibraryIdentity::ImportLibrary(_) => {
                let path = &candidates[0];
                // A dyld cache entry may have no filesystem representation.
                LinkerLibraryIdentity::Path(path.canonicalize().unwrap_or_else(|_| path.clone()))
            },
            _ => request.clone(),
        };
        let identity = request_identity(&selected);
        let key = LibraryIdentity::External(selected);
        if let Some(id) = self.identities.get(&key).copied() {
            return self.cached_load(id);
        }
        Ok(self.prepare_selected(key, identity, candidates, None))
    }

    fn cached_load(&self, id: LibraryId) -> Result<LibraryLoadPreparation, FfiError> {
        let library = self.libraries[id.0 as usize]
            .as_ref()
            .expect("a cached identity retains its reserved library slot");
        if matches!(library.state, LibraryState::Loading { .. }) {
            return Err(FfiError::LoadInProgress {
                identity: library.identity.clone(),
                id,
            });
        }
        match library.unavailable() {
            Some(message) => Err(FfiError::Load {
                identity: library.identity.clone(),
                message,
            }),
            None => Ok(LibraryLoadPreparation::Ready(id)),
        }
    }

    fn prepare_selected(
        &mut self,
        cache_key: LibraryIdentity,
        identity: String,
        candidates: Vec<PathBuf>,
        input: Option<jai_module_libraries::SelectedProviderArtifact>,
    ) -> LibraryLoadPreparation {
        let id = LibraryId(self.libraries.len() as u32);
        let reservation = Arc::new(());
        self.libraries.push(Some(LoadedLibrary {
            identity: identity.clone(),
            cache_key: cache_key.clone(),
            state: LibraryState::Loading {
                reservation: Arc::clone(&reservation),
            },
            input: input.clone(),
        }));
        self.identities.insert(cache_key.clone(), id);
        LibraryLoadPreparation::Open(PreparedLibraryLoad {
            id,
            reservation,
            cache_key,
            identity,
            candidates,
            input,
        })
    }

    /// Owner refusal returns the entire completion, including a successful native handle.
    pub fn complete_load(
        &mut self,
        completion: LibraryLoadCompletion,
    ) -> Result<Result<LibraryId, FfiError>, Box<LibraryLoadCompletion>> {
        let Some(Some(library)) = self.libraries.get_mut(completion.id.0 as usize) else {
            return Err(Box::new(completion));
        };
        if !matches!(&library.state, LibraryState::Loading { reservation, .. }
            if Arc::ptr_eq(reservation, &completion.reservation))
        {
            return Err(Box::new(completion));
        }
        match completion.result {
            Ok(native) => {
                library.state = LibraryState::Open(native);
                Ok(Ok(completion.id))
            },
            Err(error) => {
                self.identities.remove(&library.cache_key);
                self.libraries[completion.id.0 as usize] = None;
                Ok(Err(error))
            },
        }
    }

    pub fn cancel_load(
        &mut self,
        load: PreparedLibraryLoad,
    ) -> Result<(), Box<PreparedLibraryLoad>> {
        let Some(Some(library)) = self.libraries.get(load.id.0 as usize) else {
            return Err(Box::new(load));
        };
        if !matches!(&library.state, LibraryState::Loading { reservation, .. }
            if Arc::ptr_eq(reservation, &load.reservation))
        {
            return Err(Box::new(load));
        }
        self.identities.remove(&library.cache_key);
        self.libraries[load.id.0 as usize] = None;
        Ok(())
    }

    pub fn identity(&self, id: LibraryId) -> Option<&str> {
        self.libraries
            .get(id.0 as usize)
            .and_then(|library| library.as_ref())
            .map(|library| library.identity.as_str())
    }

    /// Unload one library without reusing its slot. Callers keep generation
    /// checked capabilities above this store, so an old capability can never
    /// address a later load that happens to occupy the same vector position.
    pub fn unload(&mut self, id: LibraryId) -> Result<(), FfiError> {
        self.unload_using(id, |library| {
            library.close(&crate::NativeEnvironment::ordinary())
        })
    }

    /// Explicitly close every open library. The first pending dependent use or
    /// loader failure is returned; libraries already closed stay closed.
    pub fn close_all(&mut self) -> Result<(), FfiError> {
        for index in 0..self.libraries.len() {
            let id = LibraryId(index as u32);
            if self.libraries[index].is_some() {
                self.unload(id)?;
            }
        }
        Ok(())
    }

    fn unload_using(
        &mut self,
        id: LibraryId,
        close: impl FnOnce(NativeLibrary) -> Result<(), loader::Error>,
    ) -> Result<(), FfiError> {
        let index = id.0 as usize;
        let library = {
            let Some(slot) = self.libraries.get_mut(index) else {
                return Err(FfiError::Load {
                    identity: "<invalid>".into(),
                    message: "library handle is invalid".into(),
                });
            };
            let Some(library) = slot.as_ref() else {
                return Err(FfiError::Load {
                    identity: "<invalid>".into(),
                    message: "library handle is already unloaded".into(),
                });
            };
            if matches!(&library.state, LibraryState::Loading { .. }) {
                return Err(FfiError::Load {
                    identity: library.identity.clone(),
                    message: library
                        .unavailable()
                        .expect("a loading library is unavailable"),
                });
            }
            let use_count = match &library.state {
                LibraryState::Open(native) => Arc::strong_count(native) - 1,
                LibraryState::Loading { .. } | LibraryState::CloseFailed { .. } => 0,
            };
            if use_count != 0 {
                return Err(FfiError::LibraryInUse {
                    identity: library.identity.clone(),
                    active_uses: use_count,
                });
            }
            slot.take().expect("the library slot was checked above")
        };
        let LoadedLibrary {
            identity,
            cache_key,
            state,
            input,
        } = library;
        match state {
            LibraryState::Loading { .. } => {
                unreachable!("a pending load cannot pass explicit-close admission")
            },
            LibraryState::Open(library) => {
                let image = input.as_ref().map(|selected| selected.path().to_owned());
                match close(
                    Arc::try_unwrap(library)
                        .expect("each shared native image retains a dependent-use claim"),
                ) {
                    Ok(()) => {
                        self.identities.remove(&cache_key);
                        drop(input);
                        Ok(())
                    },
                    Err(error) => {
                        if let Some(selected) = &input {
                            selected.preserve_image();
                        }
                        let message = close_failure_message(
                            format_loader_error(&error),
                            image.as_deref(),
                            false,
                        );
                        self.libraries[index] = Some(LoadedLibrary {
                            identity: identity.clone(),
                            cache_key,
                            state: LibraryState::CloseFailed {
                                error: Box::new(error),
                                image,
                            },
                            input,
                        });
                        Err(FfiError::Load { identity, message })
                    },
                }
            },
            LibraryState::CloseFailed { error, image } => {
                let message =
                    close_failure_message(format_loader_error(&error), image.as_deref(), true);
                self.libraries[index] = Some(LoadedLibrary {
                    identity: identity.clone(),
                    cache_key,
                    state: LibraryState::CloseFailed { error, image },
                    input,
                });
                Err(FfiError::Load { identity, message })
            },
        }
    }

    pub fn symbol(&self, id: LibraryId, name: &str) -> Result<LoadedSymbol, FfiError> {
        self.prepare_symbol(id, name)?.perform(
            NativeLoaderAdmission::Ordinary,
            &crate::NativeEnvironment::ordinary(),
        )
    }

    pub fn prepare_symbol(
        &self,
        id: LibraryId,
        name: &str,
    ) -> Result<PreparedSymbolLookup, FfiError> {
        if name.is_empty() {
            return Err(FfiError::Symbol {
                identity: self.identity(id).unwrap_or("<invalid>").to_owned(),
                symbol: name.to_owned(),
                message: "symbol name is empty".into(),
            });
        }
        let symbol_name = CString::new(name).map_err(|_| FfiError::Symbol {
            identity: self.identity(id).unwrap_or("<invalid>").to_owned(),
            symbol: name.into(),
            message: "symbol name contains an interior NUL byte".into(),
        })?;
        let library = self
            .libraries
            .get(id.0 as usize)
            .and_then(|library| library.as_ref())
            .ok_or_else(|| FfiError::Symbol {
                identity: "<invalid>".into(),
                symbol: name.into(),
                message: "library handle is invalid or unloaded".into(),
            })?;
        let LibraryState::Open(native) = &library.state else {
            return Err(FfiError::Symbol {
                identity: library.identity.clone(),
                symbol: name.into(),
                message: library
                    .unavailable()
                    .expect("a non-open library is unavailable"),
            });
        };
        Ok(PreparedSymbolLookup {
            identity: library.identity.clone(),
            name: symbol_name,
            lease: LibraryLease {
                owner: Arc::clone(native),
            },
        })
    }
}

fn close_failure_message(
    message: String,
    image_path: Option<&Path>,
    previously_failed: bool,
) -> String {
    let message = if previously_failed {
        format!("library close previously failed: {message}")
    } else {
        message
    };
    match image_path {
        Some(path) => format!("{message}; provider image retained at {}", path.display()),
        None => message,
    }
}

impl Default for LibraryStore {
    fn default() -> Self {
        Self::with_provider_inputs(jai_module_libraries::ProviderInputs::external_only())
    }
}

impl Drop for LibraryStore {
    fn drop(&mut self) {
        for slot in &mut self.libraries {
            if let Some(library) = slot.take()
                && matches!(&library.state, LibraryState::Open(_))
            {
                // Parent decision D1: a passive owner drop cannot establish
                // native quiescence. Only explicit `unload` may close a handle.
                // Retain the handle and provider image rather than running a
                // destructor while callback routes or native users may remain.
                std::mem::forget(library);
            }
        }
    }
}

fn request_identity(request: &LinkerLibraryIdentity) -> String {
    match request {
        LinkerLibraryIdentity::LogicalName(name) | LinkerLibraryIdentity::SystemFilename(name) => {
            name.clone()
        },
        LinkerLibraryIdentity::Path(path)
        | LinkerLibraryIdentity::PreferArchive(path)
        | LinkerLibraryIdentity::ImportLibrary(path) => jai_base::path_to_string(path),
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests {
    use super::*;

    #[cfg(windows)]
    const LIBC: &str = "ucrtbase.dll";
    #[cfg(target_os = "macos")]
    const LIBC: &str = "libSystem.B.dylib";
    #[cfg(not(any(windows, target_os = "macos")))]
    const LIBC: &str = "libc.so.6";

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn private_stb_receipt(root: &Path) -> PathBuf {
        use jai_module_libraries::{BuildReceipt, ModuleLibraryIdentity, ProviderAbi};

        let producer_receipt = PathBuf::from(jai_native_providers::BUILD_RECEIPT_PATH);
        let mut receipt: BuildReceipt =
            serde_json::from_slice(&std::fs::read(&producer_receipt).unwrap()).unwrap();
        let host = ProviderAbi::current_process().unwrap();
        let mut provider = receipt
            .providers
            .drain(..)
            .find(|provider| {
                provider.provider == ModuleLibraryIdentity::StbImage && provider.abi == host
            })
            .unwrap();
        let mut old_root = PathBuf::new();
        for component in provider.configuration.relative_path.components().take(2) {
            old_root.push(component.as_os_str());
        }
        let receipt_root = root.join("private-receipt");
        std::fs::create_dir(&receipt_root).unwrap();
        let candidate = receipt_root.join(".candidate");
        std::fs::create_dir(&candidate).unwrap();
        let mut identities = vec![provider.configuration.clone()];
        identities.extend(provider.headers.files.iter().cloned());
        identities.extend(
            provider
                .artifacts
                .iter()
                .map(|artifact| artifact.file.clone()),
        );
        identities.extend(provider.notices.iter().cloned());
        for identity in &identities {
            let source = producer_receipt
                .parent()
                .unwrap()
                .join(&identity.relative_path);
            let relative = identity.relative_path.strip_prefix(&old_root).unwrap();
            let destination = candidate.join(relative);
            std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
            std::fs::copy(source, destination).unwrap();
        }
        let payload_id = jai_module_libraries::payload_identity(&candidate).unwrap();
        let payload_name = payload_id
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let new_root = PathBuf::from("payload").join(payload_name);
        let published = receipt_root.join(&new_root);
        std::fs::create_dir_all(published.parent().unwrap()).unwrap();
        std::fs::rename(candidate, published).unwrap();
        let prefix = |identity: &mut jai_module_libraries::FileIdentity| {
            identity.relative_path =
                new_root.join(identity.relative_path.strip_prefix(&old_root).unwrap());
        };
        prefix(&mut provider.configuration);
        provider.headers.include_root = new_root.join(
            provider
                .headers
                .include_root
                .strip_prefix(&old_root)
                .unwrap(),
        );
        for header in &mut provider.headers.files {
            prefix(header);
        }
        for artifact in &mut provider.artifacts {
            prefix(&mut artifact.file);
        }
        for notice in &mut provider.notices {
            prefix(notice);
        }
        let receipt_path = receipt_root.join("native-providers.json");
        std::fs::write(
            &receipt_path,
            serde_json::to_vec(&BuildReceipt {
                document_kind: jai_module_libraries::ProviderDocumentKind::BuildReceipt,
                schema_version: jai_module_libraries::PROVIDER_SCHEMA_VERSION,
                cargo_host: receipt.cargo_host,
                cargo_target: receipt.cargo_target,
                providers: vec![provider],
            })
            .unwrap(),
        )
        .unwrap();
        receipt_path
    }

    #[test]
    fn caches_a_host_library_and_resolves_a_symbol() {
        let mut store = LibraryStore::new();
        let first = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(LIBC.into()),
            ))
            .expect("libc must be available on the test host");
        let second = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(LIBC.into()),
            ))
            .unwrap();
        assert_eq!(first, second);
        assert_eq!(store.identity(first), Some(LIBC));
        assert_ne!(store.symbol(first, "abs").unwrap().address().as_u64(), 0);
        store.unload(first).unwrap();
    }

    #[test]
    fn prepared_load_reserves_its_identity_and_only_its_owner_can_cancel() {
        let request = jai_semantic_model::ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::SystemFilename(LIBC.into()),
        );
        let mut store = LibraryStore::new();
        let LibraryLoadPreparation::Open(load) = store.prepare_load(&request).unwrap() else {
            panic!("first use prepares a native load");
        };
        let id = load.id;
        let error = store.prepare_load(&request).unwrap_err();
        assert!(error.to_string().contains("in progress"), "{error}");
        assert!(store.prepare_symbol(id, "abs").is_err());
        assert!(store.unload(id).is_err());
        let mut other = LibraryStore::new();
        let load = other
            .cancel_load(load)
            .expect_err("another store cannot cancel this reservation");
        store.cancel_load(*load).unwrap();
        assert_eq!(store.identity(id), None);
        let loaded = store.load_request(&request).unwrap();
        assert_ne!(loaded, id, "a cancelled reservation is never reused");
        store.unload(loaded).unwrap();
    }

    #[test]
    fn load_completion_refusal_retains_the_native_result_and_lookup_custody() {
        let request = jai_semantic_model::ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::SystemFilename(LIBC.into()),
        );
        let mut store = LibraryStore::new();
        let mut other = LibraryStore::new();
        let LibraryLoadPreparation::Open(load) = store.prepare_load(&request).unwrap() else {
            panic!("first use prepares a native load");
        };
        let LibraryLoadPreparation::Open(other_load) = other.prepare_load(&request).unwrap() else {
            panic!("another store has its own exact reservation");
        };
        let id = load.id;
        assert_eq!(
            other_load.id, id,
            "slot equality does not recover ownership"
        );
        let completion = load.perform(
            NativeLoaderAdmission::Ordinary,
            &crate::NativeEnvironment::ordinary(),
        );
        let completion = other
            .complete_load(completion)
            .expect_err("another reservation cannot consume the returned native image");
        let loaded = store.complete_load(*completion).unwrap().unwrap();
        assert_eq!(loaded, id);
        other.cancel_load(other_load).unwrap();

        let lookup = store.prepare_symbol(loaded, "abs").unwrap();
        assert!(matches!(
            store.unload(loaded),
            Err(FfiError::LibraryInUse { active_uses: 1, .. })
        ));
        let symbol = std::thread::spawn(move || {
            lookup
                .perform(
                    NativeLoaderAdmission::Ordinary,
                    &crate::NativeEnvironment::ordinary(),
                )
                .unwrap()
        })
        .join()
        .expect("a detached lookup runs on its entering pthread");
        let mut types = crate::test_support::Types::new();
        let s32 = types.primitive(jai_semantic_model::PrimitiveType::S32);
        // SAFETY: libc abs accepts and returns one C int.
        let result = unsafe {
            crate::call(
                &types.signature(&[s32], Some(s32), None),
                symbol.address(),
                &[(-37i32).into()],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        assert_eq!(crate::test_support::scalar::<i32>(result), 37);
        assert!(matches!(
            store.unload(loaded),
            Err(FfiError::LibraryInUse { active_uses: 1, .. })
        ));
        drop(symbol);
        store.unload(loaded).unwrap();
    }

    #[test]
    fn logical_libc_uses_the_compilers_thread_local_errno_slot() {
        #[cfg(windows)]
        let accessor = "_errno";
        #[cfg(target_os = "macos")]
        let accessor = "__error";
        #[cfg(not(any(windows, target_os = "macos")))]
        let accessor = "__errno_location";
        let mut store = LibraryStore::new();
        let libc = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::LogicalName("libc".into()),
            ))
            .unwrap();
        let symbol = store.symbol(libc, accessor).unwrap();
        let mut types = crate::test_support::Types::new();
        let pointer = types.pointer();
        // SAFETY: the C runtime accessor takes no arguments and returns int *.
        let result = unsafe {
            crate::call(
                &types.signature(&[], Some(pointer), None),
                symbol.address(),
                &[],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        let crate::FfiValue::Scalar(slot) = result else {
            panic!("expected a pointer")
        };
        assert_eq!(
            slot.address(),
            Some(crate::errno::errno_location().as_ptr() as u64)
        );
        drop(symbol);
        store.unload(libc).unwrap();
    }

    #[test]
    fn logical_name_cache_keeps_the_requested_identity() {
        let mut store = LibraryStore::new();
        let logical = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::LogicalName("libc".into()),
            ))
            .expect("the logical libc name must resolve on the test host");
        let exact = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(LIBC.into()),
            ))
            .expect("the exact libc filename must load on the test host");
        assert_ne!(logical, exact);
        assert_eq!(store.identity(logical), Some("libc"));
        assert_eq!(store.identity(exact), Some(LIBC));
        store.close_all().unwrap();
        assert_eq!(store.identity(logical), None);
        assert_eq!(store.identity(exact), None);
    }

    #[test]
    fn unloading_a_library_invalidates_its_store_slot_without_reuse() {
        let mut store = LibraryStore::new();
        let request = jai_semantic_model::ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::SystemFilename(LIBC.into()),
        );
        let first = store.load_request(&request).unwrap();
        store.unload(first).unwrap();
        assert_eq!(store.identity(first), None);
        assert!(matches!(
            store.symbol(first, "abs"),
            Err(FfiError::Symbol { .. })
        ));
        let second = store.load_request(&request).unwrap();
        assert_ne!(second, first);
        store.unload(second).unwrap();
    }

    #[test]
    fn loaded_symbols_refuse_close_until_the_last_use_is_released() {
        let mut store = LibraryStore::new();
        let library = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(LIBC.into()),
            ))
            .unwrap();
        let symbol = store.symbol(library, "abs").unwrap();
        assert!(matches!(
            store.unload(library),
            Err(FfiError::LibraryInUse { active_uses: 1, .. })
        ));
        drop(symbol);
        store.unload(library).unwrap();
    }

    #[test]
    fn failed_close_preserves_the_failed_state_and_rejects_future_uses() {
        let mut store = LibraryStore::new();
        let library = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(LIBC.into()),
            ))
            .unwrap();
        let error = store
            .unload_using(library, |_native| {
                Err(libloading::Error::DlCloseUnknown.into())
            })
            .expect_err("the injected loader failure must be reported");
        assert!(error.to_string().contains("dlclose failed"));
        assert!(matches!(
            store.symbol(library, "abs"),
            Err(FfiError::Symbol { .. })
        ));
        let repeated = store
            .unload(library)
            .expect_err("a failed close is not silently retried");
        assert!(repeated.to_string().contains("previously failed"));
    }

    #[test]
    fn reports_invalid_and_missing_symbols_without_panicking() {
        let mut store = LibraryStore::new();
        assert!(matches!(
            store.load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(String::new())
            )),
            Err(FfiError::InvalidLibraryPath(_))
        ));
        let library = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(LIBC.into()),
            ))
            .unwrap();
        let error = store
            .symbol(library, "jai_ffi_missing_symbol_task533")
            .expect_err("the unique test symbol must not exist in libc");
        let message = error.to_string();
        assert!(message.contains(LIBC), "{message}");
        assert!(
            message.contains("jai_ffi_missing_symbol_task533"),
            "{message}"
        );
        #[cfg(target_os = "linux")]
        assert!(message.contains("undefined symbol"), "{message}");
        #[cfg(windows)]
        assert!(
            message.contains("GetProcAddress failed") && message.contains("os error 127"),
            "{message}"
        );
        #[cfg(target_os = "macos")]
        assert!(
            message.contains("dlsym failed") && message.contains("not found"),
            "{message}"
        );
        store.unload(library).unwrap();
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn missing_logical_library_summarizes_soname_versions() {
        let mut store = LibraryStore::new();
        let name = "libmissing_for_compile_time_test";
        let error = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::LogicalName(name.into()),
            ))
            .unwrap_err()
            .to_string();
        assert!(
            error.matches(name).count() <= 2 && error.contains("`.so.0` through `.so.9`"),
            "{error}"
        );
    }

    #[test]
    fn missing_library_errors_retain_the_loader_reason() {
        let mut store = LibraryStore::new();
        let name = format!(
            "libjai_ffi_task533_missing_{}.{}",
            std::process::id(),
            std::env::consts::DLL_EXTENSION
        );
        let error = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::SystemFilename(name.clone()),
            ))
            .expect_err("the test library must not exist");
        let message = error.to_string();

        assert!(message.contains(&name), "{message}");
        #[cfg(windows)]
        assert!(
            message.contains("LoadLibraryExW failed") && message.contains("os error 126"),
            "{message}"
        );
        #[cfg(target_os = "macos")]
        assert!(
            message.contains("dlopen failed") && message.contains("/usr/lib/"),
            "{message}"
        );
        #[cfg(target_os = "linux")]
        assert!(
            message.contains("cannot open shared object file"),
            "{message}"
        );
    }

    #[test]
    fn repeated_close_failure_diagnostics_retain_the_provider_image_path() {
        let path = Path::new("/private/provider/libstb_image.so");
        assert_eq!(
            close_failure_message("dlclose failed".into(), Some(path), true),
            "library close previously failed: dlclose failed; provider image retained at /private/provider/libstb_image.so"
        );
        assert_eq!(
            close_failure_message("dlclose failed".into(), None, true),
            "library close previously failed: dlclose failed"
        );
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn bundled_host_load_uses_the_admitted_image_after_source_deletion() {
        let root = jai_test_support::TestRoot::new("ffi-provider-image-retained");
        let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../modules")
            .canonicalize()
            .unwrap();
        let receipt_path = private_stb_receipt(root.path());
        let catalog = Arc::new(
            jai_module_libraries::ProviderCatalog::development(
                &modules_root,
                std::slice::from_ref(&receipt_path),
                root.path(),
            )
            .unwrap(),
        );
        let provider = jai_module_libraries::ModuleLibraryIdentity::StbImage;
        let selected = catalog
            .select(provider, jai_module_libraries::ProviderUse::HostLoad)
            .unwrap();
        assert_eq!(
            selected.kind(),
            jai_module_libraries::ArtifactKind::SharedObject
        );
        let source = receipt_path
            .parent()
            .unwrap()
            .join(&selected.build().artifacts[1].file.relative_path);
        let image = selected.path().to_owned();
        assert_ne!(source, image);
        std::fs::write(&source, b"replacement at the original DSO path").unwrap();
        std::fs::remove_file(source).unwrap();
        std::fs::remove_file(&receipt_path).unwrap();
        assert!(image.is_file());

        let inputs = jai_module_libraries::ProviderInputs::supplied(catalog);
        let mut store = LibraryStore::with_provider_inputs(inputs);
        let request = jai_semantic_model::ResolvedLibraryRequest::Bundled(provider);
        let library = store.load_request(&request).unwrap();
        let mut types = jai_semantic_model::TypeInterner::new();
        let byte = types.intern(jai_semantic_model::Type::Primitive(
            jai_semantic_model::PrimitiveType::U8,
        ));
        let s32 = types.intern(jai_semantic_model::Type::Primitive(
            jai_semantic_model::PrimitiveType::S32,
        ));
        let pointer = types.intern(jai_semantic_model::Type::Pointer {
            pointee: byte,
            typed: true,
        });
        let aggregates = jai_semantic_model::AggregateStore::new();
        let signature = crate::NativeSignature::prepare(
            &types,
            &aggregates,
            &jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST),
            "stbi_is_hdr_from_memory",
            &crate::NativeSignatureKey {
                calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
                has_context: false,
                arguments: vec![pointer, s32],
                result: Some(s32),
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .unwrap();
        let buffer = [0u8; 16];
        // SAFETY: the selected STB symbol has the prepared signature, and
        // buffer remains live and readable for the supplied byte count.
        let result = unsafe {
            crate::call(
                &signature,
                store.symbol(library, "stbi_is_hdr_from_memory").unwrap(),
                &[
                    crate::FfiArgument::Scalar(crate::ScalarValue::pointer(
                        buffer.as_ptr() as usize as u64,
                    )),
                    crate::FfiArgument::from(buffer.len() as i32),
                ],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        let crate::FfiValue::Scalar(result) = result else {
            panic!("STB provider returned a non-scalar result");
        };
        assert_eq!(result.get::<i32>(), Some(0));
        store.unload(library).unwrap();
    }
}

//! Resolve bundled native libraries from an installed manifest or source build.

use super::installation::InstalledBindingGenerator;
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AdmittedProvider {
    pub(super) record: InstalledProvider,
    pub(super) configuration: ProviderConfiguration,
}

#[derive(Debug)]
/// Validated immutable provider records retained by every selection.
pub struct ProviderCatalog {
    pub(super) module_root: PathBuf,
    pub(super) generator: Option<InstalledBindingGenerator>,
    pub(super) entries: BTreeMap<(ModuleLibraryIdentity, ProviderAbi), AdmittedProvider>,
    pub(super) files: OwnedProviderFiles,
}

pub(super) struct ParsedReceipt {
    pub(super) path: PathBuf,
    pub(super) source: SourceDirectory,
    pub(super) receipt: BuildReceipt,
}

#[derive(Clone, Debug)]
/// An exact artifact selection retaining the catalog that authenticated it.
pub struct SelectedProviderArtifact {
    pub(super) catalog: Arc<ProviderCatalog>,
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
    kind: ArtifactKind,
    path: PathBuf,
}

/// The two process settings captured at provider-operation ingress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderEnvironment {
    receipt_path_list: Option<OsString>,
    scratch_parent: ScratchParent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScratchParent {
    Explicit(PathBuf),
    Temporary(PathBuf),
}

#[derive(Debug)]
pub(super) enum ProviderSource {
    ExternalOnly,
    Development {
        distribution: Option<jai_base::CompilerDistribution>,
        modules_root: PathBuf,
        receipts: DevelopmentReceipts,
    },
    Installed {
        distribution: jai_base::CompilerDistribution,
    },
    Supplied {
        catalog: Arc<ProviderCatalog>,
    },
}

/// A development compiler never searches Cargo output directories. Only the
/// checkout's setup command or an explicit caller selects build receipts.
#[derive(Debug)]
pub(super) enum DevelopmentReceipts {
    Checkout(PathBuf),
    Explicit(Vec<PathBuf>),
}

fn setup_guidance(host: ProviderAbi, target: ProviderAbi) -> String {
    use ProviderAbi::*;

    let options = match (host, target) {
        (_, Wasm64) => " --wasm64",
        (_, Aarch64Freestanding) => return "supply a freestanding provider receipt".into(),
        _ if host == target => "",
        (LinuxX86_64Gnu, LinuxAarch64Gnu) => " --aarch64",
        (MacosX86_64, MacosAarch64) | (MacosAarch64, MacosX86_64) => " --macos-cross",
        (WindowsX86_64Msvc, WindowsAarch64Msvc) => " --windows-arm64",
        _ => {
            return format!(
                "set {PROVIDER_RECEIPT_ENV} to a Cargo-reported {} native provider receipt",
                target.canonical_name()
            );
        },
    };
    let python = if host.is_msvc() { "python" } else { "python3" };
    format!(
        "run `{python} tools/setup_source.py{options}` in the compiler source tree (see BUILD.md)"
    )
}

impl DevelopmentReceipts {
    pub(super) fn admit(
        &self,
        modules: &Path,
        scratch: &Path,
    ) -> Result<ProviderCatalog, ProviderError> {
        match self {
            Self::Explicit(receipts) => ProviderCatalog::development(modules, receipts, scratch)
                .map_err(|error| {
                    error.context(format!(
                        "check {PROVIDER_RECEIPT_ENV} for exact Cargo-reported native provider receipts"
                    ))
                }),
            Self::Checkout(root) => {
                let selection = Path::new("target/source-providers.json");
                let bytes = SourceDirectory::open(root)?.read_regular_file(selection)?;
                let receipts: Vec<PathBuf> = serde_json::from_slice(&bytes)
                    .map_err(|error| ProviderError::document(root.join(selection), error))?;
                if receipts.is_empty() || receipts.iter().any(|path| !path.is_absolute()) {
                    return Err(ProviderError::new(format!(
                        "{} must list absolute Cargo receipt paths",
                        root.join(selection).display()
                    )));
                }
                ProviderCatalog::development(modules, &receipts, scratch)
            }
        }
    }
}

/// One invocation's fixed source authority and success-only lazy catalog admission.
pub struct ProviderInputs {
    source: ProviderSource,
    scratch_parent: Option<ScratchParent>,
    admitted: OnceLock<Arc<ProviderCatalog>>,
}

pub(super) fn anchor_path(path: &Path, cwd: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_owned()
    } else {
        cwd.join(path)
    }
}

pub(super) fn parse_receipt_paths(value: OsString) -> Result<Vec<PathBuf>, ProviderError> {
    let paths = std::env::split_paths(&value).collect::<Vec<_>>();
    if paths.iter().any(|path| path.as_os_str().is_empty()) {
        return Err(ProviderError::new(format!(
            "{PROVIDER_RECEIPT_ENV} contains an empty path; set it to one or more exact Cargo-reported `native-providers.json` files"
        )));
    }
    Ok(paths)
}

pub(super) fn file_shaped_path(path: &Path) -> bool {
    path.is_absolute() || path.components().count() > 1
}

pub(super) fn merge_entry(
    entries: &mut BTreeMap<(ModuleLibraryIdentity, ProviderAbi), AdmittedProvider>,
    key: (ModuleLibraryIdentity, ProviderAbi),
    entry: AdmittedProvider,
) -> Result<(), ProviderError> {
    if let Some(existing) = entries.get(&key) {
        if existing != &entry {
            return Err(ProviderError::new(format!(
                "conflicting native provider receipts for `{}` and ABI {}",
                key.0.module_name(),
                key.1.canonical_name()
            )));
        }
        return Ok(());
    }
    entries.insert(key, entry);
    Ok(())
}

impl ProviderCatalog {
    /// Enumerate the provider/ABI pairs admitted into this immutable catalog.
    pub fn available(&self) -> impl Iterator<Item = (ModuleLibraryIdentity, ProviderAbi)> + '_ {
        self.entries.keys().copied()
    }

    /// Admit explicitly named build receipts into one private provider image.
    pub fn development(
        modules_root: &Path,
        receipts: &[PathBuf],
        scratch_parent: &Path,
    ) -> Result<Self, ProviderError> {
        let module_source = SourceDirectory::open(modules_root)?;
        let modules_root = module_source.path().to_owned();
        let mut receipts = receipts.to_vec();
        receipts.sort();
        let mut entries = BTreeMap::new();
        let mut files = OwnedProviderFiles::create(scratch_parent)?;
        let result = (|| {
            for receipt_path in receipts {
                let parent = receipt_path
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));
                let source = SourceDirectory::open(parent)?;
                let name = receipt_path.file_name().ok_or_else(|| {
                    ProviderError::new(format!(
                        "native provider receipt path has no filename: {}",
                        receipt_path.display()
                    ))
                })?;
                let receipt_bytes = source.read_regular_file(Path::new(name))?;
                let receipt: BuildReceipt = serde_json::from_slice(&receipt_bytes)
                    .map_err(|error| ProviderError::document(receipt_path.clone(), error))?;
                files.capture_bytes(
                    &document_image_path(&receipt_bytes, "receipt"),
                    &receipt_bytes,
                )?;
                drop(receipt_bytes);
                let parsed = ParsedReceipt {
                    path: receipt_path,
                    source,
                    receipt,
                };
                capture_build_receipt(parsed, &mut files, &mut entries)?;
            }
            Ok::<_, ProviderError>(())
        })();
        if let Err(error) = result {
            return Err(error.with_cleanup(files.cleanup()));
        }
        Ok(Self {
            module_root: modules_root,
            generator: None,
            entries,
            files,
        })
    }

    /// Admit the installed distribution's manifest and inputs into one private image.
    fn installed(
        distribution: &jai_base::CompilerDistribution,
        scratch_parent: &Path,
    ) -> Result<Self, ProviderError> {
        let source = SourceDirectory::open(distribution.root())?;
        let manifest_path = PathBuf::from(INSTALLED_PROVIDER_MANIFEST_PATH);
        let bytes = source.read_regular_file(&manifest_path)?;
        let manifest: InstalledManifest = serde_json::from_slice(&bytes)
            .map_err(|error| ProviderError::document(source.path().join(&manifest_path), error))?;
        validate_installed_manifest_metadata(&manifest, source.path())?;
        let mut entries = BTreeMap::new();
        let mut files = OwnedProviderFiles::create(scratch_parent)?;
        let result = (|| {
            files.capture_bytes(Path::new("documents/native-providers.json"), &bytes)?;
            drop(bytes);
            capture_installed_manifest(manifest, &source, &mut files, &mut entries)
        })();
        if let Err(error) = result {
            return Err(error.with_cleanup(files.cleanup()));
        }
        Ok(Self {
            module_root: source.path().join("modules"),
            generator: None,
            entries,
            files,
        })
    }

    /// Select one exact artifact kind for a provider use.
    pub fn select(
        self: &Arc<Self>,
        provider: ModuleLibraryIdentity,
        usage: ProviderUse,
    ) -> Result<SelectedProviderArtifact, ProviderError> {
        let abi = match usage {
            ProviderUse::HostLoad => ProviderAbi::current_process()?,
            ProviderUse::TargetLink(abi) => abi,
        };
        let kind = match usage {
            ProviderUse::HostLoad => ArtifactKind::SharedObject,
            ProviderUse::TargetLink(_) => ArtifactKind::StaticArchive,
        };
        let key = (provider, abi);
        let entry = self.entries.get(&key).ok_or_else(|| {
            ProviderError::new(format!(
                "bundled provider `{}` has no receipt for {} ABI",
                provider.module_name(),
                abi.canonical_name()
            ))
            .for_request(provider, abi, usage, None)
        })?;
        let artifact = entry
            .record
            .build
            .artifacts
            .iter()
            .find(|artifact| artifact.kind == kind)
            .ok_or_else(|| {
                ProviderError::new(format!(
                    "bundled provider `{}` for {} has no {} artifact",
                    provider.module_name(),
                    abi.canonical_name(),
                    kind_name(kind)
                ))
                .for_request(provider, abi, usage, None)
            })?;
        let path = self.files.path(&artifact.file.relative_path);
        self.files
            .require_regular_file(&artifact.file.relative_path)
            .map_err(|error| error.for_request(provider, abi, usage, Some(path.clone())))?;
        Ok(SelectedProviderArtifact {
            catalog: Arc::clone(self),
            provider,
            abi,
            kind,
            path,
        })
    }

    pub fn providers(&self) -> impl Iterator<Item = &InstalledProvider> {
        self.entries.values().map(|provider| &provider.record)
    }

    pub fn module_root(&self) -> &Path {
        &self.module_root
    }

    fn verify_module_source(
        &self,
        provider: ModuleLibraryIdentity,
        source_path: &Path,
        source: &[u8],
    ) -> Result<(), ProviderError> {
        let expected_root = self.module_root.join(provider.module_name());
        let mut expected_identity = None;
        let mut has_inventory = false;
        for entry in self
            .entries
            .values()
            .filter(|entry| entry.record.build.provider == provider)
        {
            for identity in &entry.record.module_files {
                has_inventory = true;
                let module_relative =
                    identity
                        .relative_path
                        .strip_prefix("modules")
                        .map_err(|_| {
                            ProviderError::new(format!(
                                "installed provider `{}` has a module input outside modules/: {}",
                                provider.module_name(),
                                identity.relative_path.display()
                            ))
                        })?;
                if self.module_root.join(module_relative) == source_path {
                    if expected_identity
                        .is_some_and(|previous: [u8; 32]| previous != identity.blake3)
                    {
                        return Err(ProviderError::new(format!(
                            "installed provider `{}` has conflicting module identities for {}",
                            provider.module_name(),
                            source_path.display()
                        )));
                    }
                    expected_identity = Some(identity.blake3);
                }
            }
        }
        if !has_inventory || !source_path.starts_with(&expected_root) {
            return Ok(());
        }
        let Some(expected) = expected_identity else {
            return Err(ProviderError::new(format!(
                "installed provider `{}` source is absent from its admitted module inventory: {}",
                provider.module_name(),
                source_path.display()
            )));
        };
        let actual = *blake3::hash(source).as_bytes();
        if actual != expected {
            return Err(ProviderError::content_mismatch(
                source_path.to_owned(),
                expected,
                actual,
            ));
        }
        Ok(())
    }
}

impl SelectedProviderArtifact {
    /// Return the finite provider identity.
    pub fn provider(&self) -> ModuleLibraryIdentity {
        self.provider
    }

    /// Return the ABI recorded by the retained provider manifest.
    pub fn abi(&self) -> ProviderAbi {
        self.abi
    }

    /// Return the artifact kind selected for this use.
    pub fn kind(&self) -> ArtifactKind {
        self.kind
    }

    /// Return the private ordinary-file image path projected from the admitted record.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Return the immutable build record retained by this selection.
    pub fn build(&self) -> &ProviderBuild {
        &self.catalog.entries[&(self.provider, self.abi)]
            .record
            .build
    }

    /// Return the configured headers paired with this provider build.
    pub fn header_tree(&self) -> &HeaderTree {
        &self.build().headers
    }

    /// Return the configuration identity paired with this provider build.
    pub fn configuration(&self) -> &ProviderConfiguration {
        &self.catalog.entries[&(self.provider, self.abi)].configuration
    }

    pub fn configuration_identity(&self) -> &FileIdentity {
        &self.build().configuration
    }

    /// Return the configuration file from this selection's private image.
    pub fn configuration_path(&self) -> PathBuf {
        self.catalog
            .files
            .path(&self.build().configuration.relative_path)
    }

    /// Return the configured include root from this selection's private image.
    pub fn header_include_path(&self) -> PathBuf {
        self.catalog.files.path(&self.build().headers.include_root)
    }

    pub fn diagnostic_origin(&self) -> &Path {
        &self.build().configuration.relative_path
    }

    pub fn preserve_image(&self) {
        self.catalog.files.preserve();
    }
}

impl PartialEq for SelectedProviderArtifact {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.catalog, &other.catalog)
            && self.provider == other.provider
            && self.abi == other.abi
            && self.kind == other.kind
    }
}

impl Eq for SelectedProviderArtifact {}

impl ProviderEnvironment {
    pub fn new(receipt_path_list: Option<OsString>, scratch_parent: PathBuf) -> Self {
        Self {
            receipt_path_list,
            scratch_parent: ScratchParent::Explicit(scratch_parent),
        }
    }

    /// Capture the system temporary directory by name. Its physical location is
    /// resolved on first catalog admission, unlike explicit no-follow roots.
    pub fn capture(layout: jai_base::DistributionLayout) -> Self {
        let receipt_path_list = (layout == jai_base::DistributionLayout::Development)
            .then(|| std::env::var_os(PROVIDER_RECEIPT_ENV))
            .flatten();
        Self {
            receipt_path_list,
            scratch_parent: ScratchParent::Temporary(std::env::temp_dir()),
        }
    }
}

impl fmt::Debug for ProviderInputs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProviderInputs")
            .field("source", &self.source)
            .field("scratch_parent", &self.scratch_parent)
            .field("admitted", &self.admitted.get().is_some())
            .finish()
    }
}

impl PartialEq for ProviderInputs {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for ProviderInputs {}

impl ProviderInputs {
    /// Capture the distribution, environment and invocation cwd before semantic work.
    pub fn capture(
        distribution: jai_base::CompilerDistribution,
        environment: ProviderEnvironment,
        invocation_cwd: &Path,
    ) -> Result<Arc<Self>, ProviderError> {
        if !invocation_cwd.is_absolute() {
            return Err(ProviderError::new(format!(
                "provider input capture requires an absolute invocation cwd: {}",
                invocation_cwd.display()
            )));
        }
        let scratch_parent = match environment.scratch_parent {
            ScratchParent::Explicit(path) => {
                ScratchParent::Explicit(anchor_path(&path, invocation_cwd))
            },
            ScratchParent::Temporary(path) => {
                ScratchParent::Temporary(anchor_path(&path, invocation_cwd))
            },
        };
        let source = match distribution.layout() {
            jai_base::DistributionLayout::Development => {
                let receipts = match environment.receipt_path_list {
                    Some(paths) => DevelopmentReceipts::Explicit(
                        parse_receipt_paths(paths)?
                            .into_iter()
                            .map(|path| anchor_path(&path, invocation_cwd))
                            .collect(),
                    ),
                    None => DevelopmentReceipts::Checkout(distribution.root().to_owned()),
                };
                ProviderSource::Development {
                    modules_root: distribution.module_root(),
                    distribution: Some(distribution),
                    receipts,
                }
            },
            jai_base::DistributionLayout::Installed => ProviderSource::Installed { distribution },
        };
        Ok(Arc::new(Self {
            source,
            scratch_parent: Some(scratch_parent),
            admitted: OnceLock::new(),
        }))
    }

    /// Capture explicit development inputs for an embedding caller or test.
    pub fn capture_development(
        modules_root: &Path,
        receipts: &[PathBuf],
        scratch_parent: &Path,
        invocation_cwd: &Path,
    ) -> Result<Arc<Self>, ProviderError> {
        if !invocation_cwd.is_absolute() {
            return Err(ProviderError::new(format!(
                "provider input capture requires an absolute invocation cwd: {}",
                invocation_cwd.display()
            )));
        }
        let modules_root = anchor_path(modules_root, invocation_cwd);
        let receipts = receipts
            .iter()
            .map(|path| anchor_path(path, invocation_cwd))
            .collect();
        let scratch_parent = ScratchParent::Explicit(anchor_path(scratch_parent, invocation_cwd));
        Ok(Arc::new(Self {
            source: ProviderSource::Development {
                distribution: None,
                modules_root,
                receipts: DevelopmentReceipts::Explicit(receipts),
            },
            scratch_parent: Some(scratch_parent),
            admitted: OnceLock::new(),
        }))
    }

    /// Construct an explicit low-level input that can use external libraries only.
    pub fn external_only() -> Arc<Self> {
        static INPUTS: OnceLock<Arc<ProviderInputs>> = OnceLock::new();
        Arc::clone(INPUTS.get_or_init(|| {
            Arc::new(Self {
                source: ProviderSource::ExternalOnly,
                scratch_parent: None,
                admitted: OnceLock::new(),
            })
        }))
    }

    /// Supply a catalog and derive its module root from that same owner.
    pub fn supplied(catalog: Arc<ProviderCatalog>) -> Arc<Self> {
        Arc::new(Self {
            source: ProviderSource::Supplied { catalog },
            scratch_parent: None,
            admitted: OnceLock::new(),
        })
    }

    pub fn distribution(&self) -> Option<&jai_base::CompilerDistribution> {
        match &self.source {
            ProviderSource::Development {
                distribution: Some(distribution),
                ..
            }
            | ProviderSource::Installed { distribution } => Some(distribution),
            ProviderSource::Development {
                distribution: None, ..
            }
            | ProviderSource::ExternalOnly
            | ProviderSource::Supplied { .. } => None,
        }
    }

    /// Recognize a source-owned bundled library at the source-admission boundary.
    pub fn recognize_library_path(
        &self,
        requested: &Path,
    ) -> Result<Option<ModuleLibraryIdentity>, ProviderError> {
        if !file_shaped_path(requested) {
            return Ok(None);
        }
        let root = match &self.source {
            ProviderSource::ExternalOnly => return Ok(None),
            ProviderSource::Development { modules_root, .. } => modules_root.clone(),
            ProviderSource::Installed { distribution } => distribution.module_root(),
            ProviderSource::Supplied { catalog } => catalog.module_root().to_owned(),
        };
        crate::module_library_for_path(requested, &root)
    }

    pub fn select(
        self: &Arc<Self>,
        provider: ModuleLibraryIdentity,
        usage: ProviderUse,
    ) -> Result<SelectedProviderArtifact, ProviderError> {
        let abi = match usage {
            ProviderUse::HostLoad => ProviderAbi::current_process()?,
            ProviderUse::TargetLink(abi) => abi,
        };
        let catalog = self.catalog();
        let selection = match &self.source {
            // An absent checkout selection needs the same setup hint as a missing ABI.
            ProviderSource::Development {
                receipts: DevelopmentReceipts::Checkout(_),
                ..
            } => catalog.and_then(|catalog| catalog.select(provider, usage)),
            _ => catalog?.select(provider, usage),
        };
        selection
            .map_err(|error| {
                let guidance = match &self.source {
                    ProviderSource::Development {
                        receipts: DevelopmentReceipts::Checkout(_), ..
                    } => ProviderAbi::current_process().map_or_else(
                        |error| error.to_string(),
                        |host| setup_guidance(host, abi),
                    ),
                    ProviderSource::Development { .. } => format!(
                        "set {PROVIDER_RECEIPT_ENV} to a Cargo-reported receipt containing this provider and ABI"
                    ),
                    ProviderSource::Installed { .. } =>
                        "use a compiler distribution with matching libraries for this target".into(),
                    ProviderSource::ExternalOnly => {
                        "supply explicit bundled-provider inputs".to_owned()
                    }
                    ProviderSource::Supplied { .. } => {
                        "supply a catalog containing this provider and ABI".to_owned()
                    }
                };
                error
                    .for_request(provider, abi, usage, None)
                    .context(guidance)
            })
    }

    /// Admit and retain one private catalog, caching only successful admission.
    pub fn catalog(&self) -> Result<&Arc<ProviderCatalog>, ProviderError> {
        if let Some(catalog) = self.admitted.get() {
            return Ok(catalog);
        }
        if let ProviderSource::Supplied { catalog } = &self.source {
            return Ok(catalog);
        }
        let scratch_parent = self.scratch_parent.as_ref().ok_or_else(|| {
            ProviderError::new("external-only provider inputs have no bundled catalog")
        })?;
        self.admitted.get_or_try_init(|| {
            // The OS temporary directory may use an alias (e.g. /var on macOS).
            // Resolve it only on demand. Explicit roots and provider sources
            // still go directly through no-follow admission.
            let physical;
            let scratch_parent = match scratch_parent {
                ScratchParent::Explicit(path) => path,
                ScratchParent::Temporary(path) => {
                    physical = path
                        .canonicalize()
                        .map_err(|error| ProviderError::input_io(path, error))?;
                    &physical
                },
            };
            let catalog = match &self.source {
                ProviderSource::ExternalOnly => unreachable!("handled above"),
                ProviderSource::Development {
                    modules_root,
                    receipts,
                    ..
                } => receipts.admit(modules_root, scratch_parent)?,
                ProviderSource::Installed { distribution } => {
                    ProviderCatalog::installed(distribution, scratch_parent).map_err(|error| {
                        error.context(format!(
                            "reinstall the complete compiler distribution at {}",
                            distribution.root().display()
                        ))
                    })?
                },
                ProviderSource::Supplied { .. } => unreachable!("handled above"),
            };
            Ok(Arc::new(catalog))
        })
    }

    /// Compare an already-admitted module source buffer with its manifest identity.
    pub fn verify_module_source(
        &self,
        provider: ModuleLibraryIdentity,
        source_path: &Path,
        source: &[u8],
    ) -> Result<(), ProviderError> {
        self.catalog()?
            .verify_module_source(provider, source_path, source)
    }
}

#[test]
fn checkout_setup_uses_the_host_interpreter_and_target_libraries() {
    use ProviderAbi::*;
    for (host, target, command) in [
        (
            WindowsAarch64Msvc,
            WindowsAarch64Msvc,
            "python tools/setup_source.py",
        ),
        (
            WindowsX86_64Msvc,
            WindowsAarch64Msvc,
            "python tools/setup_source.py --windows-arm64",
        ),
        (
            WindowsX86_64Msvc,
            Wasm64,
            "python tools/setup_source.py --wasm64",
        ),
        (
            MacosAarch64,
            MacosX86_64,
            "python3 tools/setup_source.py --macos-cross",
        ),
        (
            LinuxX86_64Gnu,
            LinuxAarch64Gnu,
            "python3 tools/setup_source.py --aarch64",
        ),
    ] {
        assert!(setup_guidance(host, target).contains(&format!("`{command}`")));
    }
}

#[cfg(all(test, unix))]
#[test]
fn only_process_temp_directory_resolves_scratch_aliases() {
    let root = crate::test_support::TestDirectory::new();
    let alias = root.path("alias");
    std::os::unix::fs::symlink(&root.0, &alias).unwrap();
    let modules = root.path("modules");
    std::fs::create_dir(&modules).unwrap();
    let mut inputs = ProviderInputs::capture_development(&modules, &[], &alias, &root.0).unwrap();
    assert!(inputs.catalog().is_err());
    Arc::get_mut(&mut inputs).unwrap().scratch_parent = Some(ScratchParent::Temporary(alias));
    let image = inputs.catalog().unwrap().files.root();
    assert_eq!(image.parent(), Some(root.0.as_path()));
    assert!(image.metadata().unwrap().is_dir());
}

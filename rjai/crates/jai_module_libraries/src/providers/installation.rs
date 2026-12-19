use std::fs::{FileType, metadata};
use std::process::{Command, Output};
use std::time::Duration;

use super::*;

fn host_executable(stem: &str) -> String {
    format!("{stem}{}", std::env::consts::EXE_SUFFIX)
}

/// Borrowed release bootstrap paths. The staging owner retains this installation
/// and its selected tool inputs until every child consumer is known to have exited.
#[derive(Debug)]
pub(super) struct InstalledBindingGenerator {
    compiler: PathBuf,
    parser: PathBuf,
    resources: PathBuf,
    host_cc: PathBuf,
}

/// A missing required input is incomplete configuration; a failed inspection is not.
fn input_has_type(path: &Path, matches: fn(&FileType) -> bool) -> Result<bool, ProviderError> {
    jai_base::if_present(metadata(path))
        .map(|metadata| metadata.is_some_and(|metadata| matches(&metadata.file_type())))
        .map_err(|error| ProviderError::input_io(path, error))
}

impl ProviderCatalog {
    /// Select installed discovery and a clean host environment for this catalog's recipes.
    /// The catalog module root must be the admitted compiler home's module tree.
    pub fn with_installed_generator(
        mut self,
        compiler: PathBuf,
        parser: PathBuf,
        resources: PathBuf,
        host_cc: PathBuf,
    ) -> Result<Self, ProviderError> {
        let home = self.module_root.parent().expect("absolute module root");
        if compiler != home.join("bin").join(host_executable("jai"))
            || !input_has_type(&compiler, FileType::is_file)?
            || !parser.starts_with(home)
            || !input_has_type(&parser, FileType::is_file)?
            || !resources.starts_with(home)
            || !input_has_type(&resources.join("include"), FileType::is_dir)?
            || !host_cc.is_absolute()
            || !input_has_type(&host_cc, FileType::is_file)?
        {
            return Err(ProviderError::new(
                "incomplete installed binding generator bootstrap",
            ));
        }
        self.generator = Some(InstalledBindingGenerator {
            compiler,
            parser,
            resources,
            host_cc,
        });
        Ok(self)
    }
}

impl InstalledBindingGenerator {
    fn require_compiler(&self, compiler: &Path) -> Result<(), ProviderError> {
        if compiler != self.compiler {
            return Err(ProviderError::new(
                "compiler is not the admitted installed generator",
            ));
        }
        Ok(())
    }

    fn clean_environment<'a>(&self, command: &'a mut Command) -> &'a mut Command {
        command
            .env_clear()
            .env("PATH", self.compiler.parent().expect("installed bin"))
            .env("LC_ALL", "C");
        #[cfg(windows)]
        for name in ["SystemRoot", "TEMP", "TMP"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        command
    }
}

/// A settled failure permits cleanup. An unknown outcome retains every child input.
#[derive(Debug)]
pub enum GenerationRunnerError<E> {
    Settled(E),
    OutcomeUnknown(E),
}

#[derive(Debug, thiserror::Error)]
pub enum GenerationError<E> {
    #[error("{0}")]
    Provider(#[from] ProviderError),
    #[error("{cause}{}", preserved_backing(preserved))]
    Child {
        #[source]
        cause: E,
        preserved: Vec<PathBuf>,
    },
    #[error("{label} failed with {}\nstdout:\n{}stderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    )]
    Exit { label: &'static str, output: Output },
}

fn preserved_backing(paths: &[PathBuf]) -> impl fmt::Display {
    fmt::from_fn(move |f| {
        for path in paths {
            write!(f, "; generation backing retained at {}", path.display())?;
        }
        Ok(())
    })
}

/// Child-created files have one private directory, removed only after settled execution.
struct ChildOutputDirectory {
    path: PathBuf,
    cleanup_on_drop: bool,
}

impl ChildOutputDirectory {
    fn create(path: PathBuf) -> Result<Self, ProviderError> {
        std::fs::create_dir(&path)
            .map_err(|error| ProviderError::materialization_io(&path, error))?;
        Ok(Self {
            path,
            cleanup_on_drop: true,
        })
    }

    fn cleanup(&mut self) -> Result<(), ProviderError> {
        std::fs::remove_dir_all(&self.path)
            .map_err(|error| ProviderError::materialization_io(&self.path, error))?;
        self.cleanup_on_drop = false;
        Ok(())
    }
}

impl Drop for ChildOutputDirectory {
    fn drop(&mut self) {
        if self.cleanup_on_drop
            && let Err(error) = self.cleanup()
        {
            eprintln!("jai: {error}");
        }
    }
}

fn capture_source(
    files: &mut OwnedProviderFiles,
    source: &SourceDirectory,
    source_path: &Path,
    destination: PathBuf,
) -> Result<FileIdentity, ProviderError> {
    let bytes = source.read_regular_file(source_path)?;
    let identity = FileIdentity {
        relative_path: destination,
        blake3: *blake3::hash(&bytes).as_bytes(),
    };
    files.capture_bytes(&identity.relative_path, &bytes)?;
    Ok(identity)
}

fn read_verified(
    files: &OwnedProviderFiles,
    expected: &FileIdentity,
) -> Result<Vec<u8>, ProviderError> {
    let bytes = files.read_regular_file(&expected.relative_path)?;
    let actual = *blake3::hash(&bytes).as_bytes();
    if actual != expected.blake3 {
        return Err(ProviderError::content_mismatch(
            expected.relative_path.clone(),
            expected.blake3,
            actual,
        ));
    }
    Ok(bytes)
}

#[cfg(unix)]
fn make_executable(path: &Path) -> Result<(), ProviderError> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o500))
        .map_err(|error| ProviderError::materialization_io(path, error))
}

/// A completed generation result, issued by its generation owner.
/// No packaging caller can construct a completion from an identity stamp.
#[derive(Debug)]
pub struct CompletedProviderBindings {
    catalog: Arc<ProviderCatalog>,
    provider: ModuleLibraryIdentity,
    identity: GeneratedBindingsIdentity,
    files: Arc<OwnedProviderFiles>,
}

#[derive(Debug)]
pub struct InstallationFile {
    source_path: PathBuf,
    installed: FileIdentity,
}

impl InstallationFile {
    pub fn source_path(&self) -> &Path {
        &self.source_path
    }

    pub fn installed_identity(&self) -> &FileIdentity {
        &self.installed
    }
}

/// Frozen provider producers; retain this owner through the staging child's
/// copy, candidate validation, and terminal settlement.
#[derive(Debug)]
pub struct ProviderInstallationPlan {
    catalog: Arc<ProviderCatalog>,
    supplemental: OwnedProviderFiles,
    files: Vec<InstallationFile>,
    transport_path: PathBuf,
}

impl ProviderInstallationPlan {
    pub fn files(&self) -> &[InstallationFile] {
        &self.files
    }

    pub fn manifest(&self) -> &InstallationFile {
        self.files
            .iter()
            .find(|file| {
                file.installed.relative_path == Path::new(INSTALLED_PROVIDER_MANIFEST_PATH)
            })
            .expect("installation preparation supplies its manifest producer")
    }

    pub fn transport_path(&self) -> &Path {
        &self.transport_path
    }

    /// Preserve input backing when the staging child has an unknown outcome.
    pub fn preserve_backing(&self) -> Vec<PathBuf> {
        self.catalog.files.preserve();
        self.supplemental.preserve();
        vec![
            self.catalog.files.root().to_owned(),
            self.supplemental.root().to_owned(),
        ]
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FileRole {
    Configuration,
    Header,
    Artifact(ArtifactKind),
    Notice,
    Module,
    Manifest,
}

fn add_file(
    files: &mut BTreeMap<PathBuf, (InstallationFile, FileRole)>,
    source_path: PathBuf,
    installed: FileIdentity,
    role: FileRole,
) -> Result<(), ProviderError> {
    validate_relative(&installed.relative_path)?;
    if let Some((previous, previous_role)) = files.get(&installed.relative_path) {
        if previous.installed.blake3 != installed.blake3 || *previous_role != role {
            return Err(ProviderError::new(format!(
                "conflicting installation producers for {}",
                installed.relative_path.display()
            )));
        }
        return Ok(());
    }
    if files.keys().any(|path| {
        installed.relative_path.starts_with(path) || path.starts_with(&installed.relative_path)
    }) {
        return Err(ProviderError::new(format!(
            "installation file/directory collision at {}",
            installed.relative_path.display()
        )));
    }
    files.insert(
        installed.relative_path.clone(),
        (
            InstallationFile {
                source_path,
                installed,
            },
            role,
        ),
    );
    Ok(())
}

fn project_file(
    catalog: &ProviderCatalog,
    files: &mut BTreeMap<PathBuf, (InstallationFile, FileRole)>,
    identity: &FileIdentity,
    destination: PathBuf,
    role: FileRole,
) -> Result<FileIdentity, ProviderError> {
    let source_path = catalog
        .files
        .require_regular_file(&identity.relative_path)?;
    let installed = FileIdentity {
        relative_path: destination,
        blake3: identity.blake3,
    };
    add_file(files, source_path, installed.clone(), role)?;
    Ok(installed)
}

#[derive(Serialize)]
struct TransportFile {
    source: Vec<u8>,
    // The stager interprets destinations as PurePosixPath, not native paths.
    destination: Vec<u8>,
    blake3: [u8; 32],
}

#[derive(Serialize)]
struct Transport {
    file_mode: u32,
    files: Vec<TransportFile>,
}

impl ProviderCatalog {
    /// Prepare exactly the selected inventory, without building or loading providers.
    pub fn prepare_installation(
        self: &Arc<Self>,
        selected: &BTreeSet<(ModuleLibraryIdentity, ProviderAbi)>,
        generated: Vec<CompletedProviderBindings>,
        scratch_parent: &Path,
    ) -> Result<ProviderInstallationPlan, ProviderError> {
        let mut supplemental = OwnedProviderFiles::create(scratch_parent)?;
        let result = (|| {
            let mut completions = BTreeMap::new();
            for completion in generated {
                let key = (completion.provider, completion.identity.abi);
                if !Arc::ptr_eq(&completion.catalog, self)
                    || !selected.contains(&key)
                    || generated_bindings_output(key.0, key.1).is_none()
                    || completions.insert(key, completion).is_some()
                {
                    return Err(ProviderError::new(
                        "generated bindings do not belong to one selected provider owner",
                    ));
                }
            }
            let mut files = BTreeMap::new();
            let mut providers = Vec::new();
            for key in selected {
                let entry = self.entries.get(key).ok_or_else(|| {
                    ProviderError::new(format!(
                        "installation requests missing provider `{}` for {}",
                        key.0.module_name(),
                        key.1.canonical_name()
                    ))
                })?;
                let mut provider = entry.record.clone();
                let original = &entry.record.build;
                let build = &mut provider.build;
                build.configuration = project_file(
                    self,
                    &mut files,
                    &original.configuration,
                    installed_configuration_path(key.0, key.1),
                    FileRole::Configuration,
                )?;
                build.headers.include_root = installed_header_root(key.0, key.1);
                build.headers.files = original
                    .headers
                    .files
                    .iter()
                    .map(|identity| {
                        let suffix = identity
                            .relative_path
                            .strip_prefix(&original.headers.include_root)
                            .map_err(|_| {
                                ProviderError::new("admitted header escaped its include root")
                            })?;
                        project_file(
                            self,
                            &mut files,
                            identity,
                            build.headers.include_root.join(suffix),
                            FileRole::Header,
                        )
                    })
                    .collect::<Result<_, _>>()?;
                let archive = installed_archive_path(key.0, key.1)?;
                build.artifacts = original
                    .artifacts
                    .iter()
                    .map(|artifact| {
                        let destination = match artifact.kind {
                            ArtifactKind::StaticArchive => archive.clone(),
                            ArtifactKind::SharedObject => archive.with_extension(
                                build.abi.shared_extension().ok_or_else(|| {
                                    ProviderError::new(format!(
                                        "{} has no shared library format",
                                        build.abi.canonical_name()
                                    ))
                                })?,
                            ),
                        };
                        Ok(NativeArtifact {
                            kind: artifact.kind,
                            file: project_file(
                                self,
                                &mut files,
                                &artifact.file,
                                destination,
                                FileRole::Artifact(artifact.kind),
                            )?,
                        })
                    })
                    .collect::<Result<_, ProviderError>>()?;
                build.notices = original
                    .notices
                    .iter()
                    .map(|identity| {
                        let suffix = notice_suffix(&identity.relative_path).ok_or_else(|| {
                            ProviderError::new("admitted notice has no notice suffix")
                        })?;
                        project_file(
                            self,
                            &mut files,
                            identity,
                            PathBuf::from("modules")
                                .join(key.0.module_name())
                                .join("notices")
                                .join(suffix),
                            FileRole::Notice,
                        )
                    })
                    .collect::<Result<_, _>>()?;

                if !entry.record.module_files.is_empty() {
                    if completions.contains_key(key) {
                        return Err(ProviderError::new(
                            "installed provider already owns its generated module inputs",
                        ));
                    }
                    provider.module_files = entry
                        .record
                        .module_files
                        .iter()
                        .map(|identity| {
                            project_file(
                                self,
                                &mut files,
                                identity,
                                identity.relative_path.clone(),
                                FileRole::Module,
                            )
                        })
                        .collect::<Result<_, _>>()?;
                } else {
                    let completion = completions.remove(key);
                    if generated_bindings_output(key.0, key.1).is_some() && completion.is_none() {
                        return Err(ProviderError::new(format!(
                            "{} installation requires its provider-bound generated declaration",
                            key.0.module_name()
                        )));
                    }
                    let source = SourceDirectory::open(&self.module_root)?;
                    let mut modules = Vec::new();
                    for destination in expected_module_files(key.0, key.1) {
                        let relative = destination
                            .strip_prefix("modules")
                            .map_err(|_| ProviderError::new("module inventory escaped modules"))?;
                        let bytes = if let Some(completion) = &completion {
                            let expected =
                                if destination == completion.identity.output.relative_path {
                                    &completion.identity.output
                                } else {
                                    completion
                                        .identity
                                        .recipe_files
                                        .iter()
                                        .find(|file| file.relative_path == destination)
                                        .ok_or_else(|| {
                                            ProviderError::new("generated recipe input is absent")
                                        })?
                                };
                            read_verified(&completion.files, expected)?
                        } else {
                            source.read_regular_file(relative)?
                        };
                        let identity = FileIdentity {
                            relative_path: destination.clone(),
                            blake3: *blake3::hash(&bytes).as_bytes(),
                        };
                        supplemental.capture_bytes(&destination, &bytes)?;
                        add_file(
                            &mut files,
                            supplemental.path(&destination),
                            identity.clone(),
                            FileRole::Module,
                        )?;
                        modules.push(identity);
                    }
                    provider.module_files = modules;
                    provider.bindings = completion.map(|completion| completion.identity);
                }
                validate_provider_record(
                    provider.clone(),
                    entry.configuration.clone(),
                    entry.configuration.loader.clone(),
                    true,
                )?;
                providers.push(provider);
            }
            let manifest = InstalledManifest {
                document_kind: ProviderDocumentKind::InstalledManifest,
                schema_version: PROVIDER_SCHEMA_VERSION,
                providers,
            };
            validate_installed_manifest_metadata(&manifest, &self.module_root)?;
            let bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| {
                ProviderError::document(INSTALLED_PROVIDER_MANIFEST_PATH, error)
            })?;
            let identity = FileIdentity {
                relative_path: PathBuf::from(INSTALLED_PROVIDER_MANIFEST_PATH),
                blake3: *blake3::hash(&bytes).as_bytes(),
            };
            supplemental.capture_bytes(&identity.relative_path, &bytes)?;
            add_file(
                &mut files,
                supplemental.path(&identity.relative_path),
                identity,
                FileRole::Manifest,
            )?;
            drop(bytes);
            drop(manifest);
            let files = files
                .into_values()
                .map(|(file, _)| file)
                .collect::<Vec<_>>();
            let transport = Transport {
                file_mode: 0o644,
                files: files
                    .iter()
                    .map(|file| TransportFile {
                        source: jai_base::path_to_bytes(file.source_path()),
                        destination: {
                            let mut bytes = jai_base::path_to_bytes(&file.installed.relative_path);
                            if cfg!(windows) {
                                bytes
                                    .iter_mut()
                                    .filter(|b| **b == b'\\')
                                    .for_each(|b| *b = b'/');
                            }
                            bytes
                        },
                        blake3: file.installed.blake3,
                    })
                    .collect(),
            };
            let bytes = serde_json::to_vec(&transport)
                .map_err(|error| ProviderError::document("installation-plan.json", error))?;
            let transport_relative = Path::new("documents/installation-plan.json");
            supplemental.capture_bytes(transport_relative, &bytes)?;
            Ok((files, supplemental.path(transport_relative)))
        })();
        match result {
            Ok((files, transport_path)) => Ok(ProviderInstallationPlan {
                catalog: Arc::clone(self),
                supplemental,
                files,
                transport_path,
            }),
            Err(error) => Err(error.with_cleanup(supplemental.cleanup())),
        }
    }
}

/// Selected generation inputs whose ABI, artifact, recipe and explicit SDK are admitted.
/// The implicit native macOS SDK is checked when discovered, before generator use.
/// The caller retains any authenticated SDK outside the catalog through execution.
struct ReadyBindingGeneration {
    provider: SelectedProviderArtifact,
    sysroot: Option<PathBuf>,
}

impl ProviderCatalog {
    /// Admit every selected installed recipe before starting any subprocess.
    /// SDKs are explicit caller-owned, authenticated build inputs; FreeType's
    /// recorded path identity does not authenticate the bytes of the SDK itself.
    pub fn generate_release_bindings<'a, E>(
        self: &Arc<Self>,
        selected: impl IntoIterator<Item = (ModuleLibraryIdentity, ProviderAbi, Option<&'a Path>)>,
        compiler: &Path,
        scratch_parent: &Path,
        run: impl FnMut(&mut Command, Duration, &str) -> Result<Output, GenerationRunnerError<E>>,
    ) -> Result<Vec<CompletedProviderBindings>, GenerationError<E>> {
        self.generator
            .as_ref()
            .ok_or_else(|| ProviderError::new("release bindings require an installed generator"))?
            .require_compiler(compiler)?;
        let ready = selected
            .into_iter()
            .map(|(provider, abi, sdk)| {
                self.admit_release_binding(provider, abi, sdk)
                    .map_err(|error| {
                        error.context(format!(
                            "admit {} bindings for {}",
                            provider.module_name(),
                            abi.canonical_name()
                        ))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        generate_freetype_batch(ready, compiler, scratch_parent, run)
    }

    /// Freeze one development compiler and module tree for all selected targets.
    /// Each SDK must remain available and unchanged through execution.
    pub fn generate_development_bindings<'a, E>(
        self: &Arc<Self>,
        selected: impl IntoIterator<Item = (ProviderAbi, Option<&'a Path>)>,
        compiler: &Path,
        scratch_parent: &Path,
        run: impl FnMut(&mut Command, Duration, &str) -> Result<Output, GenerationRunnerError<E>>,
    ) -> Result<Vec<CompletedProviderBindings>, GenerationError<E>> {
        if self.generator.is_some() {
            return Err(
                ProviderError::new("installed generators require release admission").into(),
            );
        }
        let ready = selected
            .into_iter()
            .map(|(abi, sdk)| {
                self.select(
                    ModuleLibraryIdentity::FreeType,
                    ProviderUse::TargetLink(abi),
                )?
                .admit_freetype_recipe(sdk)
            })
            .collect::<Result<Vec<_>, _>>()?;
        generate_freetype_batch(ready, compiler, scratch_parent, run)
    }

    fn admit_release_binding(
        self: &Arc<Self>,
        provider: ModuleLibraryIdentity,
        abi: ProviderAbi,
        sdk: Option<&Path>,
    ) -> Result<ReadyBindingGeneration, ProviderError> {
        let selected = self.select(provider, ProviderUse::TargetLink(abi))?;
        if let Some(sdk) = sdk
            && sdk
                .canonicalize()
                .map_err(|error| ProviderError::input_io(sdk, error))?
                .parent()
                .is_none()
        {
            return Err(ProviderError::new(
                "release generator SDK must not be the ambient host root",
            ));
        }
        match provider {
            ModuleLibraryIdentity::FreeType => selected.admit_freetype_recipe(sdk),
            _ => Err(ProviderError::new("provider has no release binding recipe")),
        }
    }
}

impl SelectedProviderArtifact {
    /// Execute the shipped recipe against this exact archive and configured header image.
    ///
    /// The runner is a trusted child-execution capability. Successful Output means
    /// the child was reaped; failures distinguish settled from unknown execution.
    pub fn generate_freetype_bindings<E>(
        &self,
        compiler: &Path,
        scratch_parent: &Path,
        target_sysroot: Option<&Path>,
        run: impl FnMut(&mut Command, Duration, &str) -> Result<Output, GenerationRunnerError<E>>,
    ) -> Result<CompletedProviderBindings, GenerationError<E>> {
        if let Some(generator) = &self.catalog.generator {
            generator.require_compiler(compiler)?;
        }
        Ok(generate_freetype_batch(
            vec![self.admit_freetype_recipe(target_sysroot)?],
            compiler,
            scratch_parent,
            run,
        )?
        .pop()
        .expect("one selected recipe"))
    }

    fn admit_freetype_recipe(
        &self,
        target_sysroot: Option<&Path>,
    ) -> Result<ReadyBindingGeneration, ProviderError> {
        if self.provider() != ModuleLibraryIdentity::FreeType
            || self.kind() != ArtifactKind::StaticArchive
        {
            return Err(ProviderError::new(
                "FreeType generation requires a selected static provider",
            ));
        }
        let ProviderRecipeConfiguration::FreeType(recipe) = &self.configuration().recipe else {
            return Err(ProviderError::new(
                "selected FreeType recipe is inconsistent",
            ));
        };
        if self.catalog.generator.is_some() && target_sysroot.is_none() {
            return Err(ProviderError::new(
                "release FreeType generation requires its explicit build SDK sysroot",
            ));
        }
        let expected = recipe
            .static_configuration
            .get("CMAKE_SYSROOT")
            .filter(|value| !value.is_empty());
        let macos = matches!(
            self.abi(),
            ProviderAbi::MacosX86_64 | ProviderAbi::MacosAarch64
        );
        if (self.abi() != ProviderAbi::current_process()? || (!macos && expected.is_some()))
            && target_sysroot.is_none()
        {
            return Err(ProviderError::new(
                "cross-target or explicit-SDK FreeType generation requires its build sysroot",
            ));
        }
        if let Some(path) = target_sysroot {
            if expected.is_some_and(|id| id.starts_with("path-id:")) {
                return Err(ProviderError::new(
                    "FreeType build receipt records only a sysroot path; rebuild the provider to capture its SDK contents",
                ));
            }
            if !expected.is_some_and(|id| sysroot::is_content_identity(id))
                || expected != Some(&freetype_sysroot_identity(path)?)
            {
                return Err(ProviderError::new(
                    "FreeType generation sysroot does not match the provider build sysroot",
                ));
            }
        }
        Ok(ReadyBindingGeneration {
            provider: self.clone(),
            sysroot: target_sysroot.map(Path::to_owned),
        })
    }
}

// Only the target arguments vary. Keep one captured host program and recipe
// until the last completion is consumed, never across staging batches.
fn generate_freetype_batch<E>(
    ready: Vec<ReadyBindingGeneration>,
    compiler: &Path,
    scratch_parent: &Path,
    mut run: impl FnMut(&mut Command, Duration, &str) -> Result<Output, GenerationRunnerError<E>>,
) -> Result<Vec<CompletedProviderBindings>, GenerationError<E>> {
    let Some(first) = ready.first() else {
        return Ok(Vec::new());
    };
    let catalog = &first.provider.catalog;
    let mut abis = BTreeSet::new();
    for target in &ready {
        if !Arc::ptr_eq(catalog, &target.provider.catalog) {
            return Err(ProviderError::new("FreeType targets must share one catalog").into());
        }
        let abi = target.provider.abi();
        if !abis.insert(abi) {
            return Err(ProviderError::new(format!(
                "duplicate FreeType target {}",
                abi.canonical_name()
            ))
            .into());
        }
    }
    let mut files = OwnedProviderFiles::create(scratch_parent)?;
    let recipe_files = freeze_generator_modules(&mut files, catalog)?;
    let compiler_executable = freeze_generator_compiler(&mut files, catalog, compiler)?;
    let mut child_output = ChildOutputDirectory::create(files.path(Path::new("work")))?;
    // The compiler creates its default .build directory beside the entry
    // source, even with an explicit output path. Keep that within custody.
    let entry = child_output.path.join("entry.jai");
    std::fs::write(&entry, b"#load \"../modules/freetype/generate.jai\";\n")
        .map_err(|error| ProviderError::materialization_io(&entry, error))?;
    let generator_name = host_executable("freetype-generator");
    let mut command = Command::new(compiler_executable);
    command
        .current_dir(files.root())
        .arg("build")
        .arg(&entry)
        .args(["-quiet", "-output_path"])
        .arg(&child_output.path)
        .arg("-import_dir")
        .arg(files.path(Path::new("modules")))
        .arg("-o")
        .arg(&generator_name);
    if let Some(generator) = &catalog.generator {
        generator
            .clean_environment(&mut command)
            .env("CC", &generator.host_cc);
    }
    run_generation_child(
        &mut command,
        Duration::from_secs(900),
        "compile-freetype-generator",
        &mut run,
        catalog,
        &files,
        &mut child_output,
    )?;

    let generated_executable = PathBuf::from("executables").join(&generator_name);
    let work_source = SourceDirectory::open(&child_output.path)?;
    let executable = capture_source(
        &mut files,
        &work_source,
        Path::new(&generator_name),
        generated_executable.clone(),
    )?;
    drop(work_source);
    #[cfg(unix)]
    make_executable(&files.path(&generated_executable))?;
    child_output.cleanup()?;
    // The compiler and each generator invocation had access to the recipe.
    let verify_recipe = |files: &OwnedProviderFiles| -> Result<(), ProviderError> {
        for input in &recipe_files {
            read_verified(files, input)?;
        }
        Ok(())
    };
    verify_recipe(&files)?;
    let mut outputs = Vec::with_capacity(ready.len());
    for target in &ready {
        if !outputs.is_empty() {
            read_verified(&files, &executable)?;
        }
        outputs.push(target.generate(
            &mut files,
            &generated_executable,
            &recipe_files,
            &mut run,
        )?);
        verify_recipe(&files)?;
    }
    // Never expose a previous target's declarations in the next recipe directory.
    for (identity, bytes) in &outputs {
        files.capture_bytes(&identity.output.relative_path, bytes)?;
    }
    let files = Arc::new(files);
    Ok(outputs
        .into_iter()
        .map(|(identity, _)| CompletedProviderBindings {
            catalog: Arc::clone(catalog),
            provider: ModuleLibraryIdentity::FreeType,
            identity,
            files: Arc::clone(&files),
        })
        .collect())
}

// Source-built generators use the same tool selection as setup_source.py.
// Only macOS can discover a native SDK. The freestanding SDK supplies no
// stddef.h or stdarg.h; pair it with the parser's builtin headers too.
fn development_headers<E>(
    abi: ProviderAbi,
    sdk: Option<PathBuf>,
    mut query: impl FnMut(&mut Command, &'static str) -> Result<Vec<u8>, GenerationError<E>>,
) -> Result<[PathBuf; 2], GenerationError<E>> {
    fn directory(label: &str, bytes: Vec<u8>) -> Result<PathBuf, ProviderError> {
        let text = std::str::from_utf8(&bytes).map_err(|error| {
            ProviderError::new(format!("{label}: expected UTF-8 path: {error}"))
        })?;
        Ok(PathBuf::from(
            text.strip_suffix("\r\n")
                .or_else(|| text.strip_suffix('\n'))
                .unwrap_or(text),
        ))
    }
    let sdk = match sdk {
        Some(path) => path,
        None if abi == ProviderAbi::Wasm64 => {
            return Err(ProviderError::new("missing wasm64 provider SDK").into());
        },
        None => directory(
            "xcrun",
            query(
                Command::new("/usr/bin/xcrun").args(["--sdk", "macosx", "--show-sdk-path"]),
                "locate-macos-sdk",
            )?,
        )?,
    };
    if !sdk.is_absolute() || sdk.to_str().is_none() || !input_has_type(&sdk, FileType::is_dir)? {
        return Err(
            ProviderError::new(format!("expected absolute UTF-8 SDK directory: {sdk:?}")).into(),
        );
    }
    let clang = std::env::var_os("JAI_CLANG").unwrap_or_else(|| "clang".into());
    let resources = directory(
        "clang -print-resource-dir",
        query(
            Command::new(clang).arg("-print-resource-dir"),
            "locate-clang-resources",
        )?,
    )?;
    if !resources.is_absolute()
        || !input_has_type(&resources.join("include/stdarg.h"), FileType::is_file)?
    {
        return Err(
            ProviderError::new(format!("missing Clang resource headers: {resources:?}")).into(),
        );
    }
    #[cfg(windows)]
    let sdk = jai_base::io::win32_tool_path(&sdk)
        .map_err(|error| ProviderError::input_io(&sdk, error))?
        .into_owned();
    Ok([sdk, resources])
}

impl ReadyBindingGeneration {
    fn generate<E>(
        &self,
        files: &mut OwnedProviderFiles,
        generated_executable: &Path,
        recipe_files: &[FileIdentity],
        run: &mut impl FnMut(&mut Command, Duration, &str) -> Result<Output, GenerationRunnerError<E>>,
    ) -> Result<(GeneratedBindingsIdentity, Vec<u8>), GenerationError<E>> {
        let provider = &self.provider;
        let output_path = generated_bindings_output(provider.provider(), provider.abi())
            .expect("FreeType has generated bindings");
        let native = PathBuf::from("native").join(provider.abi().canonical_name());
        let archive_relative = native.join(
            provider
                .provider()
                .development_artifact_filename(ArtifactKind::StaticArchive, provider.abi())
                .expect("FreeType has a static archive"),
        );
        let archive = provider
            .build()
            .artifacts
            .iter()
            .find(|artifact| artifact.kind == provider.kind())
            .expect("selected archive");
        let archive_bytes = read_verified(&provider.catalog.files, &archive.file)?;
        files.capture_bytes(&archive_relative, &archive_bytes)?;
        drop(archive_bytes);
        let mut child_output = ChildOutputDirectory::create(files.path(Path::new("work")))?;
        let work_source = SourceDirectory::open(&child_output.path)?;
        let include = provider.header_include_path();
        #[cfg(windows)]
        let include = jai_base::io::win32_tool_path(&include)
            .map_err(|error| ProviderError::input_io(&include, error))?
            .into_owned();
        let mut command = Command::new(files.path(generated_executable));
        command
            .current_dir(files.root())
            .arg(include)
            .arg(files.path(&native))
            .arg(files.path(Path::new("modules/freetype")))
            .arg(
                child_output
                    .path
                    .join(output_path.file_name().expect("generated filename")),
            )
            .arg(provider.abi().canonical_name());
        if let Some(generator) = &provider.catalog.generator {
            // Admission requires an SDK for installed generation. The native
            // recipe cannot query compiler home, so pair the parser with its headers.
            generator
                .clean_environment(&mut command)
                .env("LIBCLANG_PATH", &generator.parser)
                .arg(self.sysroot.as_ref().expect("admitted release SDK"))
                .arg(&generator.resources);
        } else if matches!(
            provider.abi(),
            ProviderAbi::MacosX86_64 | ProviderAbi::MacosAarch64 | ProviderAbi::Wasm64
        ) {
            let sdk = self.sysroot.clone().or_else(|| {
                if provider.abi() == ProviderAbi::Wasm64 {
                    return None;
                }
                std::env::var_os("SDKROOT")
                    .filter(|value| !value.is_empty())
                    .map(PathBuf::from)
            });
            let headers = development_headers(provider.abi(), sdk, |tool, label| {
                run_generation_child(
                    tool,
                    Duration::from_secs(30),
                    label,
                    run,
                    &provider.catalog,
                    files,
                    &mut child_output,
                )
                .map(|output| output.stdout)
            })?;
            if self.sysroot.is_none() {
                // The native fallback must satisfy the same content check as
                // an explicit SDK. Never trust a matching SDK path alone.
                provider.admit_freetype_recipe(Some(&headers[0]))?;
            }
            command.args(headers);
        } else if let Some(sysroot) = &self.sysroot {
            command.arg(sysroot);
        }
        run_generation_child(
            &mut command,
            Duration::from_secs(300),
            "generate-freetype-bindings",
            run,
            &provider.catalog,
            files,
            &mut child_output,
        )?;
        let bytes = work_source.read_regular_file(Path::new(
            output_path.file_name().expect("generated filename"),
        ))?;
        if bytes.is_empty() {
            return Err(
                ProviderError::new("FreeType generation produced empty declarations").into(),
            );
        }
        let output = FileIdentity {
            relative_path: output_path,
            blake3: *blake3::hash(&bytes).as_bytes(),
        };
        drop(work_source);
        child_output.cleanup()?;
        Ok((
            GeneratedBindingsIdentity {
                abi: provider.abi(),
                provider_source_id: provider.build().source_id,
                provider_configuration_id: provider.build().configuration.blake3,
                header_tree_id: header_tree_id(provider.header_tree()),
                recipe_files: recipe_files.to_vec(),
                parsed_sources: Vec::new(),
                output,
            },
            bytes,
        ))
    }
}

fn freeze_generator_modules(
    files: &mut OwnedProviderFiles,
    catalog: &ProviderCatalog,
) -> Result<Vec<FileIdentity>, ProviderError> {
    let modules = SourceDirectory::open(catalog.module_root())?;
    let module_root = Path::new("modules");
    let mut recipe_files = Vec::new();
    let provider = ModuleLibraryIdentity::FreeType;
    for destination in inventory::module_inputs(provider) {
        let relative = destination.strip_prefix(module_root).expect("module input");
        recipe_files.push(capture_source(
            files,
            &modules,
            relative,
            destination.clone(),
        )?);
    }
    if catalog.generator.is_some() {
        // The installed compiler resolves every import from its own modules.
        // Only the provider recipe belongs in the projection.
        return Ok(recipe_files);
    }
    for relative in modules.list_regular_files(Path::new(""))? {
        if relative
            .components()
            .any(|part| part.as_os_str() == "tests")
            || relative
                .extension()
                .is_none_or(|extension| extension != "jai")
            || relative.starts_with(provider.module_name())
        {
            continue;
        }
        let destination = module_root.join(&relative);
        capture_source(files, &modules, &relative, destination)?;
    }
    Ok(recipe_files)
}

fn freeze_generator_compiler(
    files: &mut OwnedProviderFiles,
    catalog: &ProviderCatalog,
    compiler: &Path,
) -> Result<PathBuf, ProviderError> {
    if let Some(generator) = &catalog.generator {
        return Ok(generator.compiler.clone());
    }
    let compiler = compiler
        .canonicalize()
        .map_err(|error| ProviderError::input_io(compiler, error))?;
    let source = SourceDirectory::open(compiler.parent().expect("absolute compiler"))?;
    let destination = PathBuf::from("executables").join(host_executable("compiler"));
    capture_source(
        files,
        &source,
        Path::new(compiler.file_name().expect("compiler filename")),
        destination.clone(),
    )?;
    let executable = files.path(&destination);
    #[cfg(unix)]
    make_executable(&executable)?;
    Ok(executable)
}

fn run_generation_child<E>(
    command: &mut Command,
    timeout: Duration,
    label: &'static str,
    run: &mut impl FnMut(&mut Command, Duration, &str) -> Result<Output, GenerationRunnerError<E>>,
    catalog: &ProviderCatalog,
    files: &OwnedProviderFiles,
    child_output: &mut ChildOutputDirectory,
) -> Result<Output, GenerationError<E>> {
    match run(command, timeout, label) {
        Ok(output) if output.status.success() => Ok(output),
        Ok(output) => Err(GenerationError::Exit { label, output }),
        Err(GenerationRunnerError::Settled(cause)) => Err(GenerationError::Child {
            cause,
            preserved: Vec::new(),
        }),
        Err(GenerationRunnerError::OutcomeUnknown(cause)) => {
            catalog.files.preserve();
            files.preserve();
            child_output.cleanup_on_drop = false;
            Err(GenerationError::Child {
                cause,
                preserved: vec![catalog.files.root().to_owned(), files.root().to_owned()],
            })
        },
    }
}

#[cfg(test)]
#[path = "installation_tests.rs"]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;

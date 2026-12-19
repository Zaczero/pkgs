//! Emitting a certified program through LLVM, then linking it.

use super::*;
mod inspect;
pub use inspect::inspect_native;

/// Result of native emission, retaining any deferred publication until its owner takes it.
#[derive(Debug)]
pub enum NativeBuildResult {
    /// For `NoLink` the artifact describes retained intermediates, not a linked output.
    Completed {
        artifact: NativeBuildArtifact,
        warnings: Vec<DriverDiagnostic>,
    },
    /// Only the owner of the deferred link may finish publication.
    AwaitLink {
        inputs: jai_engine::LinkPlanPublication,
        link: Box<ExternalNativeLink>,
    },
}

impl NativeBuildResult {
    /// Require completion when no metaprogram is available to run a custom link.
    pub fn into_completed_artifact(
        self,
    ) -> Result<(NativeBuildArtifact, Vec<DriverDiagnostic>), DriverError> {
        match self {
            Self::Completed { artifact, warnings } => Ok((artifact, warnings)),
            Self::AwaitLink { .. } => Err(NativeBuildError::link_message(
                "custom link",
                "awaiting external link completion",
            )
            .into()),
        }
    }
}

/// Retains the generated object files and providers until the metaprogram
/// acknowledges its link. Linked outputs are staged until acknowledgment.
/// A custom OBJECT_FILE is instead a published *input* to the guest's command.
#[derive(Debug)]
pub struct ExternalNativeLink {
    protected_sources: Option<jai_session::InvocationSources>,
    generated: GeneratedNativeFiles,
    plan: jai_link::LinkPlan,
    target: jai_semantic_model::TargetSpec,
    staged: Option<PathBuf>,
    dsym: Option<output::DsymPublication>,
    artifact: NativeBuildArtifact,
}
impl ExternalNativeLink {
    /// Validate a successful link. Notify the owner when a staged image reaches
    /// its destination, before any fallible cleanup of intermediate files.
    pub fn finish(mut self, published: impl FnOnce()) -> Result<PathBuf, DriverError> {
        let produced = self.staged.as_ref().unwrap_or(&self.artifact.output);
        let bytes = std::fs::read(produced).map_err(|error| NativeBuildError::Io {
            path: produced.clone(),
            message: error.to_string(),
        })?;
        let invalid_output = |error| {
            NativeBuildError::Link(NativeFailure::new(error).with_context(
                NativeContextFrame::Operation {
                    name: "validating the custom link output".into(),
                },
            ))
        };
        jai_link::validate_snapshot_artifact(
            &bytes,
            self.plan.output_kind,
            &self.target,
            &self.artifact.snapshot_requirements,
        )
        .map_err(|error| invalid_output(jai_link::LinkError::Snapshot(error)))?;
        self.plan
            .compiler_sections
            .validate(&bytes, self.plan.output_kind, &self.target)
            .map_err(invalid_output)?;
        if let Some(staged) = self.staged {
            let mut control = NativeBuildControl {
                protected_sources: self.protected_sources,
                cancellation: None,
                files: self.generated.files.clone(),
            };
            if let Some(dsym) = self.dsym {
                self.artifact.debug_database = dsym.commit(
                    &mut control,
                    &self.plan,
                    &self.artifact.output,
                    &mut self.generated,
                )?;
            } else {
                commit_native_output(
                    &control,
                    &staged,
                    &self.artifact.output,
                    &mut self.generated,
                )?;
            }
            published();
        }
        self.generated.finish()?;
        Ok(self.artifact.output)
    }
}

/// Controls and observations for one emission attempt, independent of the prepared program.
/// The default uses LLVM and publishes directly, without a workspace message pump.
pub struct NativeEmissionContext<'a> {
    pub backend: jai_engine::Backend,
    pub telemetry: Option<&'a jai_telemetry::TelemetryHandle>,
    pub(super) control: NativeBuildControl<'a>,
}

impl Default for NativeEmissionContext<'_> {
    fn default() -> Self {
        Self {
            backend: jai_engine::Backend::LLVM,
            telemetry: None,
            control: NativeBuildControl::default(),
        }
    }
}

impl<'a> NativeEmissionContext<'a> {
    /// Refuse to publish over physical inputs, even after a deferred link.
    pub fn protect_sources(&mut self, sources: jai_session::InvocationSources) {
        self.control.protected_sources = Some(sources);
    }

    /// Use the caller's linker cancellation and publication admission token.
    pub fn with_cancellation(mut self, cancellation: &'a mut jai_link::LinkCancellation) -> Self {
        self.control.cancellation = Some(cancellation);
        self
    }
}

/// A single linker symbol can require inputs from several selected declarations.
/// The platform linker, not visitation order here, resolves the shared symbol.
#[derive(Default)]
struct NativeExternalSymbols<'a> {
    implicit: BTreeSet<&'a str>,
    selected: BTreeMap<&'a str, BTreeMap<&'a jai_semantic_model::ResolvedLibraryRequest, bool>>,
}

impl<'a> NativeExternalSymbols<'a> {
    fn contains(&self, name: &str) -> bool {
        self.selected.contains_key(name) || self.implicit.contains(name)
    }

    fn uses_context_hooks(&self) -> bool {
        jai_runtime_abi::STARTUP_CONTEXT_SYMBOLS
            .into_iter()
            .any(|symbol| self.contains(symbol))
    }

    fn reference(
        &mut self,
        symbol: &'a str,
        library: Option<&'a jai_semantic_model::ResolvedLibraryRequest>,
    ) {
        if let Some(library) = library {
            self.selected
                .entry(symbol)
                .or_default()
                .insert(library, false);
        } else {
            self.implicit.insert(symbol);
        }
    }

    /// Check independently prepared inputs against the certified references.
    /// A match satisfies a demand, but does not consume it: repeated inputs
    /// must remain in link order. Pruned names cannot contribute diagnostics.
    fn retain_inputs(
        &mut self,
        libraries: &mut Vec<LibraryRequirement>,
    ) -> Result<(), NativeBuildError> {
        libraries.retain_mut(|library| {
            library.symbols.retain(|symbol, _| {
                if let Some(satisfied) = self
                    .selected
                    .get_mut(symbol.as_ref())
                    .and_then(|requests| requests.get_mut(&library.identity))
                {
                    *satisfied = true;
                    return true;
                }
                // A file directive can supply an unqualified reference even
                // when a separate use of the same symbol selects a handle.
                library.declaration.is_none() && self.implicit.contains(symbol.as_ref())
            });
            library.link_always() || !library.symbols.is_empty()
        });
        for (symbol, requests) in &self.selected {
            if let Some((library, _)) = requests.iter().find(|&(_, &satisfied)| !satisfied) {
                return Err(NativeBuildError::link_message(
                    "native program",
                    format!(
                        "external symbol `{symbol}` is missing its selected library input `{library}`"
                    ),
                ));
            }
        }
        Ok(())
    }
}

fn publishes_context(graph: &jai_jir::ExecutableGraph) -> bool {
    graph.functions().any(|(_, function)| {
        function.instructions.iter().any(|instruction| {
            matches!(
                instruction.kind,
                jai_jir::InstructionKind::ContextPush { .. }
                    | jai_jir::InstructionKind::ContextRestore { .. }
            )
        })
    })
}

/// A direct executable has no implicit TLS setup. Only an explicit runtime
/// hook reference requires that ABI. Standalone libraries and objects can be
/// called by a host that observes the cell independently of the Jai graph.
fn native_context_support(
    graph: &jai_jir::ExecutableGraph,
    external: &NativeExternalSymbols<'_>,
    direct_executable: bool,
) -> Option<jai_codegen_llvm::NativeHostedStartup> {
    use jai_codegen_llvm::NativeHostedStartup;
    if direct_executable {
        return external
            .uses_context_hooks()
            .then(NativeHostedStartup::direct_context_runtime);
    }
    if external.uses_context_hooks() {
        Some(NativeHostedStartup::context_runtime_only())
    } else {
        publishes_context(graph).then(NativeHostedStartup::context_storage_only)
    }
}

fn require_available_backend(backend: jai_engine::Backend) -> Result<(), DriverError> {
    if backend == jai_engine::Backend::X64 {
        return Err(NativeBuildError::UnsupportedOperation {
            operation: NativeUnsupportedOperation::UnavailableBackend,
            context: Vec::new(),
        }
        .into());
    }
    Ok(())
}

fn native_link_failure(
    error: jai_link::LinkError,
    target_triple: &str,
    link_libraries: &[LibraryRequirement],
) -> DriverError {
    let mut failure = NativeFailure::new(error);
    if !matches!(
        failure.error.primary(),
        jai_link::LinkError::HostCompilerFailed { .. }
            | jai_link::LinkError::HostCompilerSpawn { .. }
    ) {
        failure.context.push(NativeContextFrame::Target {
            triple: target_triple.to_owned(),
        });
    }
    for cause in failure.error.linker_causes() {
        for library in link_libraries {
            let Some(frame) = NativeContextFrame::for_linker_cause(library, cause) else {
                continue;
            };
            // Several handles can name one input. For undefined symbols show
            // that input without claiming a particular alias declared it.
            let input = matches!(frame, NativeContextFrame::ForeignSymbol { .. }).then(|| {
                NativeContextFrame::LinkInput {
                    name: library.identity.to_string(),
                }
            });
            for note in std::iter::once(frame).chain(input) {
                if !failure.context.contains(&note) {
                    failure.context.push(note);
                }
            }
        }
    }
    NativeBuildError::Link(failure).into()
}

/// Privately emitted backend products. Dropping this value abandons the
/// publication; no linker has opened a metaprogram-supplied input yet.
#[must_use]
pub struct StagedNative<'a> {
    output: Emission,
    options: NativeBuildOptions,
    context: NativeEmissionContext<'a>,
}

struct Emission {
    generated: GeneratedNativeFiles,
    artifact: NativeBuildArtifact,
    product: Product,
}

enum Product {
    Module(Vec<u8>),
    NoLink,
    Link {
        plan: Box<jai_link::LinkPlan>,
        libraries: Vec<LibraryRequirement>,
        separate_context: bool,
    },
}

impl StagedNative<'_> {
    /// Real compiler and support objects, live until publication or cancellation.
    pub fn objects(&self) -> (&[PathBuf], &[PathBuf]) {
        let Product::Link { plan, .. } = &self.output.product else {
            return (&[], &[]);
        };
        let runtime = plan
            .startup
            .as_ref()
            .map_or(&[][..], |s| s.objects.as_slice());
        (&plan.objects, runtime)
    }

    /// Use the final destination and link inputs selected after code emission.
    pub fn with_destination(
        mut self,
        path: PathBuf,
        arguments: &[String],
    ) -> Result<Self, DriverError> {
        if let Product::Link { plan, .. } = &self.output.product
            && plan.target.physical() == jai_semantic_model::Target::Wasm64
            && wasm_shared_memory(arguments)
                != wasm_shared_memory(&self.options.additional_linker_arguments)
        {
            return Err(NativeBuildError::link_message(
                "link arguments",
                "--shared-memory cannot change after WebAssembly code emission",
            )
            .into());
        }
        self.options.output = path;
        arguments.clone_into(&mut self.options.additional_linker_arguments);
        Ok(self)
    }

    pub fn destination(&self) -> &Path {
        &self.options.output
    }

    /// Use the final search order. Notify the owner on commit, before cleanup
    /// can fail. A custom object commits here; a deferred image commits in
    /// `ExternalNativeLink::finish`. NoLink never publishes a destination.
    pub fn publish(
        self,
        search_paths: Vec<PathBuf>,
        published: &mut dyn FnMut(),
    ) -> Result<NativeBuildResult, DriverError> {
        let files = self.context.control.files.clone();
        let result = publish_native(
            self.output,
            &self.options,
            self.context,
            search_paths,
            published,
        );
        let mut result = finish_custody_result(result, &files)?;
        if let NativeBuildResult::Completed { warnings, .. } = &mut result {
            *warnings = successful_custody_warnings(&files.take_unprojected());
        }
        Ok(result)
    }
}

// Explicit image placement and static links keep their fixed-address defaults.
fn requires_fixed_image(arg: &str) -> bool {
    if !arg.starts_with('-') {
        return false;
    }
    arg.starts_with("-T")
        || arg.starts_with("-dT")
        || matches!(
            arg.trim_start_matches('-')
                .split('=')
                .next()
                .unwrap_or_default(),
            "no-pie"
                | "script"
                | "default-script"
                | "static"
                | "Bstatic"
                | "dn"
                | "non_shared"
                | "n"
                | "N"
                | "nmagic"
                | "omagic"
                | "image-base"
                | "Ttext"
                | "Tdata"
                | "Tbss"
                | "section-start"
        )
}

fn wasm_shared_memory(arguments: &[String]) -> bool {
    arguments.iter().any(|arg| arg == "--shared-memory")
}

/// Emit target code and retain its private files without entering the linker.
/// Use the same provider inputs in `options` that resolved `prepared.libraries`.
/// The initial output name is a staging hint; publication selects the final path.
pub fn stage_certified_native<'a>(
    prepared: PreparedNativeOutput,
    options: NativeBuildOptions,
    context: NativeEmissionContext<'a>,
) -> Result<StagedNative<'a>, DriverError> {
    let output = finish_custody_result(
        emit_native(prepared, &options, &context, None),
        &context.control.files,
    )?;
    Ok(StagedNative {
        output,
        options,
        context,
    })
}

fn emit_native(
    prepared: PreparedNativeOutput,
    options: &NativeBuildOptions,
    context: &NativeEmissionContext<'_>,
    inspection: Option<inspect::View<'_>>,
) -> Result<Emission, DriverError> {
    // Type presentation descends on the compiler stack. Enter it once before
    // creating thread-local LLVM state, not once for every debug type name.
    let emit = || emit_module(prepared, options, context, inspection);
    if options.debug_format.is_some() {
        jai_base::try_run_on_compiler_stack(emit)?
    } else {
        emit()
    }
}

fn emit_module(
    prepared: PreparedNativeOutput,
    options: &NativeBuildOptions,
    context: &NativeEmissionContext<'_>,
    inspection: Option<inspect::View<'_>>,
) -> Result<Emission, DriverError> {
    let PreparedNativeOutput {
        certified: ref program,
        ref frozen_target,
        startup_plan,
        mut libraries,
        debug_origins,
    } = prepared;
    let telemetry = context.telemetry;
    let control = &context.control;
    require_available_backend(context.backend)?;
    if options.external_link
        && matches!(
            options.output_kind,
            jai_link::OutputKind::NoLink
                | jai_link::OutputKind::LlvmIr
                | jai_link::OutputKind::LlvmBitcode
        )
    {
        return Err(NativeBuildError::link_message(
            "custom link",
            "selected output does not support custom linking",
        )
        .into());
    }
    let native_inputs = program.native_inputs().ok_or_else(|| {
        NativeBuildError::link_message(
            "native executable graph",
            "certified native output has no retained emission inputs",
        )
    })?;
    let emission_names = native_inputs.emission_names();
    let data_image = native_inputs.data_image();
    let global_data = native_inputs.opaque_globals();
    // A reduced module set is sufficient to inspect a program body, but
    // linking that same returning body as a raw process entry is invalid.
    if startup_plan == Some(DriverNativeStartupPlan::MissingRuntime) && inspection.is_none() {
        return Err(NativeBuildError::link_message(
            "native startup",
            "hosted startup requires Runtime_Support or a selected #c_call procedure exporting `main`; for direct startup specify the matching linker entry",
        ).into());
    }
    let startup_name = match (program.root_kind(), startup_plan) {
        (jai_jir::JirRootKind::Program { entry }, Some(_)) => {
            Some(emission_names.get(entry).cloned().ok_or_else(|| {
                NativeBuildError::link_message(
                    "native startup",
                    "the program entry has no emitted name",
                )
            })?)
        },
        (jai_jir::JirRootKind::Program { .. }, None) => {
            return Err(NativeBuildError::link_message(
                "native startup",
                "a Program requires an exact startup plan",
            )
            .into());
        },
        (jai_jir::JirRootKind::Artifact, None) => None,
        (jai_jir::JirRootKind::Artifact, Some(_)) => {
            return Err(NativeBuildError::link_message(
                "native startup",
                "an Artifact cannot select program startup",
            )
            .into());
        },
    };
    if matches!(
        options.output_kind,
        jai_link::OutputKind::Executable | jai_link::OutputKind::PositionIndependentExecutable
    ) && matches!(program.root_kind(), jai_jir::JirRootKind::Artifact)
    {
        return Err(NativeBuildError::link_message(
            "native startup",
            "an executable output requires a Program root",
        )
        .into());
    }
    let direct_entry = startup_plan == Some(DriverNativeStartupPlan::Direct);

    let native_phase =
        telemetry.map(|telemetry| telemetry.begin_phase(jai_telemetry::Phase::NativeCodegen));
    let image = program.image();
    let graph = program.graph();
    let target = image.target();
    let type_infos = image.execution_type_infos();
    if let Some(data_image) = data_image
        && let Some(root) = data_image
            .roots
            .iter()
            .find(|root| image.get_type(root.ty).is_none())
    {
        return Err(NativeBuildError::link_message(
            "semantic image",
            format!(
                "data-image root `{}` has unauthorized type {}",
                root.symbol, root.ty.0
            ),
        )
        .into());
    }
    if !target.same_semantics(frozen_target.semantic()) {
        return Err(NativeBuildError::link_message(
            "semantic image",
            "native semantic image target platform does not match frozen target",
        )
        .into());
    }
    use jai_semantic_model::TargetOs;
    let object_format = target.object_format();
    let mut external = NativeExternalSymbols::default();
    for (symbol, binding) in program.native_external_symbols() {
        external.reference(symbol, binding.map(|binding| binding.library));
    }
    let wasm_final_module = object_format == jai_semantic_model::ObjectFormat::Wasm
        && matches!(
            options.output_kind,
            jai_link::OutputKind::Executable | jai_link::OutputKind::SharedLibrary
        );
    let wasm_shared_memory = object_format == jai_semantic_model::ObjectFormat::Wasm
        && wasm_shared_memory(&options.additional_linker_arguments);
    let wasm_context_needed = target.os() == TargetOs::Wasm
        && (external.uses_context_hooks() || publishes_context(graph));
    let wasm_runtime_provider_needed = wasm_final_module
        && (startup_plan == Some(DriverNativeStartupPlan::RuntimeSupport)
            || wasm_context_needed
            || external.contains(jai_runtime_abi::WASM_HEAP_LOCK_SYMBOL)
            || external.contains(jai_runtime_abi::WASM_HEAP_UNLOCK_SYMBOL));
    external.retain_inputs(&mut libraries)?;
    // The seal requires one ordered emission name per executable body.
    let body_count = native_inputs.body_order().len();
    let mut source_documents = None;
    let mut debug_sources = Vec::new();
    let mut debug_documents = Vec::new();
    let prepared_debug = if options.debug_format.is_some() {
        let parent = options
            .output
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)
            .map_err(|error| output::staging_error(&options.output, parent, error))?;
        let (mut owner, _) = GeneratedNativeFiles::create(parent, "debug", "sources", false)
            .map_err(|error| output::staging_error(&options.output, parent, error))?;
        owner.files = control.files.clone();
        let prepared = jai_jir::PreparedNativeDebug::new(program, options.debug_for_expansions)
            .map_err(|message| NativeBuildError::link_message("debug source", message))?;
        let positions = prepared
            .positions()
            .chain(
                graph
                    .functions()
                    .filter(|(_, function)| function.flags.debug)
                    .flat_map(|(_, function)| {
                        function.debug_definition.iter().chain(
                            function
                                .debug_globals
                                .iter()
                                .map(|global| &global.declared_at),
                        )
                    }),
            )
            .chain(
                native_inputs
                    .debug_globals()
                    .iter()
                    .map(|global| &global.declared_at),
            )
            .collect::<Vec<_>>();
        let view = jai_jir::DebugSourceView::new(
            positions
                .iter()
                .filter_map(|position| position.context().cloned()),
            &debug_origins,
        )
        .map_err(|error| NativeBuildError::link_message("debug source", error.to_string()))?;
        let snapshots = if positions.is_empty() {
            Vec::new()
        } else {
            view.snapshots(positions).map_err(|error| {
                NativeBuildError::link_message("debug source", error.to_string())
            })?
        };
        for snapshot in snapshots {
            let logical_path = jai_base::path_from_string(&snapshot.source.path);
            // Keep editor breakpoints bound to the authored file. Only generated
            // inputs need a compiler-owned, immutable copy next to the output.
            let path = match snapshot.source.kind {
                jai_base::SourceKind::Physical => logical_path,
                jai_base::SourceKind::Generated => {
                    let name = logical_path
                        .file_name()
                        .unwrap_or_else(|| std::ffi::OsStr::new("source.jai"));
                    owner.prepare_debug_document(parent, name, &snapshot.source.source)?
                },
            };
            // Prepare the name once, before partitioning. The custody owner
            // retains its canonical path, not this external-tool spelling.
            #[cfg(windows)]
            // File listings need the authored path, not a PDB's absolute path.
            let path = if options.debug_format == Some(jai_codegen_llvm::DebugFormat::CodeView)
                && !matches!(inspection, Some(inspect::View::Assembly(..)))
            {
                let absolute =
                    std::path::absolute(&path).map_err(|error| NativeBuildError::Io {
                        path: path.clone(),
                        message: error.to_string(),
                    })?;
                jai_base::io::win32_tool_path(&absolute).map_err(|error| NativeBuildError::Io {
                    path: path.clone(),
                    message: format!("CodeView source: {error}; use an ordinary Windows path or -no_debug_info"),
                })?.into_owned()
            } else {
                path
            };
            if snapshot.source.kind == jai_base::SourceKind::Generated {
                debug_sources.push(DebugSourceArtifact {
                    source: snapshot.identity(),
                    logical_name: snapshot.source.path.clone(),
                    path: path.clone(),
                });
            }
            debug_documents.push(jai_base::DebugSourceDocument {
                source: snapshot,
                path,
            });
        }
        source_documents = Some(owner);
        Some(prepared)
    } else {
        None
    };
    let llvm_codegen_options = options.llvm_codegen_options(frozen_target.physical(), startup_plan);
    let llvm_toolchain = jai_codegen_llvm::LlvmToolchain::new(options.command_line.clone());
    let cgu = options.cgu_options(body_count, &llvm_codegen_options);
    let emit_llvm_module = inspection.is_some()
        || body_count != 0
        || data_image.is_some()
        || !global_data.is_empty()
        || !native_inputs.compiler_sections().is_empty()
        || options.output_bitcode
        || options.output_bitcode_before_optimizations
        || options.output_llvm_ir
        || options.output_llvm_ir_before_optimizations
        || matches!(
            options.output_kind,
            jai_link::OutputKind::LlvmIr
                | jai_link::OutputKind::LlvmBitcode
                | jai_link::OutputKind::Relocatable
        );
    let executable_output = matches!(
        options.output_kind,
        jai_link::OutputKind::Executable | jai_link::OutputKind::PositionIndependentExecutable
    );
    let windows_wmain = executable_output
        && target.os() == jai_semantic_model::TargetOs::Windows
        && startup_plan == Some(DriverNativeStartupPlan::RuntimeSupport);
    let startup_needed = executable_output
        && match target.os() {
            TargetOs::Windows if frozen_target.standalone_coff() => false,
            TargetOs::Linux | TargetOs::Macos | TargetOs::Windows => matches!(
                startup_plan,
                Some(DriverNativeStartupPlan::RuntimeSupport | DriverNativeStartupPlan::AuthoredC)
            ),
            TargetOs::Wasm => startup_plan == Some(DriverNativeStartupPlan::RuntimeSupport),
        };
    let mut standalone_native_support =
        if !startup_needed && target.os() != TargetOs::Wasm && !frozen_target.standalone_coff() {
            native_context_support(graph, &external, direct_entry && executable_output)
        } else {
            None
        };
    let mut wasm_startup = jai_codegen_llvm::WasmHostedStartup::new();
    if wasm_shared_memory {
        wasm_startup = wasm_startup.with_shared_memory_context();
    }
    let context_publication = if wasm_context_needed {
        wasm_startup.context_publication()
    } else if let Some(support) = &standalone_native_support {
        support.context_publication()
    } else if startup_needed {
        jai_codegen_llvm::ContextPublication::ExecutableCell
    } else {
        jai_codegen_llvm::ContextPublication::LexicalOnly
    };
    let emitter = if emit_llvm_module {
        let emitter = jai_codegen_llvm::LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            frozen_target,
        );
        let emitter = if let Some(type_infos) = type_infos {
            emitter.with_type_infos(type_infos)
        } else {
            emitter
        }
        .with_windows_wmain(windows_wmain)
        .with_bulk_memory(match target.os() {
            TargetOs::Wasm => !llvm_codegen_options
                .target_features
                .as_deref()
                .is_some_and(|features| features.split(',').any(|f| f == "-bulk-memory")),
            // Never lower a replacement memory routine to a call to itself.
            TargetOs::Linux | TargetOs::Macos | TargetOs::Windows => {
                !frozen_target.standalone_coff()
                    && (startup_needed
                        || matches!(
                            options.output_kind,
                            jai_link::OutputKind::SharedLibrary | jai_link::OutputKind::Relocatable
                        ))
                    && !native_inputs.exports().iter().any(|export| {
                        matches!(
                            export.exported_symbol.as_str(),
                            "memcpy" | "memset" | "memmove"
                        )
                    })
            },
        })
        .with_disable_redzone(options.passes.disable_redzone)
        .with_poison_uninitialized(options.poison_uninitialized)
        .with_debug_for_expansions(options.debug_for_expansions)
        .with_optimization(&llvm_codegen_options)
        .with_debug_origins(debug_origins)
        .with_cast_bounds_check(options.cast_bounds_check)
        .with_array_bounds_check(options.array_bounds_check)
        .with_arithmetic_overflow_check(options.arithmetic_overflow_check)
        .with_null_pointer_check(options.null_pointer_check);
        let emitter = emitter
            .with_debug_format(options.debug_format)
            .map_err(NativeBuildError::codegen)?
            .with_context_publication(context_publication)
            .with_debug_documents(debug_documents)
            .map_err(NativeBuildError::codegen)?;
        let emitter = if options.debug_format.is_some()
            && options.output_kind != jai_link::OutputKind::LlvmIr
        {
            emitter
                .with_loaded_llvm_debug_producer()
                .map_err(NativeBuildError::codegen)?
        } else {
            emitter
        };
        Some(emitter)
    } else {
        None
    };
    if emit_llvm_module && jai_base::BuildCounters::is_active() {
        jai_base::BuildCounters::with_current_phase(jai_base::BuildPhase::NativeLowering, || {
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::EmittedBodies,
                body_count as u64,
            );
            let emitted_specializations = graph
                .functions()
                .filter(|(key, _)| key.identity().specialization.is_some())
                .count();
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::EmittedSpecializations,
                emitted_specializations as u64,
            );
        });
    }
    if let Some(phase) = native_phase.as_ref() {
        phase.add_metric(jai_telemetry::Metric::LlvmFunctions, body_count as u64);
    }
    let output = options.output.clone();
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|error| output::staging_error(&options.output, parent, error))?;
    let intermediate = options
        .intermediate_directory
        .clone()
        .unwrap_or_else(|| parent.to_owned());
    std::fs::create_dir_all(&intermediate)
        .map_err(|error| output::staging_error(&options.output, &intermediate, error))?;
    let stem = output
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("jai_program");
    let (mut generated, generated_directory) =
        GeneratedNativeFiles::create(&intermediate, stem, "build", options.keep_intermediates)
            .map_err(|error| output::staging_error(&options.output, &intermediate, error))?;
    generated.files = control.files.clone();
    if let Some(owner) = source_documents {
        generated.add(owner)?;
    }
    let artifact_kind = if options.debug_format.is_some() {
        GeneratedFileKind::DebugArtifact
    } else {
        GeneratedFileKind::Auxiliary
    };
    let llvm_ir = generated.path(&generated_directory, "module.ll", artifact_kind)?;
    let object = generated.path(&generated_directory, "module.o", artifact_kind)?;
    let startup_object = generated.path(
        &generated_directory,
        "startup.o",
        GeneratedFileKind::Auxiliary,
    )?;
    let mut dumps = Vec::new();
    for (enabled, name, format, stage) in [
        (
            options.output_llvm_ir_before_optimizations,
            "module.before.ll",
            jai_codegen_llvm::LlvmDumpFormat::Ir,
            jai_codegen_llvm::LlvmDumpStage::BeforeOptimization,
        ),
        (
            options.output_llvm_ir,
            "module.ll",
            jai_codegen_llvm::LlvmDumpFormat::Ir,
            jai_codegen_llvm::LlvmDumpStage::AfterOptimization,
        ),
        (
            options.output_bitcode_before_optimizations,
            "module.before.bc",
            jai_codegen_llvm::LlvmDumpFormat::Bitcode,
            jai_codegen_llvm::LlvmDumpStage::BeforeOptimization,
        ),
        (
            options.output_bitcode,
            "module.bc",
            jai_codegen_llvm::LlvmDumpFormat::Bitcode,
            jai_codegen_llvm::LlvmDumpStage::AfterOptimization,
        ),
    ] {
        if enabled {
            let path = if name == "module.ll" {
                llvm_ir.clone()
            } else {
                generated.path(&generated_directory, name, artifact_kind)?
            };
            dumps.push(jai_codegen_llvm::LlvmDumpRequest {
                path,
                format,
                stage,
            });
        }
    }
    let bitcode_dump = dumps
        .iter()
        .rev()
        .find(|dump| dump.format == jai_codegen_llvm::LlvmDumpFormat::Bitcode)
        .map(|dump| dump.path.clone());
    let format = match (inspection, options.output_kind) {
        (Some(inspect::View::Assembly(path, mode)), _) => {
            jai_codegen_llvm::LlvmOutputFormat::SourceAssembly(path, mode)
        },
        (_, jai_link::OutputKind::LlvmIr) => jai_codegen_llvm::LlvmOutputFormat::Ir,
        (_, jai_link::OutputKind::LlvmBitcode) => jai_codegen_llvm::LlvmOutputFormat::Bitcode,
        _ => jai_codegen_llvm::LlvmOutputFormat::Object,
    };
    if options.keep_intermediates
        && format != jai_codegen_llvm::LlvmOutputFormat::Ir
        && !options.output_llvm_ir
    {
        dumps.push(jai_codegen_llvm::LlvmDumpRequest {
            path: llvm_ir.clone(),
            format: jai_codegen_llvm::LlvmDumpFormat::Ir,
            stage: jai_codegen_llvm::LlvmDumpStage::BeforeOptimization,
        });
    }
    let compiler_sections =
        jai_link::CompilerSections::from_inputs(native_inputs.compiler_sections(), global_data)
            .map_err(NativeBuildError::link)?;
    let mut snapshot_requirements = Vec::new();
    let mut object_bytes = Vec::new();
    let mut inspected_module = None;
    if let Some(mut emitter) = emitter {
        if let Some(inspect::View::Procedure(view)) = inspection {
            inspected_module = Some(
                llvm_toolchain
                    .inspect_unit(
                        &mut emitter,
                        program,
                        &llvm_codegen_options,
                        cgu,
                        prepared_debug.as_ref(),
                        view,
                    )
                    .map_err(NativeBuildError::codegen)?,
            );
        } else if cgu.jobs > 1 && inspection.is_none() {
            let compiled = llvm_toolchain
                .compile_certified_program_cgus_with_debug(
                    &mut emitter,
                    program,
                    &llvm_codegen_options,
                    cgu,
                    prepared_debug.as_ref(),
                )
                .map_err(NativeBuildError::codegen)?;
            snapshot_requirements = compiled.snapshot_requirements;
            object_bytes = compiled.objects;
        } else {
            use jai_codegen_llvm::LlvmOutputFormat::{Bitcode, Ir};
            // COFF and Mach-O lack our ELF partial-link step. Join the provider
            // before emitting their single relocatable object, as for IR/bitcode.
            // Linked images keep one separate provider across all codegen units.
            let support = if matches!(format, Ir | Bitcode)
                || (options.output_kind == jai_link::OutputKind::Relocatable
                    && matches!(target.os(), TargetOs::Windows | TargetOs::Macos))
            {
                standalone_native_support.take()
            } else {
                None
            };
            let (bytes, requirements) = llvm_toolchain
                .compile_certified_program_with_debug(
                    &mut emitter,
                    program,
                    &llvm_codegen_options,
                    jai_codegen_llvm::NativeModuleOutput {
                        format,
                        dumps: &dumps,
                        native_support: support.as_ref(),
                    },
                    prepared_debug.as_ref(),
                )
                .map_err(NativeBuildError::codegen)?;
            snapshot_requirements = requirements;
            if format == jai_codegen_llvm::LlvmOutputFormat::Object {
                object_bytes.push(bytes);
            } else {
                inspected_module = Some(bytes);
            }
        }
    }
    drop(prepared_debug);
    let mut fragments = Vec::with_capacity(object_bytes.len());
    let split_objects = object_bytes.len() > 1;
    let linked_elf_debug = object_format == jai_semantic_model::ObjectFormat::Elf
        && options.debug_format.is_some()
        && !options.external_link
        && (executable_output || options.output_kind == jai_link::OutputKind::SharedLibrary);
    for (index, mut bytes) in object_bytes.into_iter().enumerate() {
        if linked_elf_debug {
            jai_link::exclude_elf_debug_index(&mut bytes).map_err(NativeBuildError::link)?;
        }
        let requirements = if index == 0 {
            compiler_sections
                .validate(&bytes, jai_link::OutputKind::Relocatable, target)
                .map_err(NativeBuildError::link)?;
            snapshot_requirements.as_slice()
        } else {
            &[]
        };
        jai_link::validate_snapshot_object(&bytes, requirements)
            .map_err(|error| NativeBuildError::link(jai_link::LinkError::Snapshot(error)))?;
        let path = if split_objects {
            generated.path(&generated_directory, format!("cgu{index}.o"), artifact_kind)?
        } else {
            object.clone()
        };
        std::fs::write(&path, bytes).map_err(|error| NativeBuildError::Io {
            path: path.clone(),
            message: error.to_string(),
        })?;
        fragments.push(path);
    }
    let mut artifact = NativeBuildArtifact {
        output,
        import_library: None,
        debug_database: None,
        llvm_ir: None,
        object: None,
        startup_object: None,
        bitcode: bitcode_dump,
        intermediates: Vec::new(),
        keep_intermediates: options.keep_intermediates,
        debug_sources,
        snapshot_requirements,
    };
    if let Some(bytes) = inspected_module {
        return Ok(Emission {
            generated,
            artifact,
            product: Product::Module(bytes),
        });
    }
    let retained = options.keep_intermediates && emit_llvm_module;
    artifact.llvm_ir = retained.then_some(llvm_ir);
    artifact.object = retained.then_some(object);
    if options.output_kind == jai_link::OutputKind::NoLink {
        return Ok(Emission {
            generated,
            artifact,
            product: Product::NoLink,
        });
    }
    let direct_context_storage_needed =
        standalone_native_support.is_some() || (wasm_runtime_provider_needed && !startup_needed);
    let startup_object_needed = startup_needed || direct_context_storage_needed;
    let startup_codegen = super::options::startup_codegen_options(
        llvm_codegen_options,
        target.os(),
        wasm_shared_memory,
    );
    let startup_bytes = if target.os() == TargetOs::Wasm && wasm_runtime_provider_needed {
        Some(
            wasm_startup
                .compile_object(&llvm_toolchain, frozen_target, &startup_codegen)
                .map_err(NativeBuildError::codegen)?,
        )
    } else if startup_needed {
        let mut startup = jai_codegen_llvm::NativeHostedStartup::for_external_main();
        if !external.uses_context_hooks() && !publishes_context(graph) {
            startup = startup.without_context_runtime();
        }
        Some(
            startup
                .compile_object(&llvm_toolchain, frozen_target, &startup_codegen)
                .map_err(NativeBuildError::codegen)?,
        )
    } else {
        standalone_native_support
            .as_ref()
            .map(|support| support.compile_object(&llvm_toolchain, frozen_target, &startup_codegen))
            .transpose()
            .map_err(NativeBuildError::codegen)?
    };
    if let Some(startup_bytes) = startup_bytes {
        std::fs::write(&startup_object, startup_bytes).map_err(|error| NativeBuildError::Io {
            path: startup_object.clone(),
            message: error.to_string(),
        })?;
    }
    if options.keep_intermediates && startup_object_needed {
        artifact.startup_object = Some(startup_object.clone());
    }
    let mut compiler_objects = fragments;
    if direct_context_storage_needed {
        compiler_objects.push(startup_object.clone());
    }
    let kind = options.planned_output_kind(frozen_target.physical(), startup_plan);
    let mut plan = jai_link::LinkPlan::new(kind, &artifact.output, frozen_target.clone())
        .with_snapshot_publication(*target, artifact.snapshot_requirements.clone())
        .with_exports(
            native_inputs
                .exports()
                .iter()
                .map(|export| export.exported_symbol.as_str())
                .filter(|&symbol| !windows_wmain || symbol != "main"),
        );
    let globals = native_inputs
        .global_exports()
        .iter()
        .map(|export| export.exported_symbol.clone());
    // Only the built-in PE image link needs DATA import records. Objects,
    // archives and custom-link handoffs retain their ordinary symbol list.
    if target.os() == TargetOs::Windows
        && !options.external_link
        && (executable_output || kind == jai_link::OutputKind::SharedLibrary)
    {
        plan.exported_data.extend(globals);
    } else {
        plan.exported_symbols.extend(globals);
    }
    plan.compiler_sections = compiler_sections;
    plan.objects = compiler_objects;
    // A program that asked for no debug information of its own has no use for
    // the runtime's, which is the larger part of what a small program links.
    plan.keep_debug_info = options.debug_format.is_some();
    if startup_needed {
        let mut startup_plan = jai_link::StartupPlan::c_runtime();
        startup_plan.objects.push(startup_object);
        plan.startup = Some(startup_plan);
    } else if executable_output && direct_entry {
        // A declared entry starts the image itself, without the C runtime.
        plan.startup = Some(jai_link::StartupPlan::new(
            startup_name.as_deref().ok_or_else(|| {
                NativeBuildError::link_message(
                    "native startup",
                    "direct startup has no retained Program entry",
                )
            })?,
        ));
    }
    // Runtime_Support references e.g. kernel32 even for a standalone export.
    // Leave those references in the objects for the final image link. Do not
    // drop forced inputs: the archive plan must diagnose them.
    if kind == jai_link::OutputKind::StaticArchive && !options.external_link {
        libraries.retain(|library| {
            library.link_always() || !plan.is_msvc_default_library(&library.identity)
        });
    }
    Ok(Emission {
        generated,
        artifact,
        product: Product::Link {
            plan: Box::new(plan),
            libraries,
            separate_context: direct_context_storage_needed,
        },
    })
}

fn publish_native(
    emission: Emission,
    options: &NativeBuildOptions,
    context: NativeEmissionContext<'_>,
    search_paths: Vec<PathBuf>,
    published: &mut dyn FnMut(),
) -> Result<NativeBuildResult, DriverError> {
    let NativeEmissionContext {
        telemetry,
        mut control,
        ..
    } = context;
    let Emission {
        mut generated,
        mut artifact,
        product,
    } = emission;
    let output = &options.output;
    artifact.output.clone_from(output);
    if matches!(product, Product::NoLink) {
        let _completion = admit_native_publication(&control)?;
        if options.keep_intermediates {
            generated.validate_debug_documents()?;
            generated.publish_debug_documents();
        } else {
            artifact.debug_sources.clear();
        }
        return complete_emission(generated, artifact);
    }
    let mut committed = |generated, artifact| {
        published();
        complete_emission(generated, artifact)
    };
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|error| output::staging_error(&options.output, parent, error))?;
    let stem = output
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("jai_program");
    let (output_owner, output_directory) =
        GeneratedNativeFiles::create(parent, stem, "output", options.keep_intermediates)
            .map_err(|error| output::staging_error(&options.output, parent, error))?;
    generated.add(output_owner)?;
    let staged_output = generated.path(
        &output_directory,
        output
            .file_name()
            .unwrap_or_else(|| std::ffi::OsStr::new("output")),
        if options.debug_format.is_some() {
            GeneratedFileKind::DebugArtifact
        } else {
            GeneratedFileKind::Auxiliary
        },
    )?;
    let (mut plan, link_libraries, separate_context) = match product {
        Product::NoLink => unreachable!(),
        Product::Module(bytes) => {
            std::fs::write(&staged_output, bytes).map_err(|error| NativeBuildError::Io {
                path: staged_output.clone(),
                message: error.to_string(),
            })?;
            commit_native_output(&control, &staged_output, output, &mut generated)?;
            if options.output_kind == jai_link::OutputKind::LlvmIr {
                artifact.llvm_ir = Some(output.clone());
            } else {
                artifact.bitcode = Some(output.clone());
            }
            return committed(generated, artifact);
        },
        Product::Link {
            plan,
            libraries,
            separate_context,
        } => (*plan, libraries, separate_context),
    };
    let target = *plan.target.semantic();
    let snapshot_requirements = &artifact.snapshot_requirements;
    let relocatable_context_support =
        options.output_kind == jai_link::OutputKind::Relocatable && separate_context;
    let linux_relocatable_context_support =
        relocatable_context_support && target.os() == jai_semantic_model::TargetOs::Linux;
    if options.output_kind == jai_link::OutputKind::Relocatable && !relocatable_context_support {
        if plan.objects.is_empty() {
            return Err(NativeBuildError::UnsupportedOperation {
                operation: NativeUnsupportedOperation::EmptyObjectFragments,
                context: Vec::new(),
            }
            .into());
        }
        let [fragment] = plan.objects.as_slice() else {
            unreachable!("relocatable output requests monolithic LLVM emission");
        };
        std::fs::copy(fragment, &staged_output).map_err(|error| NativeBuildError::Io {
            path: staged_output.clone(),
            message: error.to_string(),
        })?;
        let object_bytes = std::fs::read(&staged_output).map_err(|error| NativeBuildError::Io {
            path: staged_output.clone(),
            message: error.to_string(),
        })?;
        plan.compiler_sections
            .validate(&object_bytes, options.output_kind, &target)
            .map_err(NativeBuildError::link)?;
        jai_link::validate_snapshot_object(&object_bytes, snapshot_requirements)
            .map_err(|error| NativeBuildError::link(jai_link::LinkError::Snapshot(error)))?;
        plan.objects = vec![staged_output.clone()];
    }
    plan.output_path = if options.output_kind == jai_link::OutputKind::Relocatable
        && !relocatable_context_support
    {
        output.clone()
    } else {
        staged_output.clone()
    };
    // Decide after PRE_WRITE, when a metaprogram may have added a script.
    if options.output_kind == jai_link::OutputKind::Executable
        && plan.output_kind == jai_link::OutputKind::PositionIndependentExecutable
        && options
            .additional_linker_arguments
            .iter()
            .any(|arg| requires_fixed_image(arg))
    {
        plan.output_kind = jai_link::OutputKind::Executable;
    }
    // Workspace directories also serve raw inputs with no foreign declaration.
    // Only the built-in archiver has no use for a library search path.
    if plan.output_kind != jai_link::OutputKind::StaticArchive || options.external_link {
        plan.search_paths = search_paths;
    }
    plan.raw_args.extend(
        options
            .additional_linker_arguments
            .iter()
            .map(std::ffi::OsString::from),
    );
    for library in &link_libraries {
        let result = append_resolved_library_request(
            &mut plan,
            &library.identity,
            options.provider_inputs(),
        );
        result.map_err(|error| match error {
            NativeBuildError::Link(failure) => {
                NativeBuildError::Link(failure.with_context(NativeContextFrame::library(library)))
            },
            error => error,
        })?;
    }
    let pe = if options.external_link {
        None
    } else {
        output::PePublication::stage(&mut plan, output, &mut generated)?
    };
    plan.validate().map_err(NativeBuildError::link)?;
    let target_triple = plan.target.codegen_triple();
    let linker = native_linker(options);
    if linux_relocatable_context_support {
        let mut compiler_plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Relocatable,
            &staged_output,
            plan.target.clone(),
        )
        .with_snapshot_publication(target, snapshot_requirements.clone());
        compiler_plan
            .compiler_sections
            .clone_from(&plan.compiler_sections);
        compiler_plan.objects.clone_from(&plan.objects);
        compiler_plan.keep_debug_info = options.debug_format.is_some();
        compiler_plan.validate().map_err(NativeBuildError::link)?;

        link_with_telemetry(
            linker
                .prepare(&compiler_plan)
                .map_err(NativeBuildError::link)?,
            telemetry,
            control.reborrow(),
        )
        .map_err(|error| native_link_failure(error, target_triple, &[]))?;

        plan.objects = vec![staged_output.clone()];
        plan.validate().map_err(NativeBuildError::link)?;
    }
    // Dynamic linkage is resolved by the linker from the complete input plan.
    // In particular, a library identity is not evidence that its resolved
    // input contributes a dynamic dependency.
    let prepared = linker.prepare(&plan).map_err(NativeBuildError::link)?;
    let dsym = output::DsymPublication::for_link(&prepared);
    if options.external_link {
        let (entry_symbol, dynamic_linker) = plan
            .startup
            .as_ref()
            .map(|startup| {
                (
                    // Empty for the C runtime's own start, which a custom link
                    // command's toolchain supplies with its crt objects.
                    startup.entry_symbol.clone().unwrap_or_default(),
                    startup
                        .dynamic_linker
                        .as_ref()
                        .map(|path| jai_base::path_to_bytes(path)),
                )
            })
            .unwrap_or_default();
        // A custom link command gets the compiler's archives the image needs,
        // since only the built-in link adds them itself.
        let runtime = prepared.runtime_inputs();
        let mut publication = jai_engine::LinkPlanPublication {
            output_path: jai_base::path_to_bytes(&plan.output_path),
            compiler_objects: plan
                .objects
                .iter()
                .map(|path| jai_base::path_to_bytes(path))
                .collect(),
            runtime_objects: plan
                .startup
                .as_ref()
                .into_iter()
                .flat_map(|startup| startup.objects.iter())
                .map(|path| jai_base::path_to_bytes(path))
                .collect(),
            search_paths: plan
                .search_paths
                .iter()
                .map(|path| jai_base::path_to_bytes(path))
                .collect(),
            archive_inputs: plan
                .archive_inputs
                .iter()
                .map(jai_link::ArchiveInput::path)
                .chain(runtime.archives.iter().map(PathBuf::as_path))
                .map(jai_base::path_to_bytes)
                .collect(),
            libraries: plan
                .libraries
                .iter()
                .chain(&runtime.libraries)
                .cloned()
                .collect(),
            entry_symbol,
            dynamic_linker,
        };
        let staged = if plan.target.delivery() == jai_semantic_model::TargetDelivery::CustomObject {
            // The guest may name this object directly and write an unrelated
            // image. Publish the validated object before handing over control.
            commit_native_output(&control, &staged_output, output, &mut generated)?;
            published();
            publication.output_path = jai_base::path_to_bytes(output);
            publication.compiler_objects = vec![publication.output_path.clone()];
            None
        } else {
            generated.validate_debug_documents()?;
            Some(staged_output)
        };
        artifact.object = None;
        artifact.llvm_ir = None;
        artifact.startup_object = None;
        let external = ExternalNativeLink {
            protected_sources: control.protected_sources,
            generated,
            plan,
            target,
            staged,
            dsym,
            artifact,
        };
        return Ok(NativeBuildResult::AwaitLink {
            inputs: publication,
            link: Box::new(external),
        });
    }

    if options.output_kind == jai_link::OutputKind::Relocatable
        && (linux_relocatable_context_support || !relocatable_context_support)
    {
        artifact.llvm_ir = None;
        artifact.object = Some(output.clone());
        artifact.startup_object = None;
    } else {
        let publication = pe.map(|pe| (pe, output::link_inputs(&prepared)));
        link_with_telemetry(prepared, telemetry, control.reborrow())
            .map_err(|error| native_link_failure(error, target_triple, &link_libraries))?;
        if let Some(dsym) = dsym {
            artifact.debug_database = dsym.commit(&mut control, &plan, output, &mut generated)?;
            return committed(generated, artifact);
        }
        if let Some((pe, inputs)) = publication {
            pe.commit(&control, &inputs, &staged_output, output, &mut generated)?;
            artifact.import_library = pe.import_library;
            artifact.debug_database = pe.debug_database;
            return committed(generated, artifact);
        }
    }
    commit_native_output(&control, &staged_output, output, &mut generated)?;
    committed(generated, artifact)
}

fn complete_emission(
    generated: GeneratedNativeFiles,
    mut artifact: NativeBuildArtifact,
) -> Result<NativeBuildResult, DriverError> {
    artifact.intermediates = generated.finish()?;
    Ok(NativeBuildResult::Completed {
        artifact,
        warnings: Vec::new(),
    })
}

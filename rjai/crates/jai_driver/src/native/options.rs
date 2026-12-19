//! Native build options and their derivation from workspace `Build_Options`.

use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeBuildOptions {
    pub output: PathBuf,
    /// Limit concurrent LLVM codegen units. None uses the session default.
    pub codegen_jobs: Option<std::num::NonZeroU8>,
    provider_inputs: std::sync::Arc<jai_module_libraries::ProviderInputs>,
    pub output_kind: jai_link::OutputKind,
    /// Pause at a real linker plan instead of invoking the built-in linker.
    pub external_link: bool,
    pub intermediate_directory: Option<PathBuf>,
    pub linker: Option<PathBuf>,
    /// Additional linker arguments owned by the workspace/build caller.
    /// Typed startup, object, and output arguments remain compiler-owned.
    pub additional_linker_arguments: Vec<String>,
    pub keep_intermediates: bool,
    pub output_bitcode: bool,
    pub output_bitcode_before_optimizations: bool,
    pub output_llvm_ir: bool,
    pub output_llvm_ir_before_optimizations: bool,
    /// LLVM pass/code-generation levels selected by the workspace.
    pub optimization_level: jai_codegen_llvm::CodeGenLevel,
    pub passes: jai_codegen_llvm::PassOptions,
    /// Optional LLVM target tuning applied to the in-process target machine.
    pub target_system_triple: Option<String>,
    pub target_system_cpu: Option<String>,
    pub target_system_features: Option<String>,
    pub verify_input: bool,
    pub command_line: Vec<String>,
    pub poison_uninitialized: bool,
    /// Use PIE for ordinary hosted Linux executables unless linker inputs opt out.
    pub default_pie: bool,
    pub debug_format: Option<jai_codegen_llvm::DebugFormat>,
    pub debug_for_expansions: bool,
    /// How backend-emitted checked numeric casts report range loss.
    pub cast_bounds_check: jai_engine::RuntimeCheckMode,
    /// Whether backend-emitted dynamic array/index accesses trap on bounds loss.
    pub array_bounds_check: bool,
    /// How backend-emitted checked integer arithmetic handles overflow.
    pub arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    /// Whether backend-emitted null checks trap on null pointers.
    pub null_pointer_check: bool,
    /// ISA features available to native `#asm` blocks. SSE2 is baseline;
    /// stronger features are opt-in for deterministic cross-host builds.
    pub x86_features: BTreeSet<String>,
}

impl NativeBuildOptions {
    pub fn new(output: impl Into<PathBuf>) -> Self {
        Self {
            output: output.into(),
            codegen_jobs: None,
            provider_inputs: jai_module_libraries::ProviderInputs::external_only(),
            output_kind: jai_link::OutputKind::Executable,
            external_link: false,
            intermediate_directory: None,
            linker: None,
            additional_linker_arguments: Vec::new(),
            keep_intermediates: false,
            output_bitcode: false,
            output_bitcode_before_optimizations: false,
            output_llvm_ir: false,
            output_llvm_ir_before_optimizations: false,
            optimization_level: jai_codegen_llvm::CodeGenLevel::None,
            passes: jai_codegen_llvm::PassOptions {
                function_sections: true,
                ..Default::default()
            },
            target_system_triple: None,
            target_system_cpu: None,
            target_system_features: None,
            verify_input: false,
            command_line: Vec::new(),
            poison_uninitialized: false,
            default_pie: true,
            debug_format: None,
            debug_for_expansions: false,
            cast_bounds_check: jai_engine::RuntimeCheckMode::FATAL,
            array_bounds_check: true,
            arithmetic_overflow_check: jai_engine::RuntimeCheckMode::NONFATAL,
            null_pointer_check: true,
            x86_features: BTreeSet::from(["SSE2".into()]),
        }
    }

    /// Leave source checking enabled, but omit backend-emitted run-time guards.
    pub fn disable_runtime_checks(&mut self) {
        self.poison_uninitialized = false;
        self.cast_bounds_check = jai_engine::RuntimeCheckMode::OFF;
        self.array_bounds_check = false;
        self.arithmetic_overflow_check = jai_engine::RuntimeCheckMode::OFF;
        self.null_pointer_check = false;
    }

    pub fn enable_x86_feature(&mut self, feature: impl Into<String>) {
        self.x86_features
            .insert(feature.into().to_ascii_uppercase());
    }

    pub fn set_output_kind(&mut self, output_kind: jai_link::OutputKind) {
        self.output_kind = output_kind;
    }

    /// The compiler distribution used for installed runtime archives.
    pub fn distribution(&self) -> Option<&jai_base::CompilerDistribution> {
        self.provider_inputs.distribution()
    }

    /// The shared provider input used by native linking and workspace CTFE.
    pub fn provider_inputs(&self) -> &std::sync::Arc<jai_module_libraries::ProviderInputs> {
        &self.provider_inputs
    }

    /// Retain the provider owner used to prepare the native build's workspace.
    pub fn set_provider_inputs(
        &mut self,
        provider_inputs: std::sync::Arc<jai_module_libraries::ProviderInputs>,
    ) {
        self.provider_inputs = provider_inputs;
    }

    pub(super) fn cgu_options(
        &self,
        bodies: usize,
        llvm: &jai_codegen_llvm::LlvmCodegenOptions,
    ) -> jai_codegen_llvm::CguOptions {
        let mut cgu = jai_codegen_llvm::CguOptions::default();
        // Dump and inspection products describe one complete module, not CGU 0.
        // Keep callers and helpers together for the optimizer.
        if matches!(
            self.output_kind,
            jai_link::OutputKind::Executable
                | jai_link::OutputKind::PositionIndependentExecutable
                | jai_link::OutputKind::SharedLibrary
        ) && !llvm.is_optimized()
            && !self.keep_intermediates
            && !self.output_llvm_ir
            && !self.output_llvm_ir_before_optimizations
            && !self.output_bitcode
            && !self.output_bitcode_before_optimizations
            && bodies >= cgu.min_functions
        {
            let units = bodies.div_ceil(cgu.min_functions / 2);
            cgu.jobs = match self.codegen_jobs {
                Some(limit) => {
                    let cap = usize::from(limit.get());
                    jai_base::WorkerCap::HostDefault.workers_for(units, Some(cap))
                },
                // The session default already accounts for host parallelism.
                None => units.min(usize::from(
                    jai_session::SessionConfig::default_jobs().get(),
                )),
            };
        }
        cgu
    }

    /// PRE_WRITE can still supply a linker script. Prepare PIC objects now:
    /// the same objects work if the final link needs a fixed address.
    pub(super) fn planned_output_kind(
        &self,
        physical: jai_semantic_model::Target,
        startup: Option<DriverNativeStartupPlan>,
    ) -> jai_link::OutputKind {
        use jai_semantic_model::Target;
        if self.default_pie
            && !self.external_link
            && self.output_kind == jai_link::OutputKind::Executable
            && matches!(physical, Target::LinuxX64 | Target::LinuxArm64)
            && matches!(
                startup,
                Some(DriverNativeStartupPlan::RuntimeSupport | DriverNativeStartupPlan::AuthoredC)
            )
        {
            jai_link::OutputKind::PositionIndependentExecutable
        } else {
            self.output_kind
        }
    }

    pub(super) fn llvm_codegen_options(
        &self,
        physical: jai_semantic_model::Target,
        startup: Option<DriverNativeStartupPlan>,
    ) -> jai_codegen_llvm::LlvmCodegenOptions {
        use jai_codegen_llvm::RelocationModel;
        use jai_link::OutputKind;
        use jai_semantic_model::Target;

        let mut features = Vec::new();
        if self.x86_features.contains("AVX") || self.x86_features.contains("AVX2") {
            features.push("+avx");
        }
        if self.x86_features.contains("AVX2") {
            features.push("+avx2");
        }
        if let Some(configured) = self.target_system_features.as_deref()
            && !configured.is_empty()
        {
            features.push(configured);
        }
        jai_codegen_llvm::LlvmCodegenOptions {
            // A direct image can acquire its linker script after code emission.
            // Avoid absolute 32-bit addresses without making the link itself PIE.
            relocation: match (
                self.planned_output_kind(physical, startup),
                physical,
                startup,
            ) {
                (OutputKind::SharedLibrary | OutputKind::PositionIndependentExecutable, ..)
                | (
                    OutputKind::Executable,
                    Target::LinuxX64,
                    Some(DriverNativeStartupPlan::Direct | DriverNativeStartupPlan::MissingRuntime),
                ) => RelocationModel::PositionIndependent,
                // Reusable Linux outputs must link into the default hosted PIE.
                // Leave custom object handoffs under the target's existing policy.
                (
                    OutputKind::Relocatable | OutputKind::StaticArchive,
                    Target::LinuxX64 | Target::LinuxArm64,
                    _,
                ) if !self.external_link => RelocationModel::PositionIndependent,
                _ => RelocationModel::Default,
            },
            optimization_level: self.optimization_level,
            passes: self.passes,
            target_cpu: self.target_system_cpu.clone(),
            target_features: (!features.is_empty()).then(|| features.join(",")),
            verify_input: self.verify_input,
        }
    }
}

/// Startup inherits the image’s stack policy, relocation and CPU but uses its own
/// pipeline. Non-shared Wasm startup also omits application target features.
pub(super) fn startup_codegen_options(
    image: jai_codegen_llvm::LlvmCodegenOptions,
    os: jai_semantic_model::TargetOs,
    wasm_shared_memory: bool,
) -> jai_codegen_llvm::LlvmCodegenOptions {
    jai_codegen_llvm::LlvmCodegenOptions {
        relocation: image.relocation,
        passes: jai_codegen_llvm::PassOptions {
            disable_redzone: image.passes.disable_redzone,
            enable_frame_pointers: image.passes.enable_frame_pointers,
            ..Default::default()
        },
        target_cpu: image.target_cpu,
        target_features: if os != jai_semantic_model::TargetOs::Wasm || wasm_shared_memory {
            image.target_features
        } else {
            None
        },
        ..Default::default()
    }
}

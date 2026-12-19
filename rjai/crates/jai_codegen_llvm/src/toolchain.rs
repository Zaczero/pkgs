use jai_llvm::{CodegenProcess, Context, TargetMachine};

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LlvmOutputFormat<'a> {
    Object,
    Assembly,
    /// Assembly listing with inline locations projected into one source file.
    SourceAssembly(&'a Path, CodegenMode),
    Bitcode,
    Ir,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LlvmDumpStage {
    BeforeOptimization,
    AfterOptimization,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LlvmDumpFormat {
    Bitcode,
    Ir,
}

impl From<LlvmDumpFormat> for LlvmOutputFormat<'_> {
    fn from(format: LlvmDumpFormat) -> Self {
        match format {
            LlvmDumpFormat::Bitcode => Self::Bitcode,
            LlvmDumpFormat::Ir => Self::Ir,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LlvmDumpRequest {
    pub path: PathBuf,
    pub format: LlvmDumpFormat,
    pub stage: LlvmDumpStage,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LlvmCodegenOptions {
    pub relocation: jai_llvm::RelocationModel,
    pub optimization_level: CodeGenLevel,
    pub passes: PassOptions,
    pub target_cpu: Option<String>,
    pub target_features: Option<String>,
    /// Verify generated modules before optimization even in release builds.
    /// Externally supplied textual IR is always verified.
    pub verify_input: bool,
}

impl Default for LlvmCodegenOptions {
    fn default() -> Self {
        Self {
            relocation: RelocationModel::Default,
            optimization_level: CodeGenLevel::None,
            passes: PassOptions::default(),
            target_cpu: None,
            target_features: None,
            verify_input: false,
        }
    }
}

impl LlvmCodegenOptions {
    // LLVM 23 represents Os/Oz as O2 with optsize/minsize on functions.
    fn effective_level(&self) -> CodeGenLevel {
        match self.passes.size_optimization {
            SizeOptimization::None => self.optimization_level,
            SizeOptimization::Optimize | SizeOptimization::Minimum => CodeGenLevel::Default,
        }
    }

    /// Whether this configuration runs a whole-module optimizing pass pipeline.
    pub fn is_optimized(&self) -> bool {
        self.effective_level() != CodeGenLevel::None
    }

    fn pipeline(&self) -> &'static str {
        // A slice argument starts as a stack copy of a descriptor. Expose
        // its pointer before inferring which memory the callee reads. Then
        // MemorySSA can look past unrelated stores while the calls still
        // match, before inlining turns them into independent loops.
        macro_rules! optimized {
            ($level:literal) => {
                concat!(
                    "globaldce,function(sroa,instsimplify),cgscc(function-attrs),",
                    "function(early-cse<memssa>),default<",
                    $level,
                    ">"
                )
            };
        }
        match self.effective_level() {
            // Explicit Jai inlining preserves inline debug chains even at O0.
            CodeGenLevel::None => "always-inline",
            CodeGenLevel::Less => optimized!("O1"),
            CodeGenLevel::Default => optimized!("O2"),
            CodeGenLevel::Aggressive => optimized!("O3"),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LlvmToolchain {
    command_line: Vec<String>,
}

impl LlvmToolchain {
    pub fn new(command_line: Vec<String>) -> Self {
        Self { command_line }
    }

    /// Major version of the provider used for code generation, if available.
    pub fn provider_major() -> Option<u32> {
        Some(jai_llvm::Llvm::load().ok()?.version().0)
    }

    pub fn llvm_library_search_candidates() -> Vec<PathBuf> {
        jai_llvm::library_search_candidates()
    }

    pub fn verify_ir(&self, module_product: &EmittedLlvmModule) -> Result<(), CodegenError> {
        let context = self.context()?;
        jai_base::BuildCounters::with_current_phase(jai_base::BuildPhase::LlvmParse, || {
            jai_base::BuildCounters::add_current(jai_base::BuildCounter::LlvmParsePhases, 1);
        });
        let module = context.parse_ir(&module_product.ir, "module.ll")?;
        module.verify().map_err(CodegenError::from)
    }

    pub fn link_ir_modules(
        &self,
        destination: &EmittedLlvmModule,
        source: &EmittedLlvmModule,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        let context = self.context()?;
        let destination_module = context.parse_ir(&destination.ir, "destination.ll")?;
        let source_module = context.parse_ir(&source.ir, "source.ll")?;
        if destination_module.target_triple() != source_module.target_triple() {
            return Err(CodegenError::InvalidFunction(
                "cannot link LLVM modules with different target triples".into(),
            ));
        }
        let destination_module = destination_module.link(source_module)?;
        destination_module.verify()?;
        let mut snapshot_requirements = destination.snapshot_requirements.clone();
        snapshot_requirements.extend_from_slice(&source.snapshot_requirements);
        Ok(EmittedLlvmModule {
            ir: destination_module.print_ir()?,
            snapshot_requirements,
        })
    }

    pub fn compile_ir_to_object(
        &self,
        module: &EmittedLlvmModule,
        object: impl AsRef<Path>,
        target: &FrozenTarget,
    ) -> Result<Vec<jai_runtime_abi::snapshot::Requirement>, CodegenError> {
        self.compile_ir_to_object_with_options(
            module,
            object,
            target,
            &LlvmCodegenOptions::default(),
        )
    }

    pub fn compile_ir_to_object_with_options(
        &self,
        module_product: &EmittedLlvmModule,
        object: impl AsRef<Path>,
        target: &FrozenTarget,
        options: &LlvmCodegenOptions,
    ) -> Result<Vec<jai_runtime_abi::snapshot::Requirement>, CodegenError> {
        let (bytes, requirements) = self.compile_ir_to_bytes_with_options(
            module_product,
            target,
            options,
            LlvmOutputFormat::Object,
            &[],
        )?;
        write_output(object.as_ref(), &bytes)?;
        Ok(requirements)
    }

    pub fn compile_ir_to_bytes_with_options(
        &self,
        module_product: &EmittedLlvmModule,
        target: &FrozenTarget,
        options: &LlvmCodegenOptions,
        format: LlvmOutputFormat<'_>,
        dumps: &[LlvmDumpRequest],
    ) -> Result<(Vec<u8>, Vec<jai_runtime_abi::snapshot::Requirement>), CodegenError> {
        let llvm = self.prepare_process(format)?;
        let context = llvm.context()?;
        self.compile_prepared_ir(
            &llvm,
            context,
            module_product,
            target,
            options,
            format,
            dumps,
        )
    }

    pub(crate) fn compile_prepared_ir(
        &self,
        llvm: &CodegenProcess,
        context: Context,
        module_product: &EmittedLlvmModule,
        target: &FrozenTarget,
        options: &LlvmCodegenOptions,
        format: LlvmOutputFormat<'_>,
        dumps: &[LlvmDumpRequest],
    ) -> Result<(Vec<u8>, Vec<jai_runtime_abi::snapshot::Requirement>), CodegenError> {
        jai_base::BuildCounters::with_current_phase(jai_base::BuildPhase::LlvmParse, || {
            jai_base::BuildCounters::add_current(jai_base::BuildCounter::LlvmParsePhases, 1);
        });
        let module = context.parse_ir(&module_product.ir, "module.ll")?;
        self.compile_module(
            llvm,
            module,
            module_product.snapshot_requirements.clone(),
            target,
            &LlvmCodegenOptions {
                verify_input: true,
                ..options.clone()
            },
            format,
            dumps,
        )
    }

    /// Consume an in-memory LLVM module using the same verification and pass
    /// pipeline as textual input, without serializing or parsing it.
    pub(crate) fn compile_module(
        &self,
        llvm: &CodegenProcess,
        module: jai_llvm::Module<'_>,
        snapshot_requirements: Vec<jai_runtime_abi::snapshot::Requirement>,
        target: &FrozenTarget,
        options: &LlvmCodegenOptions,
        format: LlvmOutputFormat<'_>,
        dumps: &[LlvmDumpRequest],
    ) -> Result<(Vec<u8>, Vec<jai_runtime_abi::snapshot::Requirement>), CodegenError> {
        let machine = self.target_machine(llvm, &module, target, options)?;
        module.set_target(&machine)?;

        let verify_after = cfg!(debug_assertions) || options.passes.verify_each;
        if cfg!(debug_assertions) || options.verify_input {
            module.verify()?;
        }
        write_module_dumps(&module, &machine, dumps, LlvmDumpStage::BeforeOptimization)?;
        machine.prepare_module(&module, &options.passes)?;
        machine.run_passes(&module, options.pipeline(), &options.passes)?;
        if verify_after {
            module.verify()?;
        }
        write_module_dumps(&module, &machine, dumps, LlvmDumpStage::AfterOptimization)?;
        if let LlvmOutputFormat::SourceAssembly(path, _) = format {
            // Passes invalidate all saved handles. Re-intern the same DIFile in
            // this context only after optimizations and dumps have consumed IR.
            let di = module.di_builder()?;
            let file = debug::source_file(&di, path)?;
            di.finalize();
            module.project_inlined_debug_locations(file)?;
            if verify_after {
                module.verify()?;
            }
        }
        let bytes = module_output(&module, &machine, format)?;
        Ok((bytes, snapshot_requirements))
    }

    pub fn compile_ir_to_bitcode(
        &self,
        module: &EmittedLlvmModule,
        bitcode: impl AsRef<Path>,
    ) -> Result<Vec<jai_runtime_abi::snapshot::Requirement>, CodegenError> {
        self.compile_ir_to_bitcode_with_options(module, bitcode, &LlvmCodegenOptions::default())
    }

    pub fn compile_ir_to_bitcode_with_options(
        &self,
        module_product: &EmittedLlvmModule,
        bitcode: impl AsRef<Path>,
        _options: &LlvmCodegenOptions,
    ) -> Result<Vec<jai_runtime_abi::snapshot::Requirement>, CodegenError> {
        let context = self.context()?;
        jai_base::BuildCounters::with_current_phase(jai_base::BuildPhase::LlvmParse, || {
            jai_base::BuildCounters::add_current(jai_base::BuildCounter::LlvmParsePhases, 1);
        });
        let module = context.parse_ir(&module_product.ir, "module.ll")?;
        module.verify()?;
        let bytes = module.write_bitcode()?;
        write_output(bitcode.as_ref(), &bytes)?;
        Ok(module_product.snapshot_requirements.clone())
    }

    /// Admit process-global options and complete target registration on the
    /// coordinator before workers create contexts and target machines.
    pub(crate) fn prepare_process(
        &self,
        format: LlvmOutputFormat<'_>,
    ) -> Result<CodegenProcess, CodegenError> {
        let mode = match format {
            LlvmOutputFormat::SourceAssembly(_, mode) => mode,
            _ => CodegenMode::Normal,
        };
        CodegenProcess::claim(mode, &self.command_line).map_err(CodegenError::from)
    }

    fn context(&self) -> Result<Context, CodegenError> {
        self.prepare_process(LlvmOutputFormat::Ir)?
            .context()
            .map_err(CodegenError::from)
    }

    fn target_machine(
        &self,
        llvm: &CodegenProcess,
        module: &jai_llvm::Module<'_>,
        target: &FrozenTarget,
        options: &LlvmCodegenOptions,
    ) -> Result<TargetMachine, CodegenError> {
        if let Some(module_triple) = module.target_triple()
            && module_triple != target.codegen_triple()
        {
            return Err(CodegenError::InvalidFunction(format!(
                "LLVM module target triple `{module_triple}` does not match admitted target `{}`",
                target.codegen_triple()
            )));
        }
        let cpu = nonempty(options.target_cpu.as_deref()).unwrap_or(match target.physical() {
            jai_semantic_model::Target::LinuxX64 => "x86-64-v2",
            _ => "",
        });
        let features = nonempty(options.target_features.as_deref()).unwrap_or("");
        let native_cpu;
        let native_features;
        let (cpu, features) = if cpu == "native" {
            let host_matches = target.cpu() == jai_semantic_model::Target::HOST.cpu();
            if !host_matches {
                return Err(CodegenError::InvalidFunction(format!(
                    "`native` target CPU is only supported when targeting the host architecture (target `{}`)",
                    target.codegen_triple()
                )));
            }
            native_cpu = jai_llvm::host_cpu_name().ok_or_else(|| {
                CodegenError::InvalidFunction(
                    "LLVM did not report a host CPU name for `native`".into(),
                )
            })?;
            let resolved_features = if features.is_empty() {
                native_features = jai_llvm::host_cpu_features().unwrap_or_default();
                native_features.as_str()
            } else {
                features
            };
            (native_cpu.as_str(), resolved_features)
        } else {
            (cpu, features)
        };
        // `x86-64-v2` is an ISA floor, not a particular microarchitecture.
        // LLVM 23 also selects SHLD for rotates on this CPU. That doubles the
        // cycles in the inlined XXH64 loop on Zen 3. Prefer an actual rotate
        // for the portable floor; named chips retain their own tuning and an
        // explicit feature selection still takes precedence.
        let tuned_features;
        let features =
            if target.physical() == jai_semantic_model::Target::LinuxX64 && cpu == "x86-64-v2" {
                if features.is_empty() {
                    "-fast-shld-rotate"
                } else {
                    tuned_features = format!("-fast-shld-rotate,{features}");
                    &tuned_features
                }
            } else {
                features
            };
        TargetMachine::new(
            llvm,
            target,
            cpu,
            features,
            options.effective_level(),
            options.relocation,
        )
        .map_err(CodegenError::from)
    }
}

fn module_output(
    module: &jai_llvm::Module<'_>,
    machine: &TargetMachine,
    format: LlvmOutputFormat<'_>,
) -> Result<Vec<u8>, CodegenError> {
    match format {
        LlvmOutputFormat::Object => {
            jai_base::BuildCounters::with_current_phase(jai_base::BuildPhase::LlvmObject, || {
                jai_base::BuildCounters::add_current(jai_base::BuildCounter::LlvmObjectPhases, 1);
                machine.emit_object(module).map_err(CodegenError::from)
            })
        },
        LlvmOutputFormat::Assembly | LlvmOutputFormat::SourceAssembly(..) => {
            machine.emit_assembly(module).map_err(CodegenError::from)
        },
        LlvmOutputFormat::Bitcode => module.write_bitcode().map_err(CodegenError::from),
        LlvmOutputFormat::Ir => module
            .print_ir()
            .map(String::into_bytes)
            .map_err(CodegenError::from),
    }
}

fn write_module_dumps(
    module: &jai_llvm::Module<'_>,
    machine: &TargetMachine,
    dumps: &[LlvmDumpRequest],
    stage: LlvmDumpStage,
) -> Result<(), CodegenError> {
    for dump in dumps.iter().filter(|dump| dump.stage == stage) {
        write_output(
            &dump.path,
            &module_output(module, machine, dump.format.into())?,
        )?;
    }
    Ok(())
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.filter(|value| !value.trim().is_empty())
}

fn write_output(path: &Path, bytes: &[u8]) -> Result<(), CodegenError> {
    std::fs::write(path, bytes).map_err(|error| CodegenError::Io {
        path: path.to_owned(),
        message: error.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pipeline_selection_tracks_optimization_and_size_levels() {
        for (speed, size, expected, machine) in [
            (0u8, 0u8, "always-inline", CodeGenLevel::None),
            (1, 0, "default<O1>", CodeGenLevel::Less),
            (2, 0, "default<O2>", CodeGenLevel::Default),
            (3, 0, "default<O3>", CodeGenLevel::Aggressive),
            (0, 1, "default<O2>", CodeGenLevel::Default),
            (3, 2, "default<O2>", CodeGenLevel::Default),
        ] {
            let options = LlvmCodegenOptions {
                optimization_level: speed.try_into().unwrap(),
                passes: PassOptions {
                    size_optimization: size.try_into().unwrap(),
                    ..Default::default()
                },
                ..Default::default()
            };
            let expected_pipeline = match machine {
                CodeGenLevel::None => expected.to_owned(),
                _ => format!(
                    "globaldce,function(sroa,instsimplify),cgscc(function-attrs),\
                     function(early-cse<memssa>),{expected}"
                ),
            };
            assert_eq!(options.pipeline(), expected_pipeline);
            assert_eq!(options.effective_level(), machine);
            assert_eq!(options.is_optimized(), expected != "always-inline");
        }
        assert_eq!(CodeGenLevel::try_from(4u8), Err(4));
        assert_eq!(SizeOptimization::try_from(3u8), Err(3));
    }
}

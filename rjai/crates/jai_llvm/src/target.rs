use std::ffi::{CStr, CString, c_char};
use std::ptr::null_mut;
use std::sync::Mutex;

use crate::loader::{Llvm, LlvmError};
use crate::module::{Module, take_message};
use crate::{DiagnosticSeverity, bindings};

/// LLVM's CPU name for the running host, or `None` if the provider is unavailable
/// or reports no name. This is not the CPU of a cross-compilation target.
pub fn host_cpu_name() -> Option<String> {
    let llvm = Llvm::load().ok()?;
    let api = llvm.api();
    // SAFETY: LLVM returns null or a message owned by this provider.
    let name = unsafe { take_message(api, api.LLVMGetHostCPUName()) };
    (!name.is_empty()).then_some(name)
}

/// The host's comma-separated LLVM target features, or `None` if unavailable.
pub fn host_cpu_features() -> Option<String> {
    let llvm = Llvm::load().ok()?;
    let api = llvm.api();
    // SAFETY: LLVM returns null or a message owned by this provider.
    let features = unsafe { take_message(api, api.LLVMGetHostCPUFeatures()) };
    (!features.is_empty()).then_some(features)
}

const ALLOWED_COMMAND_LINE_OPTIONS: &[&str] = &["-debug-pass-manager"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeGenLevel {
    None,
    Less,
    Default,
    Aggressive,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RelocationModel {
    #[default]
    Default,
    PositionIndependent,
}

impl RelocationModel {
    fn raw(self) -> bindings::LLVMRelocMode::Type {
        match self {
            Self::Default => bindings::LLVMRelocMode::LLVMRelocDefault,
            Self::PositionIndependent => bindings::LLVMRelocMode::LLVMRelocPIC,
        }
    }
}

impl CodeGenLevel {
    fn raw(self) -> bindings::LLVMCodeGenOptLevel::Type {
        match self {
            Self::None => bindings::LLVMCodeGenOptLevel::LLVMCodeGenLevelNone,
            Self::Less => bindings::LLVMCodeGenOptLevel::LLVMCodeGenLevelLess,
            Self::Default => bindings::LLVMCodeGenOptLevel::LLVMCodeGenLevelDefault,
            Self::Aggressive => bindings::LLVMCodeGenOptLevel::LLVMCodeGenLevelAggressive,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PassOptions {
    pub size_optimization: SizeOptimization,
    pub verify_each: bool,
    /// Disabling this turns off LLVM's heuristic unrolling while
    /// preserving forced loop metadata and other independent transforms.
    pub loop_unrolling: bool,
    /// Permit heuristic loop vectorization. LLVM 23's default O2/O3 aliases
    /// override a disable; those combinations are rejected before passes run.
    pub loop_vectorization: bool,
    /// Permit SLP vectorization. The default O2/O3 aliases have the same
    /// override behavior as [`Self::loop_vectorization`].
    pub slp_vectorization: bool,
    pub merge_functions: bool,
    /// LLVM removed LoopReroll; an optimizing request is refused.
    pub reroll_loops: bool,
    /// Skip standalone PromotePass only; SROA remains independent.
    pub disable_mem2reg: bool,
    pub disable_inlining: bool,
    pub disable_redzone: bool,
    pub enable_frame_pointers: bool,
    pub enable_tail_calls: bool,
    pub function_sections: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SizeOptimization {
    #[default]
    None,
    Optimize,
    Minimum,
}

impl TryFrom<u8> for CodeGenLevel {
    type Error = u8;
    fn try_from(level: u8) -> Result<Self, Self::Error> {
        match level {
            0 => Ok(Self::None),
            1 => Ok(Self::Less),
            2 => Ok(Self::Default),
            3 => Ok(Self::Aggressive),
            _ => Err(level),
        }
    }
}

impl TryFrom<u8> for SizeOptimization {
    type Error = u8;
    fn try_from(level: u8) -> Result<Self, Self::Error> {
        match level {
            0 => Ok(Self::None),
            1 => Ok(Self::Optimize),
            2 => Ok(Self::Minimum),
            _ => Err(level),
        }
    }
}

impl Default for PassOptions {
    fn default() -> Self {
        Self {
            size_optimization: SizeOptimization::None,
            verify_each: false,
            loop_unrolling: true,
            loop_vectorization: true,
            slp_vectorization: true,
            merge_functions: false,
            reroll_loops: false,
            disable_mem2reg: false,
            disable_inlining: false,
            disable_redzone: false,
            enable_frame_pointers: false,
            enable_tail_calls: true,
            function_sections: false,
        }
    }
}

pub struct TargetMachine {
    llvm: Llvm,
    mode: CodegenMode,
    raw: bindings::LLVMTargetMachineRef,
    target: jai_semantic_model::Target,
    triple: String,
}

impl TargetMachine {
    pub fn new(
        process: &CodegenProcess,
        target: &jai_semantic_model::FrozenTarget,
        cpu: &str,
        features: &str,
        optimization_level: CodeGenLevel,
        relocation: RelocationModel,
    ) -> Result<Self, LlvmError> {
        let llvm = &process.llvm;
        let physical = target.physical();
        let triple = target.codegen_triple();
        let triple_c = c_string(triple, "target triple")?;
        let cpu_c = c_string(cpu, "target CPU")?;
        let features_c = c_string(features, "target features")?;
        let mut target = null_mut();
        let mut error_message = null_mut();
        // SAFETY: the triple is NUL-terminated and both out-pointers refer to
        // initialized local pointer slots for the duration of this call.
        let failed = unsafe {
            llvm.api()
                .LLVMGetTargetFromTriple(triple_c.as_ptr(), &mut target, &mut error_message)
        } != 0;
        // SAFETY: lookup returned null or an owned message from this library.
        let error_message = unsafe { take_message(llvm.api(), error_message) };
        if failed || target.is_null() {
            return Err(LlvmError::new(format!(
                "LLVM target lookup failed for `{triple}`: {error_message}"
            )));
        }

        let api = llvm.api();
        // SAFETY: target was returned by this LLVM library; all three C
        // strings remain alive through creation and the enum values are valid.
        let raw = unsafe {
            api.LLVMCreateTargetMachine(
                target,
                triple_c.as_ptr(),
                cpu_c.as_ptr(),
                features_c.as_ptr(),
                optimization_level.raw(),
                relocation.raw(),
                bindings::LLVMCodeModel::LLVMCodeModelDefault,
            )
        };
        if raw.is_null() {
            return Err(LlvmError::new(format!(
                "LLVMCreateTargetMachine failed for `{triple}`"
            )));
        }
        Ok(Self {
            llvm: llvm.clone(),
            mode: process.mode,
            raw,
            target: physical,
            triple: triple.to_owned(),
        })
    }

    pub fn triple(&self) -> &str {
        &self.triple
    }

    pub fn prepare_module(
        &self,
        module: &Module<'_>,
        options: &PassOptions,
    ) -> Result<(), LlvmError> {
        self.check_module(module)?;
        if options.disable_inlining {
            crate::inlining::disable_module_inlining(module)?;
        }
        if options.size_optimization == SizeOptimization::None
            && !options.disable_redzone
            && !options.enable_frame_pointers
            && options.enable_tail_calls
            && !options.function_sections
        {
            return Ok(());
        }
        let api = self.llvm.api();
        let no_redzone = if options.disable_redzone {
            // SAFETY: the context belongs to the live module and this API.
            Some(unsafe { enum_function_attribute(api, module.context().raw(), c"noredzone") }?)
        } else {
            None
        };
        let opt_size = if options.size_optimization != SizeOptimization::None {
            // SAFETY: the context belongs to the live module and this API.
            Some(unsafe { enum_function_attribute(api, module.context().raw(), c"optsize") }?)
        } else {
            None
        };
        let min_size = if options.size_optimization == SizeOptimization::Minimum {
            // SAFETY: the context belongs to the live module and this API.
            Some(unsafe { enum_function_attribute(api, module.context().raw(), c"minsize") }?)
        } else {
            None
        };
        // SAFETY: module owns a live module handle from this library.
        let mut function = unsafe { api.LLVMGetFirstFunction(module.raw()) };
        while !function.is_null() {
            // SAFETY: function is a live member of the module's function list.
            let next = unsafe { api.LLVMGetNextFunction(function) };
            // SAFETY: function remains live while only attributes are changed.
            let declaration = unsafe { api.LLVMIsDeclaration(function) } != 0;
            if !declaration {
                for (kind, attribute) in [no_redzone, opt_size, min_size].into_iter().flatten() {
                    // SAFETY: function and attributes belong to this module's
                    // context; the index selects a function attribute.
                    unsafe {
                        api.LLVMRemoveEnumAttributeAtIndex(
                            function,
                            bindings::_bindgen_ty_1::LLVMAttributeFunctionIndex as u32,
                            kind,
                        );
                        api.LLVMAddAttributeAtIndex(
                            function,
                            bindings::_bindgen_ty_1::LLVMAttributeFunctionIndex as u32,
                            attribute,
                        );
                    }
                }
                if options.enable_frame_pointers {
                    // SAFETY: function and context belong to this live module.
                    unsafe {
                        add_string_function_attribute(
                            api,
                            module.context().raw(),
                            function,
                            "frame-pointer",
                            "all",
                        )
                    }?;
                }
                if !options.enable_tail_calls {
                    // SAFETY: function and context belong to this live module.
                    unsafe {
                        add_string_function_attribute(
                            api,
                            module.context().raw(),
                            function,
                            "disable-tail-calls",
                            "true",
                        )
                    }?;
                }
                if options.function_sections {
                    let mut name_length = 0;
                    // SAFETY: function is live and the length output is writable.
                    let name = unsafe { api.LLVMGetValueName2(function, &mut name_length) };
                    if name.is_null() || name_length == 0 {
                        return Err(LlvmError::new(
                            "LLVM function section requested for an unnamed function",
                        ));
                    }
                    // SAFETY: LLVM returns name_length bytes owned by the live
                    // function, and no intervening operation mutates its name.
                    let symbol =
                        unsafe { std::slice::from_raw_parts(name.cast::<u8>(), name_length) };
                    let symbol = String::from_utf8_lossy(symbol);
                    match self.target.object_format() {
                        jai_semantic_model::ObjectFormat::Coff => {
                            let section =
                                c_string(&format!(".text${symbol}"), "function section name")?;
                            // SAFETY: function is live and section is a C string
                            // retained for this call; LLVM copies the name.
                            unsafe { api.LLVMSetSection(function, section.as_ptr()) };
                        },
                        jai_semantic_model::ObjectFormat::Elf => {
                            let section =
                                c_string(&format!(".text.{symbol}"), "function section name")?;
                            // SAFETY: function is live and section is a C string
                            // retained for this call; LLVM copies the name.
                            unsafe { api.LLVMSetSection(function, section.as_ptr()) };
                        },
                        // Darwin splits dead-strippable units at symbols rather
                        // than using a distinct section name per function.
                        jai_semantic_model::ObjectFormat::MachO => {},
                        // LLVM's WebAssembly object writer already places each
                        // function in its own section and ignores explicit names.
                        jai_semantic_model::ObjectFormat::Wasm => {},
                    }
                }
            }
            function = next;
        }
        Ok(())
    }

    pub fn run_passes(
        &self,
        module: &Module<'_>,
        pipeline: &str,
        options: &PassOptions,
    ) -> Result<(), LlvmError> {
        self.check_module(module)?;
        // LLVM 23 reparses these aliases using the optimization level rather
        // than the per-run vectorizer setters. Never silently override an opt-out.
        if (!options.loop_vectorization || !options.slp_vectorization)
            && let Some(alias) = pipeline
                .split([',', '(', ')'])
                .map(str::trim)
                .find(|pass| matches!(*pass, "default<O2>" | "default<O3>"))
        {
            let option = if !options.loop_vectorization {
                "enable_loop_vectorization"
            } else {
                "enable_slp_vectorization"
            };
            return Err(LlvmError::unsupported_option(format!(
                "`llvm_options.{option}=false` cannot be honored by LLVM's `{alias}` pipeline. Use optimization level 0 or 1 without size optimization, or enable the vectorizers."
            )));
        }
        let pipeline = c_string(pipeline, "optimization pipeline")?;
        let optimization_requested =
            !pipeline.as_bytes().is_empty() && pipeline.as_bytes() != b"always-inline";
        if optimization_requested && options.reroll_loops {
            let (major, minor, patch) = self.llvm.version();
            return Err(LlvmError::unsupported_option(format!(
                "`llvm_options.reroll_loops=true` cannot be honored by the selected stock LLVM backend at `{}` (LLVM {major}.{minor}.{patch}): LoopReroll was removed upstream. Set `reroll_loops=false`.",
                self.llvm.source()
            )));
        }
        if optimization_requested && options.disable_mem2reg {
            return Err(LlvmError::unsupported_option(
                "`llvm_options.disable_mem2reg=true` is only supported in unoptimized builds. Set `llvm_options.disable_mem2reg=false` or set both `llvm_options.code_gen_optimization_level=0` and `llvm_options.code_gen_size_level=0`.",
            ));
        }

        // A pass can erase or replace values even when it reports an error.
        module.invalidate_handles()?;
        let api = self.llvm.api();
        // SAFETY: the loaded library remains owned by self.
        let pass_options = unsafe { api.LLVMCreatePassBuilderOptions() };
        if pass_options.is_null() {
            return Err(LlvmError::new("LLVMCreatePassBuilderOptions returned null"));
        }
        // SAFETY: pass_options is the live, exclusively owned options object
        // returned above, and each setting accepts a C boolean.
        unsafe {
            api.LLVMPassBuilderOptionsSetVerifyEach(pass_options, i32::from(options.verify_each));
            api.LLVMPassBuilderOptionsSetLoopUnrolling(
                pass_options,
                i32::from(options.loop_unrolling),
            );
            api.LLVMPassBuilderOptionsSetLoopVectorization(
                pass_options,
                i32::from(options.loop_vectorization),
            );
            api.LLVMPassBuilderOptionsSetSLPVectorization(
                pass_options,
                i32::from(options.slp_vectorization),
            );
            api.LLVMPassBuilderOptionsSetMergeFunctions(
                pass_options,
                i32::from(options.merge_functions),
            );
        }
        // SAFETY: the module, target machine and options belong to this LLVM
        // library, and the pipeline is a live NUL-terminated string.
        let error =
            unsafe { api.LLVMRunPasses(module.raw(), pipeline.as_ptr(), self.raw, pass_options) };
        // SAFETY: pass_options was created above and is disposed exactly once.
        unsafe { api.LLVMDisposePassBuilderOptions(pass_options) };
        if !error.is_null() {
            // SAFETY: a non-null error is owned by the caller; LLVM consumes it
            // and returns an error message owned by the caller.
            let message = unsafe { api.LLVMGetErrorMessage(error) };
            // SAFETY: message was returned by this library's error API.
            let message = unsafe { take_error_message(api, message) };
            return Err(LlvmError::new(format!(
                "LLVM optimization failed: {message}"
            )));
        }
        self.check_optimization_diagnostics(module)
    }

    fn check_optimization_diagnostics(&self, module: &Module<'_>) -> Result<(), LlvmError> {
        if let Some(diagnostic) = module
            .context()
            .take_diagnostics()
            .into_iter()
            .find(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
        {
            return Err(LlvmError::new(format!(
                "LLVM optimization emitted an error: {}",
                diagnostic.message
            )));
        }
        Ok(())
    }

    pub fn emit_object(&self, module: &Module<'_>) -> Result<Vec<u8>, LlvmError> {
        if self.mode == CodegenMode::SourceAssembly {
            return Err(LlvmError::new(
                "cannot emit objects in a source assembly process",
            ));
        }
        self.emit(module, bindings::LLVMCodeGenFileType::LLVMObjectFile)
    }

    /// Emit the target assembler dialect using the same machine as object emission.
    pub fn emit_assembly(&self, module: &Module<'_>) -> Result<Vec<u8>, LlvmError> {
        self.emit(module, bindings::LLVMCodeGenFileType::LLVMAssemblyFile)
    }

    fn emit(
        &self,
        module: &Module<'_>,
        file_type: bindings::LLVMCodeGenFileType::Type,
    ) -> Result<Vec<u8>, LlvmError> {
        self.check_module(module)?;
        module.check_debug_finalized()?;
        module.context().clear_diagnostics();
        let api = self.llvm.api();
        let mut error_message = null_mut();
        let mut buffer = null_mut();
        // SAFETY: the checked module and target share this LLVM library; the
        // output pointers refer to writable local pointer slots.
        let failed = unsafe {
            api.LLVMTargetMachineEmitToMemoryBuffer(
                self.raw,
                module.raw(),
                file_type,
                &mut error_message,
                &mut buffer,
            )
        } != 0;
        // SAFETY: emission returned null or an owned message from this library.
        let error_message = unsafe { take_message(api, error_message) };
        if failed || buffer.is_null() {
            if !buffer.is_null() {
                // SAFETY: LLVM returned this owned buffer for this call.
                unsafe { api.LLVMDisposeMemoryBuffer(buffer) };
            }
            return Err(LlvmError::new(format!(
                "LLVM object emission failed: {error_message}"
            )));
        }
        // SAFETY: buffer is a live LLVM memory buffer returned by emission.
        let length = unsafe { api.LLVMGetBufferSize(buffer) };
        // SAFETY: buffer remains live until after its contents are copied.
        let start = unsafe { api.LLVMGetBufferStart(buffer) };
        let bytes = if length == 0 {
            Vec::new()
        } else if start.is_null() {
            // SAFETY: buffer is owned here and has not been disposed.
            unsafe { api.LLVMDisposeMemoryBuffer(buffer) };
            return Err(LlvmError::new(
                "LLVM returned a null object buffer with nonzero length",
            ));
        } else {
            // SAFETY: LLVM reports length initialized bytes in the live buffer;
            // the copy completes before the buffer is disposed.
            unsafe { std::slice::from_raw_parts(start.cast::<u8>(), length).to_vec() }
        };
        // SAFETY: buffer is owned here and has not been disposed.
        unsafe { api.LLVMDisposeMemoryBuffer(buffer) };
        if let Some(diagnostic) = module
            .context()
            .take_diagnostics()
            .into_iter()
            .find(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
        {
            return Err(LlvmError::new(format!(
                "LLVM object emission emitted an error: {}",
                diagnostic.message
            )));
        }
        Ok(bytes)
    }

    fn check_module(&self, module: &Module<'_>) -> Result<(), LlvmError> {
        if !self.llvm.same_provider(module.context().llvm()) {
            return Err(LlvmError::new(
                "LLVM module and target machine use different loaded libraries",
            ));
        }
        Ok(())
    }
}

impl Drop for TargetMachine {
    fn drop(&mut self) {
        // SAFETY: construction retained this library and uniquely owns raw.
        unsafe { self.llvm.api().LLVMDisposeTargetMachine(self.raw) };
    }
}

impl Module<'_> {
    pub fn set_target(&self, target: &TargetMachine) -> Result<(), LlvmError> {
        target.check_module(self)?;
        let triple = c_string(target.triple(), "target triple")?;
        let api = self.context().llvm().api();
        // SAFETY: self is a live module and triple is a live C string.
        unsafe { api.LLVMSetTarget(self.raw(), triple.as_ptr()) };
        // SAFETY: check_module established that target uses this library.
        let data_layout = unsafe { api.LLVMCreateTargetDataLayout(target.raw) };
        if data_layout.is_null() {
            return Err(LlvmError::new("LLVMCreateTargetDataLayout returned null"));
        }
        // SAFETY: both handles are live and from this library; setting the
        // layout copies it, after which this owned layout is disposed once.
        unsafe {
            api.LLVMSetModuleDataLayout(self.raw(), data_layout);
            api.LLVMDisposeTargetData(data_layout);
        }
        Ok(())
    }

    pub fn write_bitcode(&self) -> Result<Vec<u8>, LlvmError> {
        self.check_debug_finalized()?;
        let api = self.context().llvm().api();
        // SAFETY: self is a live module belonging to this library.
        let buffer = unsafe { api.LLVMWriteBitcodeToMemoryBuffer(self.raw()) };
        if buffer.is_null() {
            return Err(LlvmError::new(
                "LLVMWriteBitcodeToMemoryBuffer returned null",
            ));
        }
        // SAFETY: buffer is the live owned result returned above.
        let length = unsafe { api.LLVMGetBufferSize(buffer) };
        // SAFETY: buffer remains live until after its contents are copied.
        let start = unsafe { api.LLVMGetBufferStart(buffer) };
        let bytes = if length == 0 {
            Vec::new()
        } else if start.is_null() {
            // SAFETY: buffer is owned here and has not been disposed.
            unsafe { api.LLVMDisposeMemoryBuffer(buffer) };
            return Err(LlvmError::new(
                "LLVM returned a null bitcode buffer with nonzero length",
            ));
        } else {
            // SAFETY: LLVM reports length initialized bytes in the live buffer;
            // the copy completes before the buffer is disposed.
            unsafe { std::slice::from_raw_parts(start.cast::<u8>(), length).to_vec() }
        };
        // SAFETY: buffer is owned here and has not been disposed.
        unsafe { api.LLVMDisposeMemoryBuffer(buffer) };
        Ok(bytes)
    }
}

/// LLVM's assembly printer reads process-global options, not per-machine flags.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodegenMode {
    Normal,
    /// Only for a process dedicated to a source-linked assembly listing.
    SourceAssembly,
}

/// Proof that LLVM options are fixed and every supported backend is registered.
/// Keep this on the coordinator and share it with codegen workers.
#[derive(Clone)]
pub struct CodegenProcess {
    llvm: Llvm,
    mode: CodegenMode,
}

impl CodegenProcess {
    /// The first claim fixes both the mode and the workspace options for the
    /// process lifetime. LLVM cannot reliably report unrecognized options.
    pub fn claim(mode: CodegenMode, options: &[String]) -> Result<Self, LlvmError> {
        static APPLIED: Mutex<Option<(CodegenProcess, Vec<String>)>> = Mutex::new(None);
        validate_command_line_options(options)?;
        let mut applied = APPLIED
            .lock()
            .map_err(|_| LlvmError::new("LLVM command-line option state is poisoned"))?;
        if let Some((first, previous)) = applied.as_ref() {
            if first.mode != mode || previous != options {
                return Err(LlvmError::new(format!(
                    "LLVM command-line options differ within one process: first {:?} {previous:?}, then {mode:?} {options:?}",
                    first.mode
                )));
            }
            return Ok(first.clone());
        }
        let llvm = Llvm::load()?;
        if mode == CodegenMode::SourceAssembly || !options.is_empty() {
            Self::parse_options(&llvm, mode, options)?;
        }
        // LLVM's registry is shared across targets. Per-target once guards
        // would allow one target's registration to race another's lookup.
        // Publish the capability only after all registrations complete.
        let api = llvm.api();
        // SAFETY: the first successful claimant holds the process lock, and
        // the loaded API remains live for the lifetime of the process.
        unsafe {
            api.LLVMInitializeX86TargetInfo();
            api.LLVMInitializeX86Target();
            api.LLVMInitializeX86TargetMC();
            api.LLVMInitializeX86AsmPrinter();
            api.LLVMInitializeX86AsmParser();
            api.LLVMInitializeAArch64TargetInfo();
            api.LLVMInitializeAArch64Target();
            api.LLVMInitializeAArch64TargetMC();
            api.LLVMInitializeAArch64AsmPrinter();
            api.LLVMInitializeAArch64AsmParser();
            api.LLVMInitializeWebAssemblyTargetInfo();
            api.LLVMInitializeWebAssemblyTarget();
            api.LLVMInitializeWebAssemblyTargetMC();
            api.LLVMInitializeWebAssemblyAsmPrinter();
            api.LLVMInitializeWebAssemblyAsmParser();
        }
        let process = Self { llvm, mode };
        *applied = Some((process.clone(), options.to_vec()));
        Ok(process)
    }

    pub fn context(&self) -> Result<crate::Context, LlvmError> {
        crate::Context::new(self.llvm.clone())
    }

    fn parse_options(llvm: &Llvm, mode: CodegenMode, options: &[String]) -> Result<(), LlvmError> {
        let mut arguments = Vec::with_capacity(options.len() + 2);
        arguments.push(c"jai".to_owned());
        if mode == CodegenMode::SourceAssembly {
            // Otherwise a machine instruction without DebugLoc can inherit
            // the preceding instruction's line in the middle of a block.
            arguments.push(c"-use-unknown-locations=Enable".to_owned());
        }
        arguments.extend(
            options
                .iter()
                .map(|option| c_string(option, "LLVM command-line option"))
                .collect::<Result<Vec<_>, _>>()?,
        );
        let mut pointers = arguments
            .iter()
            .map(|argument| argument.as_ptr())
            .collect::<Vec<_>>();
        // SAFETY: pointers reference live C strings in arguments, the pointer
        // array is writable, and the mutex serializes process-global parsing.
        unsafe {
            llvm.api().LLVMParseCommandLineOptions(
                pointers.len() as i32,
                pointers.as_mut_ptr(),
                c"Jai LLVM code generation".as_ptr(),
            );
        }
        Ok(())
    }
}

fn validate_command_line_options(options: &[String]) -> Result<(), LlvmError> {
    for option in options {
        if !ALLOWED_COMMAND_LINE_OPTIONS.contains(&option.as_str()) {
            return Err(LlvmError::new(format!(
                "unsupported LLVM command-line option `{option}`; supported options: {}",
                ALLOWED_COMMAND_LINE_OPTIONS.join(", ")
            )));
        }
    }
    Ok(())
}

/// # Safety
/// `context` must be a live context owned by the library behind `api`.
unsafe fn enum_function_attribute(
    api: &bindings::Api,
    context: bindings::LLVMContextRef,
    name: &CStr,
) -> Result<(u32, bindings::LLVMAttributeRef), LlvmError> {
    // SAFETY: name is a live C string; context is retained by the admitted module.
    let kind = unsafe { api.LLVMGetEnumAttributeKindForName(name.as_ptr(), name.to_bytes().len()) };
    if kind == 0 {
        return Err(LlvmError::new(format!(
            "LLVM does not expose the `{}` function attribute",
            name.to_string_lossy()
        )));
    }
    // SAFETY: the enum kind was resolved by this same library and has no value.
    let attribute = unsafe { api.LLVMCreateEnumAttribute(context, kind, 0) };
    if attribute.is_null() {
        return Err(LlvmError::new(format!(
            "LLVMCreateEnumAttribute returned null for `{}`",
            name.to_string_lossy()
        )));
    }
    Ok((kind, attribute))
}

/// # Safety
/// `context` and `function` must be live handles from `api`, with `function`
/// owned by a module in `context`.
unsafe fn add_string_function_attribute(
    api: &bindings::Api,
    context: bindings::LLVMContextRef,
    function: bindings::LLVMValueRef,
    key: &str,
    value: &str,
) -> Result<(), LlvmError> {
    let key = c_string(key, "function attribute name")?;
    let value = c_string(value, "function attribute value")?;
    // SAFETY: the caller provides a live context from this library and both
    // string buffers remain live for their explicitly supplied lengths.
    let attribute = unsafe {
        api.LLVMCreateStringAttribute(
            context,
            key.as_ptr(),
            key.as_bytes().len() as u32,
            value.as_ptr(),
            value.as_bytes().len() as u32,
        )
    };
    if attribute.is_null() {
        return Err(LlvmError::new(format!(
            "LLVMCreateStringAttribute returned null for `{}`",
            key.to_string_lossy()
        )));
    }
    // SAFETY: the caller provides a live function in this context; attribute
    // was just created in that context and is attached at the function index.
    unsafe {
        api.LLVMAddAttributeAtIndex(
            function,
            bindings::_bindgen_ty_1::LLVMAttributeFunctionIndex as u32,
            attribute,
        );
    }
    Ok(())
}

/// # Safety
/// A non-null `message` must be an owned LLVM error message from `api`.
unsafe fn take_error_message(api: &bindings::Api, message: *mut c_char) -> String {
    if message.is_null() {
        return String::new();
    }
    // SAFETY: the caller transfers a valid NUL-terminated LLVM error message.
    let text = unsafe { std::ffi::CStr::from_ptr(message) }
        .to_string_lossy()
        .into_owned();
    // SAFETY: the caller transfers ownership, and it has not yet been freed.
    unsafe { api.LLVMDisposeErrorMessage(message) };
    text
}

fn c_string(value: &str, description: &str) -> Result<CString, LlvmError> {
    CString::new(value)
        .map_err(|_| LlvmError::new(format!("{description} contains an interior NUL")))
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    #[test]
    fn stock_pass_options_preserve_loop_unrolling_default_and_retained_controls() {
        let options = PassOptions::default();
        assert!(options.loop_unrolling);
        assert!(!options.reroll_loops);
        assert!(!options.disable_mem2reg);
    }

    #[test]
    fn rejects_command_line_flags_outside_the_supported_set() {
        let error = validate_command_line_options(&["-not-an-llvm-option".into()]).unwrap_err();
        assert!(error.to_string().contains("-not-an-llvm-option"));
        assert!(error.to_string().contains("-debug-pass-manager"));
    }

    #[test]
    fn codegen_process_fixes_mode_and_options_on_first_use() {
        use CodegenMode::{Normal, SourceAssembly};
        const CHILD: &str = "JAI_LLVM_OPTIONS_CONFLICT_CHILD";
        let Ok(case) = std::env::var(CHILD) else {
            for case in ["listing", "workspace", "flags"] {
                let output = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        &jai_test_support::child_test_path!(
                            codegen_process_fixes_mode_and_options_on_first_use
                        ),
                        "--nocapture",
                    ])
                    .env(CHILD, case)
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{case}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        };
        let flags = ["-debug-pass-manager".into()];
        let forbidden = ["-use-unknown-locations=Enable".into()];
        for mode in [Normal, SourceAssembly] {
            let Err(error) = CodegenProcess::claim(mode, &forbidden) else {
                panic!("accepted private option")
            };
            assert!(error.to_string().contains("unsupported LLVM"));
        }
        let conflict = |mode, options: &[String]| {
            let Err(error) = CodegenProcess::claim(mode, options) else {
                panic!("accepted mixed process options")
            };
            assert!(error.to_string().contains("differ within one process"));
        };
        match case.as_str() {
            "listing" => {
                let process = CodegenProcess::claim(SourceAssembly, &[]).unwrap();
                conflict(Normal, &[]);
                CodegenProcess::claim(SourceAssembly, &[]).unwrap();
                let machine = TargetMachine::new(
                    &process,
                    &jai_semantic_model::FrozenTarget::default(),
                    "generic",
                    "",
                    CodeGenLevel::None,
                    RelocationModel::Default,
                )
                .unwrap();
                let context = process.context().unwrap();
                let module = context.module("listing").unwrap();
                module.set_target(&machine).unwrap();
                let error = machine.emit_object(&module).unwrap_err();
                assert!(error.to_string().contains("source assembly process"));
            },
            "workspace" => {
                CodegenProcess::claim(Normal, &[]).unwrap();
                conflict(SourceAssembly, &[]);
                conflict(Normal, &flags);
            },
            "flags" => {
                CodegenProcess::claim(Normal, &flags).unwrap();
                CodegenProcess::claim(Normal, &flags).unwrap();
                conflict(Normal, &[]);
            },
            _ => unreachable!(),
        }
    }
}

#![feature(deref_patterns, once_cell_try)]
#![forbid(unsafe_code)]
#![recursion_limit = "512"]

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fmt::Write;
use std::ops::Deref;
use std::path::{Path, PathBuf};

use jai_abi::AbiPlan;
use jai_jir::{
    BinaryOp, Callee, CastKind, CheckKind, CompareOp, Function, InstructionKind, JirCapabilitySet,
    OverflowMode, PlaceId, PlaceRoot, Projection, Terminator, TypedConstantEnvironment, ValueId,
};
use jai_semantic_model::{
    AggregateKind, AggregateStore, ConstantInterner, ConstantValue, DataImage,
    DataImageRelocationTarget, FieldLayout, FrozenTarget, LayoutIdentity, LayoutStore,
    PrimitiveType, TargetOs, Type, TypeId, TypeInfoId, TypeInterner,
};

mod abi;
mod abi_plan;
mod body;
mod cgu;
mod constants;
mod context;
mod data_image;
mod debug;
mod evaluate;
mod function;
mod image_layout;
mod inline_asm;
mod ir_module;
mod literal;
mod llvm_intrinsics;
mod module;
mod runtime_checks;
mod scalar_ops;
mod startup;
mod toolchain;
mod type_lowering;
mod type_queries;
mod types;
mod wasm_helpers;
mod wasm_intrinsics;
mod wasm_runtime;

use std::rc::Rc;

pub use cgu::{
    CguOptions, CguOutput, CguPlan, CompiledCguObjects, NativeModuleBytes, NativeModuleOutput,
    ProcedureFormat, ProcedureView,
};
use jai_llvm::{Context, Function as LlFunction, Linkage, Module, Value, Visibility};
use jai_runtime_abi::snapshot::Requirement;
use jai_semantic_model::CheckHook;
use module::build_module;
#[cfg(test)]
use module::build_standalone_module;
use types::TypeCache;

use crate::body::LlvmEmissionFunction;
use crate::cgu::Partition;
use crate::ir_module::ModuleFunctions;
use crate::runtime_checks::CheckHooks;

impl From<jai_llvm::LlvmError> for CodegenError {
    fn from(error: jai_llvm::LlvmError) -> Self {
        use jai_llvm::LlvmErrorKind;

        let message = error.to_string();
        match error.kind() {
            LlvmErrorKind::Backend => Self::Llvm { message },
            LlvmErrorKind::LibraryUnavailable | LlvmErrorKind::MissingSymbols => {
                Self::LlvmUnavailable { message }
            },
            LlvmErrorKind::UnsupportedOption => Self::UnsupportedOption { message },
        }
    }
}

fn invalid(message: impl Into<String>) -> CodegenError {
    CodegenError::InvalidFunction(message.into())
}

fn unsupported_type(ty: TypeId, message: impl Into<String>) -> CodegenError {
    CodegenError::UnsupportedType {
        ty,
        message: message.into(),
    }
}

fn align(value: u64) -> Result<u32, CodegenError> {
    u32::try_from(value.max(1)).map_err(|_| invalid("alignment cannot be represented in LLVM"))
}

type NamedValues<'m, 'ctx> = BTreeMap<String, Rc<Value<'m, 'ctx>>>;
const WASM_WRITE_STRING: &str = "wasm_write_string";

pub use context::ContextPublication;
pub use jai_base::DebugSourceDocument;
pub use jai_llvm::{CodeGenLevel, CodegenMode, PassOptions, RelocationModel, SizeOptimization};
pub use startup::{NativeHostedStartup, WasmHostedStartup};
pub use toolchain::{
    LlvmCodegenOptions, LlvmDumpFormat, LlvmDumpRequest, LlvmDumpStage, LlvmOutputFormat,
    LlvmToolchain,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodegenError {
    /// Static initializers cannot preserve a symbolic relocation when
    /// a later constant write replaces only part of the referenced bytes.
    StaticSymbolicStorage {
        target: String,
    },
    SnapshotTarget {
        target: jai_semantic_model::TargetSpec,
        allocation: String,
    },
    Layout(jai_semantic_model::LayoutFailure),
    MissingType(TypeId),
    MissingValue(ValueId),
    MissingPlace(PlaceId),
    MissingConstant(jai_semantic_model::ConstId),
    AtSource {
        source: jai_jir::SourceSpan,
        error: Box<CodegenError>,
    },
    TypedConstantEnvironmentVerification(Vec<jai_jir::VerifyError>),
    TypedConstantVerification {
        function: String,
        errors: Vec<jai_jir::VerifyError>,
    },
    JirVerification {
        function: String,
        errors: Vec<jai_jir::VerifyError>,
    },
    UnsupportedType {
        ty: TypeId,
        message: String,
    },
    UnsupportedInstruction(String),
    UnsupportedTerminator(String),
    InvalidFunction(String),
    /// An authored operation violates a source constraint or lacks target support.
    SourceOperation {
        message: String,
    },
    /// The host refused the compiler stack required to emit a unit.
    CompilerStack {
        message: String,
    },
    /// The host LLVM library could not be loaded with its required entry points.
    LlvmUnavailable {
        message: String,
    },
    /// Requested LLVM options cannot be honored by the selected backend.
    UnsupportedOption {
        message: String,
    },
    Llvm {
        message: String,
    },
    Io {
        path: PathBuf,
        message: String,
    },
}

impl CodegenError {
    /// Retain the source of an operation that failed while lowering an
    /// instruction operand.
    pub fn at_source(self, source: Option<jai_jir::SourceSpan>) -> Self {
        match source {
            Some(source) if self.source_span().is_none() => Self::AtSource {
                source,
                error: Box::new(self),
            },
            _ => self,
        }
    }

    pub fn source_span(&self) -> Option<jai_jir::SourceSpan> {
        match self {
            Self::AtSource { source, .. } => Some(*source),
            _ => None,
        }
    }

    pub fn cause(&self) -> &Self {
        match self {
            Self::AtSource { error, .. } => error,
            _ => self,
        }
    }
}

/// Textual emission product. LLVM verifies it when consumed by the toolchain.
/// A caller publishing the raw text directly can use [`LlvmToolchain::verify_ir`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmittedLlvmModule {
    pub ir: String,
    pub snapshot_requirements: Vec<jai_runtime_abi::snapshot::Requirement>,
}

impl EmittedLlvmModule {
    /// Wrap external or hand-authored LLVM input with an explicit empty compiler
    /// snapshot requirement set.
    pub fn without_snapshot_requirements(ir: impl Into<String>) -> Self {
        Self {
            ir: ir.into(),
            snapshot_requirements: Vec::new(),
        }
    }
}

impl Deref for EmittedLlvmModule {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.ir
    }
}

impl fmt::Display for EmittedLlvmModule {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.ir)
    }
}

/// Debug records to emit in each object containing source information.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DebugFormat {
    Dwarf,
    CodeView,
}

/// Shared frozen semantic input and codegen policy. Each CGU owns the
/// transient layout and check caches used during its emission.
#[derive(Clone)]
pub struct ProgramCodegenContext<'a> {
    types: &'a TypeInterner,
    constants: &'a ConstantInterner,
    aggregates: Option<&'a AggregateStore>,
    frozen_image: Option<&'a jai_jir::FrozenSemanticImage>,
    target: &'a FrozenTarget,
    poison_uninitialized: bool,
    disable_redzone: bool,
    bulk_memory: bool,
    context_publication: ContextPublication,
    cast_bounds_check: jai_base::RuntimeCheckMode,
    array_bounds_check: bool,
    arithmetic_overflow_check: jai_base::RuntimeCheckMode,
    null_pointer_check: bool,
    check_hooks: CheckHooks,
    data_image: Option<data_image::NativeImage<'a>>,
    certified_native_inputs: Option<&'a jai_jir::NativeEmissionInputs>,
    debug_globals: Vec<jai_jir::DebugGlobal>,
    data_image_function_signatures:
        BTreeMap<String, (jai_semantic_model::ExecutableSignature, jai_abi::AbiPlan)>,
    global_data: Option<&'a BTreeMap<String, jai_semantic_model::NativeCompilerGlobal>>,
    windows_wmain: bool,
    program_exports: ProgramExports,
    global_exports: BTreeMap<String, Vec<String>>,
    debug_format: Option<DebugFormat>,
    debug_for_expansions: bool,
    llvm_debug_version: Option<(u32, u32, u32)>,
    optimized: bool,
    debug_documents: std::sync::Arc<jai_base::DebugSourceDocuments>,
    debug_origins: std::sync::Arc<[jai_jir::DebugInlineOrigin]>,
}

/// Keep alias publication order and index each body's external visibility once
/// for direct emission. A CGU borrows both from the shared program context.
#[derive(Clone, Default)]
struct ProgramExports {
    ordered: Vec<(String, String)>,
    direct: BTreeMap<String, bool>,
}

impl FromIterator<(String, String)> for ProgramExports {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(exports: I) -> Self {
        let ordered: Vec<_> = exports.into_iter().collect();
        let mut direct = BTreeMap::new();
        for (body, alias) in &ordered {
            *direct.entry(body.clone()).or_insert(false) |= body == alias;
        }
        Self { ordered, direct }
    }
}

impl ProgramExports {
    /// Publishing an alias does not publish its implementation name.
    fn direct_export(&self, body: &str) -> bool {
        self.direct.get(body) == Some(&true)
    }

    fn exported(&self, body: &str) -> bool {
        self.direct.contains_key(body)
    }

    fn iter(&self) -> std::slice::Iter<'_, (String, String)> {
        self.ordered.iter()
    }
}

#[derive(Default)]
struct CguState {
    layouts: RefCell<LayoutStore>,
}

pub struct LlvmModuleEmitter<'a> {
    program: std::sync::Arc<ProgramCodegenContext<'a>>,
    state: CguState,
    // Legacy standalone providers need not be Sync. Parallel certified
    // lowering uses its selected reflection records in `frozen_image`.
    type_infos: Option<&'a dyn jai_semantic_model::TypeInfoRead>,
}

impl<'a> Deref for LlvmModuleEmitter<'a> {
    type Target = ProgramCodegenContext<'a>;

    fn deref(&self) -> &Self::Target {
        &self.program
    }
}

impl std::ops::DerefMut for LlvmModuleEmitter<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        std::sync::Arc::make_mut(&mut self.program)
    }
}

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn is_wasm64(&self) -> bool {
        self.target.physical() == jai_semantic_model::Target::Wasm64
    }

    pub(crate) fn jir_capabilities(&self) -> JirCapabilitySet {
        JirCapabilitySet::llvm_for(self.target.physical())
    }

    pub fn new(
        types: &'a TypeInterner,
        constants: &'a ConstantInterner,
        target: &'a FrozenTarget,
    ) -> Self {
        Self::with_stores(types, constants, None, target)
    }
    pub fn new_with_aggregates(
        types: &'a TypeInterner,
        constants: &'a ConstantInterner,
        aggregates: &'a AggregateStore,
        target: &'a FrozenTarget,
    ) -> Self {
        Self::with_stores(types, constants, Some(aggregates), target)
    }
    fn with_stores(
        types: &'a TypeInterner,
        constants: &'a ConstantInterner,
        aggregates: Option<&'a AggregateStore>,
        target: &'a FrozenTarget,
    ) -> Self {
        Self {
            program: std::sync::Arc::new(ProgramCodegenContext {
                types,
                constants,
                aggregates,
                frozen_image: None,
                target,
                poison_uninitialized: false,
                disable_redzone: false,
                bulk_memory: false,
                context_publication: ContextPublication::ExecutableCell,
                cast_bounds_check: jai_base::RuntimeCheckMode::FATAL,
                array_bounds_check: true,
                arithmetic_overflow_check: jai_base::RuntimeCheckMode::NONFATAL,
                null_pointer_check: true,
                check_hooks: CheckHooks::default(),
                data_image: None,
                certified_native_inputs: None,
                debug_globals: Vec::new(),
                data_image_function_signatures: BTreeMap::new(),
                global_data: None,
                windows_wmain: false,
                program_exports: ProgramExports::default(),
                global_exports: BTreeMap::new(),
                debug_format: None,
                debug_for_expansions: false,
                llvm_debug_version: None,
                optimized: false,
                debug_documents: Default::default(),
                debug_origins: Default::default(),
            }),
            state: CguState::default(),
            type_infos: None,
        }
    }

    /// Permit LLVM memory intrinsics that may call libc only when the target supplies
    /// bulk memory instructions or the final link provides C memory routines.
    pub fn with_bulk_memory(mut self, enabled: bool) -> Self {
        self.bulk_memory = enabled && !self.target.freestanding();
        self
    }

    /// Select how the linked runtime observes changes to the lexical Context.
    /// Targets without a runtime provider never publish a second binding.
    pub fn with_context_publication(mut self, publication: ContextPublication) -> Self {
        self.context_publication = publication;
        self
    }

    pub fn with_poison_uninitialized(mut self, enabled: bool) -> Self {
        self.poison_uninitialized = enabled;
        self
    }

    pub fn with_cast_bounds_check(mut self, mode: jai_base::RuntimeCheckMode) -> Self {
        self.cast_bounds_check = mode;
        self
    }
    pub fn with_array_bounds_check(mut self, enabled: bool) -> Self {
        self.array_bounds_check = enabled;
        self
    }
    pub fn with_arithmetic_overflow_check(mut self, mode: jai_base::RuntimeCheckMode) -> Self {
        self.arithmetic_overflow_check = mode;
        self
    }
    pub fn with_null_pointer_check(mut self, enabled: bool) -> Self {
        self.null_pointer_check = enabled;
        self
    }
    /// Select check-failure procedures for a standalone module. Local bodies
    /// and aliases supply their convention; external providers use the C ABI.
    /// Certified programs derive their hooks from their own definitions and aliases.
    pub fn with_check_hooks(mut self, hooks: impl IntoIterator<Item = String>) -> Self {
        let mut defined = CheckHooks::default();
        for hook in hooks
            .into_iter()
            .filter_map(|symbol| CheckHook::from_symbol(&symbol))
        {
            defined.select_external(hook);
        }
        self.check_hooks = defined;
        self
    }
    pub fn with_disable_redzone(mut self, enabled: bool) -> Self {
        self.disable_redzone = enabled;
        self
    }
    /// Enable the target default (CodeView on Windows, DWARF elsewhere) or disable debug output.
    pub fn with_debug_info(mut self, enabled: bool) -> Self {
        self.debug_format = enabled.then_some(match self.target.os() {
            jai_semantic_model::TargetOs::Windows => DebugFormat::CodeView,
            _ => DebugFormat::Dwarf,
        });
        self
    }

    /// Select the resolved output format, including explicit DWARF on Windows.
    /// `None` disables debug output, including source projection.
    pub fn with_debug_format(mut self, format: Option<DebugFormat>) -> Result<Self, CodegenError> {
        if format == Some(DebugFormat::CodeView)
            && self.target.os() != jai_semantic_model::TargetOs::Windows
        {
            return Err(CodegenError::UnsupportedOption {
                message: "CodeView debug information requires a Windows target".into(),
            });
        }
        self.debug_format = format;
        Ok(self)
    }

    pub fn with_debug_for_expansions(mut self, enabled: bool) -> Self {
        self.debug_for_expansions = enabled;
        self
    }
    pub fn with_loaded_llvm_debug_producer(mut self) -> Result<Self, CodegenError> {
        let llvm = jai_llvm::Llvm::load()?;
        self.llvm_debug_version = Some(llvm.version());
        Ok(self)
    }
    /// Select optimization-sensitive lowering and matching debug metadata
    /// from the same pipeline settings used for code generation.
    pub fn with_optimization(mut self, options: &LlvmCodegenOptions) -> Self {
        self.optimized = options.is_optimized();
        self
    }
    pub fn with_debug_documents(
        mut self,
        documents: impl IntoIterator<Item = DebugSourceDocument>,
    ) -> Result<Self, CodegenError> {
        self.debug_documents = jai_base::DebugSourceDocuments::from_documents(documents)
            .map_err(|error| CodegenError::InvalidFunction(error.to_string()))?
            .into();
        Ok(self)
    }
    /// Attach source-owned globals when their program has no initializer body.
    pub fn with_debug_globals(mut self, globals: Vec<jai_jir::DebugGlobal>) -> Self {
        self.debug_globals = globals;
        self
    }
    pub fn with_debug_origins(
        mut self,
        origins: impl IntoIterator<Item = jai_jir::DebugInlineOrigin>,
    ) -> Self {
        self.debug_origins = origins.into_iter().collect();
        self
    }
    pub fn with_data_image(mut self, image: &'a DataImage) -> Self {
        self.data_image = Some(data_image::NativeImage::new(
            image,
            jai_jir::NativeImageSymbols::RootsAndAllocations,
        ));
        self
    }

    /// Bind each function relocation symbol to its exact signature and target ABI plan.
    pub fn with_data_image_function_signatures(
        mut self,
        signatures: BTreeMap<String, (jai_semantic_model::ExecutableSignature, jai_abi::AbiPlan)>,
    ) -> Self {
        self.data_image_function_signatures = signatures;
        self
    }
    pub fn with_type_infos(mut self, type_infos: &'a dyn jai_semantic_model::TypeInfoRead) -> Self {
        self.type_infos = Some(type_infos);
        self
    }

    pub fn with_frozen_image(mut self, image: &'a jai_jir::FrozenSemanticImage) -> Self {
        self.frozen_image = Some(image);
        self
    }

    pub fn with_global_data(
        mut self,
        data: &'a BTreeMap<String, jai_semantic_model::NativeCompilerGlobal>,
    ) -> Self {
        self.global_data = Some(data);
        self
    }

    /// Replace the Runtime_Support `main` export with the wide CRT adapter.
    /// Enable only for hosted Windows programs, never for authored C entries.
    pub fn with_windows_wmain(mut self, enabled: bool) -> Self {
        self.windows_wmain = enabled;
        self
    }

    /// Publish quoted `#program_export` procedure names as LLVM aliases of
    /// their canonical internal definitions. Internal calls keep their ABI.
    pub fn with_program_exports(
        mut self,
        exports: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.program_exports = exports.into_iter().collect();
        self
    }

    pub fn with_global_exports(mut self, exports: impl IntoIterator<Item = String>) -> Self {
        self.global_exports = exports
            .into_iter()
            .map(|name| (name.clone(), vec![name]))
            .collect();
        self
    }

    /// Emit the verified scalar JIR subset as textual LLVM IR. This is the
    /// backend boundary: semantic layouts and ABI metadata enter here, and no
    /// LLVM type inference is used to decide the source representation.
    pub fn emit_module(
        &self,
        functions: &[(&str, &Function)],
    ) -> Result<EmittedLlvmModule, CodegenError> {
        self.emit_module_with_typed_environment(functions, None)
    }

    pub fn emit_module_with_typed_environment(
        &self,
        functions: &[(&str, &Function)],
        provided: Option<&TypedConstantEnvironment<'_>>,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        let mut ordered_functions = functions.to_vec();
        ordered_functions.sort_by_key(|(name, _)| *name);
        self.emit_module_with_typed_environment_impl(
            ir_module::ModuleFunctions::Standalone(&ordered_functions),
            provided,
        )
    }

    /// Emit a sealed program through its own semantic image. Certification
    /// already established its types, layouts, and executable edges.
    pub fn emit_executable_graph(
        &mut self,
        program: &'a jai_jir::CertifiedJirProgram,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        self.emit_executable_graph_impl(program, None)
    }

    /// Reuse the debug rows already selected for source-companion publication.
    /// Reject a different program or expansion policy before touching emitter state.
    pub fn emit_executable_graph_with_prepared_debug(
        &mut self,
        program: &'a jai_jir::CertifiedJirProgram,
        debug: &jai_jir::PreparedNativeDebug<'_>,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        self.validate_debug_projection(program, Some(debug))?;
        self.emit_executable_graph_impl(program, Some(debug))
    }

    fn validate_debug_projection(
        &self,
        program: &jai_jir::CertifiedJirProgram,
        debug: Option<&jai_jir::PreparedNativeDebug<'_>>,
    ) -> Result<(), CodegenError> {
        if debug.is_some_and(|debug| {
            self.debug_format.is_none() || !debug.matches(program, self.debug_for_expansions)
        }) {
            return Err(CodegenError::InvalidFunction(
                "prepared native debug projection does not match the LLVM emission".into(),
            ));
        }
        Ok(())
    }

    fn emit_executable_graph_impl(
        &mut self,
        program: &'a jai_jir::CertifiedJirProgram,
        debug: Option<&jai_jir::PreparedNativeDebug<'_>>,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        let (prepared, functions) = self.prepare_program(program)?;
        let environment = TypedConstantEnvironment::from_frozen(program.image());
        prepared.emit_module_with_typed_environment_impl(
            ir_module::ModuleFunctions::Certified {
                program,
                functions: &functions,
                debug,
            },
            Some(&environment),
        )
    }

    /// Join the sealed bodies with their symbols and resolve check hooks before
    /// partitioning: a reporting edge can target a definition in another unit.
    /// Bind only a local emitter: even a failed admission must leave subsequent
    /// certified requests and the caller's standalone configuration independent.
    fn prepare_program(
        &self,
        program: &'a jai_jir::CertifiedJirProgram,
    ) -> Result<(Self, Vec<cgu::Body<'a>>), CodegenError> {
        if !std::ptr::eq(self.types, program.image().types())
            || !std::ptr::eq(self.constants, program.image().constants())
            || self
                .aggregates
                .is_some_and(|aggregates| !std::ptr::eq(aggregates, program.image().aggregates()))
            || !self
                .target
                .semantic()
                .same_semantics(program.image().target())
        {
            return Err(CodegenError::InvalidFunction(
                "certified JIR program does not belong to this LLVM emitter".into(),
            ));
        }
        let native_inputs = program.native_inputs().ok_or_else(|| {
            CodegenError::InvalidFunction(
                "certified native emission requires sealed native inputs".into(),
            )
        })?;
        #[allow(
            clippy::mutable_key_type,
            reason = "the source line-index cache is not part of ExecutableBodyKey ordering"
        )]
        let names = native_inputs.emission_names();
        let mut prepared = ProgramCodegenContext {
            aggregates: Some(program.image().aggregates()),
            frozen_image: Some(program.image()),
            data_image: native_inputs
                .data_image()
                .map(|image| data_image::NativeImage::new(image, native_inputs.image_symbols())),
            certified_native_inputs: Some(native_inputs),
            debug_globals: native_inputs.debug_globals().to_vec(),
            global_data: Some(native_inputs.opaque_globals()),
            debug_documents: self.debug_documents.clone(),
            debug_origins: self.debug_origins.clone(),
            program_exports: ProgramExports::default(),
            global_exports: BTreeMap::new(),
            data_image_function_signatures: BTreeMap::new(),
            check_hooks: CheckHooks::default(),
            ..**self
        };
        let mut hooks = CheckHooks::default();
        prepared.program_exports = native_inputs
            .exports()
            .iter()
            .map(|export| {
                let source = &names[&export.body];
                hooks.admit(
                    &export.exported_symbol,
                    || {
                        program
                            .graph()
                            .function(&export.body)
                            .expect("sealed export")
                    },
                    self.types,
                )?;
                Ok((source.clone(), export.exported_symbol.clone()))
            })
            .collect::<Result<_, CodegenError>>()?;
        for export in native_inputs.global_exports() {
            prepared
                .global_exports
                .entry(export.storage_symbol.clone())
                .or_default()
                .push(export.exported_symbol.clone());
        }
        {
            for (index, target) in native_inputs.function_relocations() {
                let (symbol, signature, plan) = match target {
                    jai_jir::NativeFunctionTarget::Body(key) => {
                        let name = names.get(key).ok_or_else(|| {
                            CodegenError::InvalidFunction(format!(
                                "native function relocation {index} has no emitted body name"
                            ))
                        })?;
                        let function = program.graph().function(key).ok_or_else(|| {
                            CodegenError::InvalidFunction(format!(
                                "native function relocation {index} has no exact body"
                            ))
                        })?;
                        let signature = function.signatures.get(&function.signature).ok_or_else(
                            || {
                                CodegenError::InvalidFunction(format!(
                                    "native function relocation {index} has no callable signature"
                                ))
                            },
                        )?;
                        (name, signature, program.abi_plan(key))
                    },
                    jai_jir::NativeFunctionTarget::External(address) => (
                        &address.symbol,
                        &address.signature,
                        native_inputs.external_abi_plan(index),
                    ),
                };
                let plan = plan.ok_or_else(|| {
                    CodegenError::InvalidFunction(format!(
                        "native function relocation {index} for `{symbol}` has no sealed ABI plan"
                    ))
                })?;
                if let Some((previous_signature, previous_plan)) =
                    prepared.data_image_function_signatures.get(symbol)
                {
                    if previous_signature != signature || previous_plan != plan {
                        return Err(CodegenError::InvalidFunction(format!(
                            "data-image function symbol `{symbol}` has conflicting exact signatures"
                        )));
                    }
                } else {
                    prepared
                        .data_image_function_signatures
                        .insert(symbol.clone(), (signature.clone(), plan.clone()));
                }
            }
            if jai_jir::native_data_relocations(
                native_inputs.data_image(),
                native_inputs.opaque_globals(),
            )
            .any(|(index, relocation)| {
                matches!(
                    &relocation.target,
                    jai_semantic_model::DataImageRelocationTarget::Function(_)
                ) && !native_inputs.function_relocations().contains_key(&index)
            }) {
                return Err(CodegenError::InvalidFunction(
                    "certified data image is missing an exact function relocation binding".into(),
                ));
            }
        }
        // The seal already checked the graph under its certified capabilities.
        // Recheck only when the emitter lacks a capability allowed by that seal.
        let capabilities = self.jir_capabilities();
        if capabilities.union(program.capabilities()) != capabilities {
            jai_jir::EffectSummary::verify_call_graph(program.graph(), capabilities).map_err(
                |errors| CodegenError::JirVerification {
                    function: "<executable graph>".into(),
                    errors,
                },
            )?;
        }
        let bodies = native_inputs
            .body_order()
            .iter()
            .map(|key| {
                let body = program.certified_function(key).expect("sealed body order");
                let name = names[key].as_str();
                hooks.admit(name, || body.function(), self.types)?;
                Ok((name, body))
            })
            .collect::<Result<_, CodegenError>>()?;
        prepared.check_hooks = hooks;
        let emitter = Self {
            program: std::sync::Arc::new(prepared),
            state: CguState::default(),
            type_infos: self.type_infos,
        };
        Ok((emitter, bodies))
    }

    fn symbol(&self, symbol: &str) -> String {
        jai_jir::native_symbol(symbol).into_owned()
    }
}

fn llvm_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("\\{byte:02X}")).collect()
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;

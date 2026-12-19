use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use jai_abi::AbiPlan;
use jai_semantic_model::ExecutableProviderDeclaration;

use super::*;

static NEXT_PROGRAM_INCARNATION: AtomicU64 = AtomicU64::new(1);

/// An identity for one sealed executable program in this process.
///
/// The identity is deliberately independent of a [`ExecutableBodyKey`].
/// Body keys identify semantic bodies; this identity distinguishes separate
/// immutable executable products that happen to contain the same bodies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JirProgramIncarnation(NonZeroU64);

impl JirProgramIncarnation {
    /// Allocate an identity that will not be reused during this process.
    pub fn fresh() -> Self {
        let raw = NEXT_PROGRAM_INCARNATION
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .expect("JIR program incarnation space exhausted");
        Self(NonZeroU64::new(raw).expect("JIR program incarnations are nonzero"))
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }
}

/// One exact source-selected foreign use in a certified JIR program.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ForeignUseSite {
    Descriptor {
        offset: u64,
    },
    Global {
        offset: u64,
    },
    Instruction(ExecutableInstructionSite),
    Terminator {
        body: ExecutableBodyKey,
        block: BlockId,
    },
}

/// A selected provider binding at one global, instruction or host-effect terminator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedForeignUse {
    site: ForeignUseSite,
    request: jai_semantic_model::ForeignBindingRequest,
    diagnostic: Option<SourceSpan>,
}

impl SelectedForeignUse {
    fn new(
        site: ForeignUseSite,
        request: jai_semantic_model::ForeignBindingRequest,
        diagnostic: Option<SourceSpan>,
    ) -> Self {
        Self {
            site,
            request,
            diagnostic,
        }
    }

    pub fn site(&self) -> &ForeignUseSite {
        &self.site
    }

    pub fn request(&self) -> &jai_semantic_model::ForeignBindingRequest {
        &self.request
    }

    pub fn diagnostic(&self) -> Option<SourceSpan> {
        self.diagnostic
    }
}

/// Exact foreign uses reachable from one compile-time executable entry.
///
/// Only [`CertifiedJirProgram::native_activation_input`] issues this input.
/// Within one program incarnation and entry, the sealed graph and selected
/// uses cannot change. Those two identities authenticate the whole input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeActivationInput {
    incarnation: JirProgramIncarnation,
    entry: ExecutableBodyKey,
    uses: Arc<[SelectedForeignUse]>,
}

impl NativeActivationInput {
    pub fn incarnation(&self) -> JirProgramIncarnation {
        self.incarnation
    }

    pub fn entry(&self) -> &ExecutableBodyKey {
        &self.entry
    }

    pub fn uses(&self) -> &[SelectedForeignUse] {
        &self.uses
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeInputError {
    UnknownBody(ExecutableBodyKey),
    WrongUniverse {
        expected: jai_semantic_model::SemanticUniverseId,
        actual: jai_semantic_model::SemanticUniverseId,
    },
    WrongStage {
        expected: ExecutableStage,
        actual: ExecutableStage,
    },
    MissingSelectedUse(ExecutableBodyKey),
    ConflictingUse(ForeignUseSite),
}

impl std::fmt::Display for NativeInputError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownBody(body) => write!(formatter, "unknown executable body {body:?}"),
            Self::WrongUniverse { .. } => {
                formatter.write_str("native activation input belongs to another semantic universe")
            },
            Self::WrongStage { expected, actual } => {
                write!(
                    formatter,
                    "native activation requires {expected:?} stage, got {actual:?}"
                )
            },
            Self::MissingSelectedUse(body) => {
                write!(formatter, "certified body {body:?} has no selected-use row")
            },
            Self::ConflictingUse(site) => {
                write!(formatter, "conflicting selected foreign uses at {site:?}")
            },
        }
    }
}

impl std::error::Error for NativeInputError {}

/// Storage identity shared by CTFE products in one workspace, not by targets.
pub fn ctfe_global_symbol(owner: jai_semantic_model::MetadataOwnerId, symbol: &str) -> String {
    ctfe_symbol(owner, symbol)
}

fn ctfe_symbol(owner: MetadataOwnerId, symbol: impl std::fmt::Display) -> String {
    format!("__jai_ctfe_{}_{symbol}", owner.0)
}

/// Literal site identities belong to the issuing workspace, not a byte pool.
pub fn ctfe_literal_symbol(owner: MetadataOwnerId, site: u32) -> String {
    ctfe_symbol(owner, format_args!("__jai_view_{site}"))
}

/// Optional CTFE storage dependencies selected by lowering. Only explicit
/// array declarations can be imported from the descriptor image.
pub struct CtfeGlobalImages {
    pub globals: Arc<jai_semantic_model::DataImage>,
    pub descriptors: Option<CtfeDescriptorImage>,
}

/// Lowered descriptor storage before sealing. Private constants can require
/// foreign bindings even when the image exports no writable literal arrays.
pub struct CtfeDescriptorImage {
    pub image: Arc<jai_semantic_model::DataImage>,
    /// Literal site and declared array type, in discovery order.
    pub arrays: Vec<(u32, TypeId)>,
}

/// Initializers sealed with this CTFE entry. Offsets in each foreign-use
/// list belong only to that image, in relocation order.
#[derive(Debug)]
pub struct CtfeGlobals {
    pub data: Arc<jai_semantic_model::DataImage>,
    pub foreign: Vec<SelectedForeignUse>,
    pub descriptors: Option<DescriptorInitializers>,
}

/// The exact descriptor image with selected foreign addresses or writable arrays.
#[derive(Debug)]
pub struct DescriptorInitializers {
    pub image: Arc<jai_semantic_model::DataImage>,
    pub foreign: Vec<SelectedForeignUse>,
    /// Only these symbols may escape the descriptor image. Sizes are logical bytes.
    pub arrays: jai_base::HashMap<String, u64>,
}

/// The immutable, certified executable product for one exact JIR graph.
///
/// The graph and frozen image are private so callers cannot replace one
/// independently after certification. Functions are projected as
/// [`CertifiedJirFunction`] values by exact body key; a signature is only
/// shape metadata and is never a program lookup key.
#[derive(Debug)]
pub struct CertifiedJirProgram {
    graph: ExecutableGraph,
    image: FrozenSemanticImage,
    incarnation: JirProgramIncarnation,
    root_kind: JirRootKind,
    native_calls: native_inputs::NativeCalls,
    callable_targets: BTreeMap<jai_semantic_model::ExecutableCallableIdentity, ExecutableBodyKey>,
    capabilities: JirCapabilitySet,
    effects: BTreeMap<ExecutableBodyKey, EffectSummary>,
    abi_plans: BTreeMap<AbiPlanSubject, AbiPlan>,
    selected_foreign_uses: BTreeMap<ExecutableBodyKey, Arc<[SelectedForeignUse]>>,
    ctfe_globals: Option<Box<CtfeGlobals>>,
    native_inputs: Option<NativeEmissionInputs>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum AbiPlanSubject {
    Body(u32),
    Instruction(u32, InstId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JirRootKind {
    Program { entry: ExecutableBodyKey },
    Artifact,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JirCertificationIdentity {
    pub universe: jai_semantic_model::SemanticUniverseId,
    pub target: TargetSpec,
    pub execution_owner: MetadataOwnerId,
}

/// A checked callable value's selection of one actual graph-root definition.
///
/// The source selector can lack the executable's stage/version qualification.
/// It grants no additional body: sealing authenticates the exact root and ABI
/// before retaining this projection in the program's callable-target table.
pub struct CallableValueRoot {
    pub callable: jai_semantic_model::ExecutableCallableIdentity,
    pub body: ExecutableBodyKey,
    pub source_type: jai_semantic_model::TypeId,
    pub signature: jai_semantic_model::ExecutableSignature,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeProcedureExport {
    pub body: ExecutableBodyKey,
    pub exported_symbol: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeGlobalExport {
    /// Exact root of this program's native data image.
    pub storage_symbol: String,
    /// Target-visible symbol for a source global's addressable storage.
    pub exported_symbol: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeForeignAddress {
    pub provider: ExecutableProviderDeclaration,
    pub symbol: String,
    pub signature: jai_semantic_model::ExecutableSignature,
    pub library: Option<jai_semantic_model::ResolvedLibraryRequest>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeFunctionTarget {
    Body(ExecutableBodyKey),
    External(Box<NativeForeignAddress>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NativeDataSite {
    ImageRelocation { index: usize },
    CompilerGlobalRelocation { symbol: String, index: usize },
}

impl std::fmt::Display for NativeDataSite {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ImageRelocation { index } => write!(output, "image relocation {index}"),
            Self::CompilerGlobalRelocation { symbol, index } => {
                write!(output, "Compiler global `{symbol}` relocation {index}")
            },
        }
    }
}

pub fn native_data_relocations<'a>(
    image: Option<&'a jai_semantic_model::DataImage>,
    globals: &'a BTreeMap<String, jai_semantic_model::NativeCompilerGlobal>,
) -> impl Iterator<Item = (NativeDataSite, &'a jai_semantic_model::DataImageRelocation)> {
    image
        .into_iter()
        .flat_map(|image| image.relocations.iter().enumerate())
        .map(|(index, relocation)| (NativeDataSite::ImageRelocation { index }, relocation))
        .chain(globals.iter().flat_map(|(symbol, global)| {
            global
                .relocations
                .iter()
                .enumerate()
                .map(move |(index, relocation)| {
                    (
                        NativeDataSite::CompilerGlobalRelocation {
                            symbol: symbol.clone(),
                            index,
                        },
                        relocation,
                    )
                })
        }))
}

/// Which logical image names a producer can reference as linker symbols.
/// Relocations can always address any allocation, including its interior.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeImageSymbols {
    Roots,
    RootsAndAllocations,
}

/// Immutable native inputs retained by the same owner that certifies the graph.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeEmissionInputs {
    output_projection: jai_semantic_model::PreparedAllocationProjection,
    data_image: Option<jai_semantic_model::DataImage>,
    image_symbols: NativeImageSymbols,
    /// Compiler-created byte globals captured after the semantic image is
    /// frozen, then retained with this native product for emission.
    opaque_globals: BTreeMap<String, jai_semantic_model::NativeCompilerGlobal>,
    compiler_sections: BTreeMap<String, jai_semantic_model::NativeSection>,
    /// Source global debug records are independent of initializer bodies;
    /// data-image globals can exist when there is no runtime initializer.
    debug_globals: Vec<DebugGlobal>,
    emission_names: BTreeMap<ExecutableBodyKey, String>,
    generated_declaration_names: bool,
    // Consumed at sealing, including defaults not materialized in the image.
    static_bodies: Vec<ExecutableBodyKey>,
    // None for providers of named storage. Otherwise only the listed
    // source-independent roots require their supplied spelling.
    named_storage: Option<BTreeSet<String>>,
    /// Original selected root/edge order, retained for native emission.
    body_order: Vec<ExecutableBodyKey>,
    check_hooks: Vec<ExecutableBodyKey>,
    exports: Vec<NativeProcedureExport>,
    /// Exported source globals are separate from procedure roots: their bytes
    /// are retained by the data image or ordinary global definitions.
    global_exports: Vec<NativeGlobalExport>,
    function_relocations: BTreeMap<NativeDataSite, NativeFunctionTarget>,
    external_abi_plans: BTreeMap<NativeDataSite, AbiPlan>,
    external_callables:
        BTreeMap<jai_semantic_model::ExecutableCallableIdentity, Box<NativeForeignAddress>>,
}

impl NativeEmissionInputs {
    pub fn new(
        mut data_image: Option<jai_semantic_model::DataImage>,
        mut opaque_globals: BTreeMap<String, jai_semantic_model::NativeCompilerGlobal>,
        emission_names: BTreeMap<ExecutableBodyKey, String>,
        body_order: Vec<ExecutableBodyKey>,
        exports: Vec<NativeProcedureExport>,
        function_relocations: BTreeMap<NativeDataSite, NativeFunctionTarget>,
        output_projection: jai_semantic_model::PreparedAllocationProjection,
    ) -> Self {
        for (site, target) in &function_relocations {
            let relocation = match site {
                NativeDataSite::ImageRelocation { index } => data_image
                    .as_mut()
                    .and_then(|image| image.relocations.get_mut(*index)),
                NativeDataSite::CompilerGlobalRelocation { symbol, index } => opaque_globals
                    .get_mut(symbol)
                    .and_then(|global| global.relocations.get_mut(*index)),
            };
            if let NativeFunctionTarget::Body(body) = target
                && let Some(name) = emission_names.get(body)
                && let Some(relocation) = relocation
                && let jai_semantic_model::DataImageRelocationTarget::Function(symbol) =
                    &mut relocation.target
            {
                *symbol = name.clone();
            }
        }
        Self {
            output_projection,
            data_image,
            image_symbols: NativeImageSymbols::RootsAndAllocations,
            opaque_globals,
            compiler_sections: BTreeMap::new(),
            debug_globals: Vec::new(),
            emission_names,
            generated_declaration_names: false,
            static_bodies: Vec::new(),
            named_storage: None,
            body_order,
            check_hooks: Vec::new(),
            exports,
            global_exports: Vec::new(),
            function_relocations,
            external_abi_plans: BTreeMap::new(),
            external_callables: BTreeMap::new(),
        }
    }

    /// Declaration names are generated implementation details,
    /// not an external interface. Sealing still checks every use. Standalone
    /// producers that supply their own names retain external linkage by default.
    pub fn with_generated_declaration_names(mut self) -> Self {
        self.generated_declaration_names = true;
        self
    }

    /// Storage names are generated except for independently named roots.
    /// Exports are handled separately: an alias need not expose its target.
    pub fn with_generated_storage(mut self, named: impl Iterator<Item = String>) -> Self {
        self.named_storage = Some(named.collect());
        self
    }

    /// Whether a storage symbol is owned solely by this compilation.
    pub fn is_generated_storage(&self, symbol: &str) -> bool {
        self.named_storage
            .as_ref()
            .is_some_and(|named| !named.contains(symbol))
    }

    /// Look up the selected ABI for an external body constant.
    pub fn external_callable(
        &self,
        callable: &jai_semantic_model::ExecutableCallableIdentity,
    ) -> Option<&NativeForeignAddress> {
        self.external_callables.get(callable).map(Box::as_ref)
    }

    fn foreign_addresses(&self) -> impl Iterator<Item = &NativeForeignAddress> {
        self.function_relocations
            .values()
            .filter_map(|target| match target {
                NativeFunctionTarget::External(address) => Some(address.as_ref()),
                NativeFunctionTarget::Body(_) => None,
            })
            .chain(self.external_callables.values().map(Box::as_ref))
    }

    /// Resolve a scalar callable in the frozen native universe. Discovery labels
    /// are not linkage authority, even when they appear in a constant record.
    pub fn callable_symbol(
        &self,
        callable: &jai_semantic_model::ExecutableCallableIdentity,
        universe: jai_semantic_model::SemanticUniverseId,
    ) -> Option<&str> {
        let body = ExecutableBodyKey::from_callable_identity(
            callable,
            universe,
            crate::ExecutableStage::Runtime,
        );
        self.emission_names
            .get(&body)
            .map(String::as_str)
            .or_else(|| {
                self.external_callable(callable)
                    .map(|address| address.symbol.as_str())
            })
    }

    pub fn data_image(&self) -> Option<&jai_semantic_model::DataImage> {
        self.data_image.as_ref()
    }

    pub fn with_image_symbols(mut self, symbols: NativeImageSymbols) -> Self {
        self.image_symbols = symbols;
        self
    }

    pub fn image_symbols(&self) -> NativeImageSymbols {
        self.image_symbols
    }

    pub fn output_projection(&self) -> &jai_semantic_model::PreparedAllocationProjection {
        &self.output_projection
    }

    pub fn opaque_globals(&self) -> &BTreeMap<String, jai_semantic_model::NativeCompilerGlobal> {
        &self.opaque_globals
    }

    /// All Compiler-declared sections realized by this target, including
    /// empty sections. The separately placed globals own their symbol and
    /// alignment, contents, and original relocation sites.
    pub fn compiler_sections(&self) -> &BTreeMap<String, jai_semantic_model::NativeSection> {
        &self.compiler_sections
    }
    pub fn with_compiler_sections(
        mut self,
        sections: BTreeMap<String, jai_semantic_model::NativeSection>,
    ) -> Self {
        self.compiler_sections = sections;
        self
    }

    pub fn with_debug_globals(mut self, debug_globals: Vec<DebugGlobal>) -> Self {
        self.debug_globals = debug_globals;
        self
    }

    pub fn debug_globals(&self) -> &[DebugGlobal] {
        &self.debug_globals
    }

    pub fn emission_names(&self) -> &BTreeMap<ExecutableBodyKey, String> {
        &self.emission_names
    }

    /// Original output-selection order of the certified executable bodies.
    pub fn body_order(&self) -> &[ExecutableBodyKey] {
        &self.body_order
    }

    /// Definitions selected by implicit runtime checks, not by a public name.
    /// A check provider can still publish an alias or be the program entry.
    pub fn with_check_hooks(mut self, hooks: Vec<ExecutableBodyKey>) -> Self {
        self.check_hooks = hooks;
        self
    }

    pub fn exports(&self) -> &[NativeProcedureExport] {
        &self.exports
    }

    pub fn with_global_exports(mut self, exports: Vec<NativeGlobalExport>) -> Self {
        self.global_exports = exports;
        self
    }

    pub fn global_exports(&self) -> &[NativeGlobalExport] {
        &self.global_exports
    }

    pub fn function_relocations(&self) -> &BTreeMap<NativeDataSite, NativeFunctionTarget> {
        &self.function_relocations
    }

    pub fn external_abi_plan(&self, relocation: &NativeDataSite) -> Option<&AbiPlan> {
        self.external_abi_plans.get(relocation)
    }
}

/// A borrow that admits execution through the VM's certified-program adapter.
#[derive(Clone, Copy, Debug)]
pub struct RunnableJirProgram<'a> {
    owner: &'a CertifiedJirProgram,
}

impl<'a> RunnableJirProgram<'a> {
    pub fn owner(self) -> &'a CertifiedJirProgram {
        self.owner
    }

    pub fn entry(self) -> &'a ExecutableBodyKey {
        match &self.owner.root_kind {
            JirRootKind::Program { entry } => entry,
            JirRootKind::Artifact => unreachable!("only Program owners yield runnable borrows"),
        }
    }
}

/// A borrowed body of one immutable certified program.
///
/// Neither the body nor its owner can be replaced independently.
///
/// ```compile_fail
/// use jai_jir::{CertifiedJirFunction, CertifiedJirProgram, ExecutableBodyKey, Function};
/// fn replace<'a>(
///     program: &'a CertifiedJirProgram,
///     key: &'a ExecutableBodyKey,
///     function: &'a Function,
/// ) -> CertifiedJirFunction<'a> {
///     CertifiedJirFunction { program, key, function, effects: program.effects(key).unwrap() }
/// }
/// ```
///
/// ```compile_fail,E0505
/// use jai_jir::CertifiedJirProgram;
/// fn outlive(program: CertifiedJirProgram) {
///     let entry = program.runnable().unwrap().entry();
///     let function = program.certified_function(entry).unwrap();
///     drop(program);
///     let _ = function.function();
/// }
/// ```
#[derive(Clone, Copy)]
pub struct CertifiedJirFunction<'a> {
    program: &'a CertifiedJirProgram,
    key: &'a ExecutableBodyKey,
    function: &'a Function,
    effects: &'a EffectSummary,
    selected_foreign_uses: &'a [SelectedForeignUse],
}

impl std::fmt::Debug for CertifiedJirFunction<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CertifiedJirFunction")
            .field("program", &self.program.incarnation())
            .field("body", self.key)
            .finish_non_exhaustive()
    }
}

impl<'a> CertifiedJirFunction<'a> {
    pub fn program(&self) -> &'a CertifiedJirProgram {
        self.program
    }
    pub fn key(&self) -> &'a ExecutableBodyKey {
        self.key
    }
    /// Can be internal in a single native module, or hidden between units.
    /// An implementation with a stored address still uses the callable ABI.
    pub fn is_module_local(&self) -> bool {
        let ordinal = self.program.graph.ordinal(self.key).expect("sealed body");
        self.program.native_calls.is_local(ordinal)
    }

    pub fn function(&self) -> &'a Function {
        self.function
    }
    pub fn effects(&self) -> &'a EffectSummary {
        self.effects
    }
    pub fn selected_foreign_uses(&self) -> &'a [SelectedForeignUse] {
        self.selected_foreign_uses
    }
    pub fn capabilities(&self) -> JirCapabilitySet {
        self.program.capabilities()
    }
    pub fn constants(&self) -> &'a ConstantInterner {
        self.program.image().constants()
    }
    pub fn types(&self) -> &'a TypeInterner {
        self.program.image().types()
    }
    pub fn environment(&self) -> TypedConstantEnvironment<'a> {
        TypedConstantEnvironment::from_frozen(self.program.image())
    }
}

impl std::ops::Deref for CertifiedJirFunction<'_> {
    type Target = Function;
    fn deref(&self) -> &Self::Target {
        self.function
    }
}

impl CertifiedJirProgram {
    pub fn graph(&self) -> &ExecutableGraph {
        &self.graph
    }

    pub fn image(&self) -> &FrozenSemanticImage {
        &self.image
    }

    pub fn root_kind(&self) -> &JirRootKind {
        &self.root_kind
    }

    pub fn runnable(&self) -> Option<RunnableJirProgram<'_>> {
        let JirRootKind::Program { entry } = &self.root_kind else {
            return None;
        };
        (self.capabilities.contains(JirCapability::Vm)
            && self.capabilities.contains(match entry.stage {
                ExecutableStage::Runtime => JirCapability::Runtime,
                ExecutableStage::CompileTime => JirCapability::CompileTime,
            }))
        .then_some(RunnableJirProgram { owner: self })
    }

    pub fn native_inputs(&self) -> Option<&NativeEmissionInputs> {
        self.native_inputs.as_ref()
    }

    /// All native references in linker-input order. A symbol can be used via
    /// several selected library handles as well as without an explicit handle.
    pub fn native_external_symbols(
        &self,
    ) -> impl Iterator<Item = (&str, Option<NativeSymbolBinding<'_>>)> {
        let instructions = self
            .graph
            .external_instructions()
            .map(|edge| (edge.symbol, edge.linkage.map(ForeignLinkTarget::binding)));
        let addresses = self
            .native_inputs()
            .into_iter()
            .flat_map(NativeEmissionInputs::foreign_addresses)
            .map(|address| {
                (
                    address.symbol.as_str(),
                    address.library.as_ref().map(|library| NativeSymbolBinding {
                        library,
                        declaration: &address.provider,
                    }),
                )
            });
        instructions
            .chain(addresses)
            .chain(self.graph.external_data())
    }

    /// Resolve a value by its exact source-owned callable identity.
    pub fn callable_target(
        &self,
        identity: &jai_semantic_model::ExecutableCallableIdentity,
    ) -> Option<&ExecutableBodyKey> {
        self.callable_targets.get(identity)
    }

    pub fn incarnation(&self) -> JirProgramIncarnation {
        self.incarnation
    }

    pub fn capabilities(&self) -> JirCapabilitySet {
        self.capabilities
    }

    pub fn effects(&self, key: &ExecutableBodyKey) -> Option<&EffectSummary> {
        self.effects.get(key)
    }

    pub fn abi_plan(&self, key: &ExecutableBodyKey) -> Option<&AbiPlan> {
        self.abi_plans
            .get(&AbiPlanSubject::Body(self.graph.ordinal(key)?))
    }

    pub fn instruction_abi_plan(&self, site: &ExecutableInstructionSite) -> Option<&AbiPlan> {
        self.abi_plans.get(&AbiPlanSubject::Instruction(
            self.graph.ordinal(&site.caller)?,
            site.instruction,
        ))
    }

    /// Borrow the exact foreign-use row sealed for one body.
    pub(crate) fn selected_foreign_uses(
        &self,
        body: &ExecutableBodyKey,
    ) -> Result<&[SelectedForeignUse], NativeInputError> {
        let expected = self.image.universe_id();
        if body.universe != expected {
            return Err(NativeInputError::WrongUniverse {
                expected,
                actual: body.universe,
            });
        }
        if self.graph.function(body).is_none() {
            return Err(NativeInputError::UnknownBody(body.clone()));
        }
        let uses = self
            .selected_foreign_uses
            .get(body)
            .ok_or_else(|| NativeInputError::MissingSelectedUse(body.clone()))
            .map(|uses| uses.as_ref())?;
        for selected in uses {
            let actual = selected.request.provider().universe();
            if actual != body.universe {
                return Err(NativeInputError::WrongUniverse {
                    expected: body.universe,
                    actual,
                });
            }
        }
        Ok(uses)
    }

    /// Present when CTFE globals need foreign bindings or shared descriptor storage.
    pub fn ctfe_globals(&self) -> Option<&CtfeGlobals> {
        self.ctfe_globals.as_deref()
    }

    /// Derive an owning activation input from the exact graph closure of a
    /// compile-time entry. No caller can supply or replace its selected uses.
    pub fn native_activation_input(
        &self,
        entry: &ExecutableBodyKey,
    ) -> Result<NativeActivationInput, NativeInputError> {
        let expected = self.image.universe_id();
        if entry.universe != expected {
            return Err(NativeInputError::WrongUniverse {
                expected,
                actual: entry.universe,
            });
        }
        if entry.stage != ExecutableStage::CompileTime {
            return Err(NativeInputError::WrongStage {
                expected: ExecutableStage::CompileTime,
                actual: entry.stage,
            });
        }
        if self
            .runnable()
            .is_none_or(|selected| selected.entry() != entry)
            || self.graph.function(entry).is_none()
            || !self.graph.is_root(entry)
        {
            return Err(NativeInputError::UnknownBody(entry.clone()));
        }
        // Other graph roots are selected materialization roots attached to
        // this exact program entry by its producer. Close each through the
        // recorded body-key edges; no symbol or decoded-op scan is needed.
        let mut closure = self.graph.reachable_from(entry);
        for root in self.graph.roots() {
            closure.extend(self.graph.reachable_from(root));
        }
        let mut uses = Vec::new();
        if let Some(globals) = self.ctfe_globals() {
            uses.extend_from_slice(&globals.foreign);
            if let Some(descriptors) = &globals.descriptors {
                uses.extend_from_slice(&descriptors.foreign);
            }
        }
        let mut sites = BTreeSet::new();
        for body in closure {
            for selected in self.selected_foreign_uses(&body)? {
                if !sites.insert(selected.site.clone()) {
                    return Err(NativeInputError::ConflictingUse(selected.site.clone()));
                }
                uses.push(selected.clone());
            }
        }
        uses.sort_by(|left, right| left.site.cmp(&right.site));
        Ok(NativeActivationInput {
            incarnation: self.incarnation,
            entry: entry.clone(),
            uses: uses.into(),
        })
    }

    /// Project the already-certified body at an exact key.
    ///
    /// This performs no semantic or capability rechecking. The graph, image,
    /// effects, and capabilities are immutable after [`Self::seal`].
    pub fn certified_function(&self, key: &ExecutableBodyKey) -> Option<CertifiedJirFunction<'_>> {
        let (key, function) = self.graph.function_entry(key)?;
        let effects = self.effects.get(key)?;
        let selected_foreign_uses = self.selected_foreign_uses.get(key)?;
        Some(CertifiedJirFunction {
            program: self,
            key,
            function,
            effects,
            selected_foreign_uses,
        })
    }

    /// Project every body without copying its key or effect summary.
    pub fn certified_functions(&self) -> impl Iterator<Item = CertifiedJirFunction<'_>> {
        self.graph
            .functions()
            .map(|(key, function)| CertifiedJirFunction {
                program: self,
                key,
                function,
                effects: self
                    .effects
                    .get(key)
                    .expect("sealed body has derived effects"),
                selected_foreign_uses: self
                    .selected_foreign_uses
                    .get(key)
                    .expect("sealed body has derived selected foreign uses"),
            })
    }

    /// Read a raw body for transitional backend APIs.
    ///
    /// New executable consumers should use [`Self::certified_function`].
    pub fn raw_function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.graph.function(key)
    }
}

fn derive_abi_plans(
    graph: &ExecutableGraph,
    calls: &native_inputs::NativeCalls,
    classifier: &mut jai_abi::AbiClassifier<'_>,
) -> Result<BTreeMap<AbiPlanSubject, AbiPlan>, Vec<VerifyError>> {
    let mut plans = BTreeMap::new();
    let mut errors = Vec::new();
    for (key, function) in graph.functions() {
        // CTFE transports typed VM values, not target-layout arguments or
        // returns. In particular, a compile-time expression may return an
        // UntypedInteger whose layout is intentionally unresolved.
        if key.stage == ExecutableStage::CompileTime {
            continue;
        }
        let Some(signature) = function.signatures.get(&function.signature) else {
            errors.push(graph_error_for_body(
                key.clone(),
                "executable body signature is missing while deriving ABI plan",
            ));
            continue;
        };
        if let Some(context_type) = signature.context_type
            && let Err(error) = classifier.classify_type(context_type)
        {
            errors.push(abi_graph_error_for_body(
                key.clone(),
                error,
                "ABI context plan derivation failed",
            ));
            continue;
        }
        let ordinal = graph.ordinal(key).expect("body belongs to graph");
        let plan =
            jai_abi::AbiSignature::from_executable(signature, &[]).and_then(|abi_signature| {
                if calls.can_use_direct_abi(ordinal) {
                    classifier.plan_direct_calls(&abi_signature)
                } else {
                    classifier.plan(&abi_signature)
                }
            });
        match plan {
            Ok(plan) => {
                plans.insert(AbiPlanSubject::Body(ordinal), plan);
            },
            Err(error) => errors.push(abi_graph_error_for_body(
                key.clone(),
                error,
                "ABI plan derivation failed",
            )),
        }
    }
    for (caller, function) in graph.functions() {
        if caller.stage == ExecutableStage::CompileTime {
            continue;
        }
        let ordinal = graph.ordinal(caller).expect("body belongs to graph");
        for instruction in &function.instructions {
            let site = || ExecutableInstructionSite::new(caller.clone(), instruction.id);
            let (signature_id, call_arguments, body_target) = match &instruction.kind {
                InstructionKind::Call {
                    callee, arguments, ..
                } => {
                    let signature_id = match callee {
                        Callee::Direct { signature, .. } | Callee::Indirect { signature, .. } => {
                            signature
                        },
                    };
                    let target = match callee {
                        Callee::Direct { .. } => graph.direct_call_target(&site()),
                        Callee::Indirect { value, .. } => function
                            .values
                            .get(value.0 as usize)
                            .and_then(|value| match value.definition {
                                ValueDefinition::Instruction { instruction, .. } => {
                                    function.instructions.get(instruction.0 as usize)
                                },
                                _ => None,
                            })
                            .filter(|definition| {
                                matches!(definition.kind, InstructionKind::FunctionRef { .. })
                            })
                            .and_then(|definition| {
                                graph.function_ref_target(&ExecutableInstructionSite::new(
                                    caller.clone(),
                                    definition.id,
                                ))
                            }),
                    };
                    (signature_id, Some(arguments), target)
                },
                InstructionKind::FunctionRef { signature, .. } => {
                    (signature, None, graph.function_ref_target(&site()))
                },
                _ => continue,
            };
            let Some(signature) = function.signatures.get(signature_id) else {
                errors.push(graph_error_for_body(
                    caller.clone(),
                    "native callable instruction has no selected signature",
                ));
                continue;
            };
            if matches!(body_target, Some(DirectCallTarget::Body(_))) && !signature.variadic {
                continue;
            }
            let mut variadic_actuals = Vec::new();
            if signature.variadic
                && let Some(arguments) = call_arguments
            {
                if arguments.len() < signature.parameters.len() {
                    errors.push(graph_error_for_body(
                        caller.clone(),
                        "native variadic call has fewer actuals than fixed formals",
                    ));
                    continue;
                }
                let tail = arguments[signature.parameters.len()..]
                    .iter()
                    .map(|value| {
                        function
                            .values
                            .get(value.0 as usize)
                            .ok_or_else(|| {
                                jai_abi::AbiError::InvalidPlan(
                                    "native call actual is missing".into(),
                                )
                            })
                            .map(|value| value.ty)
                    })
                    .collect::<Result<Vec<_>, _>>();
                match tail {
                    Ok(tail) => variadic_actuals = tail,
                    Err(error) => {
                        errors.push(abi_graph_error_for_body(
                            caller.clone(),
                            error,
                            "native call ABI tail collection failed",
                        ));
                        continue;
                    },
                }
            }
            match derive_external_abi_plan(classifier, signature, &variadic_actuals) {
                Ok(plan) => {
                    plans.insert(AbiPlanSubject::Instruction(ordinal, instruction.id), plan);
                },
                Err(error) => errors.push(abi_graph_error_for_body(
                    caller.clone(),
                    error,
                    "native call ABI derivation failed",
                )),
            }
        }
    }
    if errors.is_empty() {
        Ok(plans)
    } else {
        Err(errors)
    }
}

fn derive_external_abi_plan(
    classifier: &mut jai_abi::AbiClassifier<'_>,
    signature: &jai_semantic_model::ExecutableSignature,
    variadic_actuals: &[TypeId],
) -> Result<AbiPlan, jai_abi::AbiError> {
    if let Some(context_type) = signature.context_type {
        classifier.classify_type(context_type)?;
    }
    let abi_signature = jai_abi::AbiSignature::from_executable(signature, variadic_actuals)?;
    classifier.plan(&abi_signature)
}

fn graph_error(message: impl Into<String>) -> VerifyError {
    VerifyError {
        function: None,
        body: None,
        kind: VerifyErrorKind::ExecutableGraph {
            message: message.into(),
        },
    }
}

fn graph_error_for_body(body: ExecutableBodyKey, message: impl Into<String>) -> VerifyError {
    graph_error(message).with_body(body)
}

fn abi_graph_error_for_body(
    body: ExecutableBodyKey,
    error: jai_abi::AbiError,
    context: &'static str,
) -> VerifyError {
    match error {
        jai_abi::AbiError::Layout(error) => {
            VerifyError::kind(VerifyErrorKind::Layout(error.into_failure())).with_body(body)
        },
        other => graph_error_for_body(body, format!("{context}: {other:?}")),
    }
}

#[path = "program/native_inputs.rs"]
mod native_inputs;
pub use native_inputs::native_symbol;
#[cfg(test)]
mod tests;
use native_inputs::{derive_selected_foreign_uses, validate_native_inputs};
#[path = "program/seal.rs"]
mod seal;

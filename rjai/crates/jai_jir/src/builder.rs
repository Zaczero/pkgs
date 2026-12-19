//! Incremental construction of a verified `Function`.

use super::*;

mod projections;
pub use projections::MemberProjection;

/// How lowering selects the source location of instructions added to a body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DebugLocationOverride {
    /// Use each instruction's span and the builder's current lexical scope.
    Inherit,
    /// Intentionally omit a source location.
    Suppress,
    /// Use an exact source location, coordinate space, owner, and lexical scope.
    At(DebugSourceLocation),
}

/// One lexical frame's retained source, local to the function being built.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OperationSource(std::num::NonZeroU32);

impl OperationSource {
    pub(crate) fn index(self) -> usize {
        self.0.get() as usize - 1
    }
}

/// Instruction appends are atomic on `BuildError`: a retry observes the same
/// instruction, value and place IDs and constant dependencies as before the call.
#[derive(Debug)]
pub struct FunctionBuilder {
    function: Function,
    context_value: Option<ValueId>,
    runtime_source: Option<jai_base::RuntimeSourceSite>,
    locations: ir::OperationLocations,
    operation_location: Option<(OperationSource, TextRange)>,
    debug_location: DebugLocationOverride,
    debug_scope: Option<DebugScopeId>,
    debug_scope_ids: BTreeMap<u32, DebugScopeId>,
}

impl FunctionBuilder {
    pub fn new(signature: SignatureId, definition: ExecutableSignature) -> Self {
        let mut signatures = BTreeMap::new();
        signatures.insert(signature, definition);
        Self {
            function: Function {
                signature,
                signatures,
                constants: BTreeSet::new(),
                blocks: Vec::new(),
                values: Vec::new(),
                places: Vec::new(),
                instructions: Vec::new(),
                call_dispatches: BTreeMap::new(),
                call_origins: BTreeMap::new(),
                source_map: Vec::new(),
                instruction_metadata: Vec::new(),
                ctfe: None,
                trace_groups: Vec::new(),
                native_trace: None,
                debug_scopes: Vec::new(),
                debug_variables: Vec::new(),
                debug_globals: Vec::new(),
                debug_name: None,
                debug_definition: None,
                effects: EffectSummary::default(),
                flags: FunctionFlags::default(),
            },
            context_value: None,
            runtime_source: None,
            locations: Default::default(),
            operation_location: None,
            debug_location: DebugLocationOverride::Inherit,
            debug_scope: None,
            debug_scope_ids: BTreeMap::new(),
        }
    }

    pub fn set_runtime(&mut self, runtime: bool) {
        self.function.flags.runtime = runtime;
    }
    /// Declare the source evaluation's terminal read, like a typed load.
    pub fn set_ctfe_result_use(&mut self, usage: CtfeResultUse) {
        self.function.flags.ctfe_result_use = Some(usage);
    }
    pub fn set_runtime_source(
        &mut self,
        source: Option<jai_base::RuntimeSourceSite>,
    ) -> Option<jai_base::RuntimeSourceSite> {
        std::mem::replace(&mut self.runtime_source, source)
    }
    pub fn set_debug(&mut self, debug: bool) {
        self.function.flags.debug = debug;
    }
    fn selected_debug_location(
        &self,
        source: Option<DebugSourcePosition>,
    ) -> Result<Option<DebugSourceLocation>, BuildError> {
        match &self.debug_location {
            DebugLocationOverride::At(location) => Ok(Some(location.clone())),
            DebugLocationOverride::Suppress => Ok(None),
            DebugLocationOverride::Inherit => source
                .map(|position| {
                    Ok(DebugSourceLocation {
                        position,
                        scope: self.debug_scope,
                        owner: self.debug_source_owner(self.debug_scope),
                    })
                })
                .transpose(),
        }
    }
    fn selected_runtime_source(
        &self,
        source: Option<DebugSourcePosition>,
    ) -> Result<Option<jai_base::RuntimeSourceSite>, BuildError> {
        if let Some(site) = &self.runtime_source {
            return Ok(Some(site.clone()));
        }
        let position = match &self.debug_location {
            DebugLocationOverride::At(location) => Some(location.position.clone()),
            DebugLocationOverride::Inherit | DebugLocationOverride::Suppress => source,
        };
        position
            .map(|position| {
                position
                    .project()
                    .map(|projected| jai_base::RuntimeSourceSite::from_span(&projected.primary))
                    .map_err(BuildError::InvalidDebugSource)
            })
            .transpose()
    }
    fn selected_diagnostic_source(
        &self,
        source: Option<DebugSourcePosition>,
        runtime_source: Option<&jai_base::RuntimeSourceSite>,
    ) -> Result<Option<jai_base::DiagnosticSourceSpan>, BuildError> {
        let Some(source) = source else {
            return Ok(None);
        };
        let shares_runtime_projection = self.runtime_source.is_none()
            && match &self.debug_location {
                DebugLocationOverride::At(location) => location.position == source,
                DebugLocationOverride::Inherit | DebugLocationOverride::Suppress => true,
            };
        if shares_runtime_projection {
            return Ok(runtime_source.map(jai_base::RuntimeSourceSite::span));
        }
        let position = match &self.debug_location {
            DebugLocationOverride::At(location) if location.position == source => {
                location.position.clone()
            },
            _ => source,
        };
        position
            .project()
            .map(|projected| Some(projected.primary))
            .map_err(BuildError::InvalidDebugSource)
    }
    pub fn debug_enabled(&self) -> bool {
        self.function.flags.debug
    }
    pub fn set_dump(&mut self, dump: bool) {
        self.function.flags.dump = dump;
    }
    pub fn set_policy(&mut self, policy: jai_base::ProcedurePolicy) {
        self.function.flags.policy = policy;
    }
    /// Install the complete initial debug-scope plan before emitting body
    /// locations. `None` marks a provenance-only scope with no HIR scope row.
    pub fn install_debug_scopes(
        &mut self,
        scopes: Vec<(Option<u32>, DebugScope)>,
    ) -> Result<(), BuildError> {
        if !self.function.flags.debug {
            return Ok(());
        }
        if !self.function.debug_scopes.is_empty() || !self.debug_scope_ids.is_empty() {
            return Err(BuildError::DebugScopesAlreadyInstalled);
        }
        let mut source_ids = BTreeMap::new();
        let mut debug_scopes = Vec::with_capacity(scopes.len());
        for (index, (source_scope, mut scope)) in scopes.into_iter().enumerate() {
            let id = DebugScopeId(
                u32::try_from(index).map_err(|_| BuildError::DebugScopeCountOverflow)?,
            );
            if let Some(source_scope) = source_scope
                && source_ids.insert(source_scope, id).is_some()
            {
                return Err(BuildError::DuplicateDebugScopeSource(source_scope));
            }
            scope.id = id;
            debug_scopes.push(scope);
        }
        self.debug_scope_ids = source_ids;
        self.function.debug_scopes = debug_scopes;
        Ok(())
    }

    /// Append one complete provenance scope after the initial local scope plan.
    pub fn append_debug_scope(
        &mut self,
        mut scope: DebugScope,
    ) -> Result<DebugScopeId, BuildError> {
        if !self.function.flags.debug {
            return Err(BuildError::DebugInfoDisabled);
        }
        let id = DebugScopeId(
            u32::try_from(self.function.debug_scopes.len())
                .map_err(|_| BuildError::DebugScopeCountOverflow)?,
        );
        scope.id = id;
        self.function.debug_scopes.push(scope);
        Ok(id)
    }
    pub fn debug_scope_count(&self) -> usize {
        self.function.debug_scopes.len()
    }
    pub fn debug_scope_for_source(&self, source_scope: u32) -> Option<DebugScopeId> {
        self.debug_scope_ids.get(&source_scope).copied()
    }
    pub fn debug_scope(&self) -> Option<DebugScopeId> {
        self.debug_scope
    }
    pub fn set_debug_scope(&mut self, scope: Option<DebugScopeId>) -> Option<DebugScopeId> {
        if !self.function.flags.debug {
            return self.debug_scope;
        }
        std::mem::replace(&mut self.debug_scope, scope)
    }
    /// Read a scope ID allocated by this builder.
    pub fn debug_scope_data(&self, id: DebugScopeId) -> &DebugScope {
        &self.function.debug_scopes[id.0 as usize]
    }
    pub fn debug_source_owner(&self, scope: Option<DebugScopeId>) -> DebugSourceOwner {
        scope
            .and_then(|id| self.function.debug_scopes.get(id.0 as usize))
            .map(|scope| match scope.kind {
                DebugScopeKind::Expansion { .. } => DebugSourceOwner::Expansion(scope.id),
                DebugScopeKind::Lexical => scope.owner,
            })
            .unwrap_or_default()
    }
    pub fn add_debug_variable(&mut self, variable: DebugVariable) {
        if self.function.flags.debug {
            self.function.debug_variables.push(variable);
        }
    }
    pub fn add_debug_global(&mut self, global: DebugGlobal) {
        if !self.function.flags.debug {
            return;
        }
        if !self.function.debug_globals.contains(&global) {
            self.function.debug_globals.push(global);
        }
    }
    /// Whether a declaration location is needed for debug information or a requested JIR dump.
    pub fn keeps_source_identity(&self) -> bool {
        self.function.flags.debug || self.function.flags.dump
    }
    pub fn set_debug_name(&mut self, name: impl Into<String>) {
        self.function.debug_name = Some(name.into());
    }
    pub fn set_debug_definition(&mut self, definition: DebugSourcePosition) {
        if self.keeps_source_identity() {
            self.function.debug_definition = Some(definition);
        }
    }

    /// Bind native reports to the entry store itself, not a second,
    /// independently supplied address. CTFE uses its VM stack.
    pub fn append_trace_line_initialization(
        &mut self,
        block: BlockId,
        place: PlaceId,
        value: ValueId,
    ) -> Result<(), BuildError> {
        let initialization = InstId(self.instruction_count() as u32);
        self.append_store(block, place, value, None)?;
        if self.is_runtime() {
            self.function.native_trace = Some(Box::new(ir::NativeTrace {
                initialization,
                invocations: Vec::new(),
            }));
        }
        Ok(())
    }

    /// Set the outermost expansion line for subsequent reports. Coalesce
    /// empty transitions when entering or resuming a lexical capture.
    pub fn set_trace_invocation(&mut self, line: Option<std::num::NonZeroU32>) {
        let next = InstId(self.instruction_count() as u32);
        let Some(trace) = &mut self.function.native_trace else {
            return;
        };
        let runs = &mut trace.invocations;
        if runs.last().is_some_and(|(start, _)| *start == next) {
            runs.pop();
        }
        if runs.last().and_then(|(_, active)| *active) != line {
            runs.push((next, line));
        }
    }

    /// Mark instructions appended since `previous` as a compiler-issued trace
    /// operation. Lowering supplies the cursor from before the entry/update.
    pub fn mark_stack_trace_since(&mut self, previous: Option<InstId>) {
        let first = previous.map_or(0, |id| id.0.saturating_add(1));
        let end = self.function.instructions.len() as u32;
        if first < end {
            self.function.trace_groups.push(InstId(first)..InstId(end));
        }
    }

    pub fn last_instruction(&self) -> Option<InstId> {
        self.function
            .instructions
            .len()
            .checked_sub(1)
            .map(|index| InstId(index as u32))
    }
    /// Bind one lexical source context. Frame links point strictly backwards;
    /// instructions and terminators still carry only a slot and a range.
    pub fn bind_operation_source(
        &mut self,
        source: &std::sync::Arc<jai_base::SourceOriginSnapshot>,
        caller: Option<(OperationSource, TextRange, InlineKind)>,
    ) -> OperationSource {
        let caller = if self.is_runtime() { None } else { caller };
        let sources = &mut self.locations.sources;
        assert!(caller.is_none_or(|(parent, ..)| parent.index() < sources.len()));
        if sources.last().is_none_or(|last| {
            !std::sync::Arc::ptr_eq(&last.snapshot, source) || last.caller != caller
        }) {
            sources.push(ir::OperationContext {
                snapshot: source.clone(),
                caller,
            });
        }
        let slot = u32::try_from(sources.len()).expect("source slot per lexical frame");
        OperationSource(std::num::NonZeroU32::new(slot).expect("source just bound"))
    }

    pub fn operation_source(
        &self,
        source: OperationSource,
    ) -> &std::sync::Arc<jai_base::SourceOriginSnapshot> {
        &self.locations.sources[source.index()].snapshot
    }

    /// Scope a potentially failing expression independently of debug info.
    /// Native code needs a site only at check candidates. CTFE can also fault
    /// on ordinary memory operations: retain location runs by emission cursor.
    pub fn set_operation_location(
        &mut self,
        location: Option<(OperationSource, TextRange)>,
    ) -> Option<(OperationSource, TextRange)> {
        let prior = std::mem::replace(&mut self.operation_location, location);
        if !self.is_runtime() && prior != location {
            self.finish_location_run(prior);
        }
        prior
    }

    // Delay publication until an instruction exists. Zero-width scopes move
    // no cursor; adjacent runs with the same owner need only one endpoint.
    fn finish_location_run(&mut self, location: Option<(OperationSource, TextRange)>) {
        let next = InstId(self.instruction_count() as u32);
        let sites = &mut self.locations.instructions;
        if let Some((end, last)) = sites.last_mut() {
            if *end == next {
                return;
            }
            if *last == location {
                *end = next;
                return;
            }
        } else if next.0 == 0 {
            return;
        }
        sites.push((next, location));
    }

    pub fn set_debug_location(&mut self, location: DebugLocationOverride) -> DebugLocationOverride {
        if !self.function.flags.debug {
            return self.debug_location.clone();
        }
        std::mem::replace(&mut self.debug_location, location)
    }
    pub fn is_runtime(&self) -> bool {
        self.function.flags.runtime
    }
    pub fn executable_stage(&self) -> ExecutableStage {
        if self.is_runtime() {
            ExecutableStage::Runtime
        } else {
            ExecutableStage::CompileTime
        }
    }
    pub fn signature(&self) -> SignatureId {
        self.function.signature
    }
    pub fn signature_definition(&self, id: SignatureId) -> Option<&ExecutableSignature> {
        self.function.signatures.get(&id)
    }
    pub fn place_type(&self, place: PlaceId) -> Result<TypeId, BuildError> {
        self.place(place).map(|place| place.ty)
    }
    /// Replace the function's own signature, for a body whose parameters are
    /// discovered while it is lowered.
    pub fn set_signature(&mut self, id: SignatureId, signature: ExecutableSignature) {
        self.function.signature = id;
        self.function.signatures.insert(id, signature);
    }
    pub fn register_signature(&mut self, id: SignatureId, signature: ExecutableSignature) {
        self.function.signatures.insert(id, signature);
    }
    /// Current unverified instructions and storage, before final layout.
    /// Blocks can still be open and later instructions may add uses.
    pub fn draft(&self) -> &Function {
        &self.function
    }

    pub fn instruction_count(&self) -> usize {
        self.function.instructions.len()
    }
    pub fn set_call_dispatch(&mut self, instruction: InstId, dispatch: DispatchId) {
        self.function.call_dispatches.insert(instruction, dispatch);
    }
    pub fn set_call_origin(
        &mut self,
        instruction: InstId,
        origin: std::sync::Arc<jai_base::SourceOrigin>,
    ) {
        self.function.call_origins.insert(instruction, origin);
    }
    pub fn last_instruction_results(&self) -> Option<Vec<ValueId>> {
        self.function
            .instructions
            .last()
            .map(|instruction| instruction.results.to_vec())
    }
    pub fn terminator_results(&self, block: BlockId) -> Option<Vec<ValueId>> {
        match self
            .function
            .blocks
            .get(block.0 as usize)?
            .terminator
            .as_ref()?
        {
            Terminator::HostEffect(crate::HostEffect {
                result,
                additional_results,
                ..
            }) => Some(
                result
                    .iter()
                    .copied()
                    .chain(additional_results.iter().copied())
                    .collect(),
            ),
            _ => None,
        }
    }
    pub fn terminator_resume(&self, block: BlockId) -> Option<BlockId> {
        match self
            .function
            .blocks
            .get(block.0 as usize)?
            .terminator
            .as_ref()?
        {
            Terminator::HostEffect(crate::HostEffect { resume, .. })
            | Terminator::Suspend { resume, .. } => Some(*resume),
            _ => None,
        }
    }
    pub fn value_type(&self, value: ValueId) -> Option<TypeId> {
        self.function
            .values
            .get(value.0 as usize)
            .map(|value| value.ty)
    }
    /// Constant record of a directly materialized value, without folding instructions.
    pub fn value_constant(&self, value: ValueId) -> Option<ConstId> {
        let ValueDefinition::Instruction { instruction, .. } =
            self.function.values.get(value.0 as usize)?.definition
        else {
            return None;
        };
        match self.function.instructions.get(instruction.0 as usize)?.kind {
            InstructionKind::Constant { constant } => Some(constant),
            _ => None,
        }
    }
    /// Original place of a direct load, for operations that borrow its storage.
    ///
    /// This identifies storage; it does not prove the place still contains the
    /// loaded snapshot after intervening writes or calls.
    pub fn load_source_place(&self, value: ValueId) -> Option<PlaceId> {
        let ValueDefinition::Instruction { instruction, .. } =
            self.function.values.get(value.0 as usize)?.definition
        else {
            return None;
        };
        match self.function.instructions.get(instruction.0 as usize)?.kind {
            InstructionKind::Load { place } => Some(place),
            _ => None,
        }
    }
    pub fn instruction_results_for_value(&self, value: ValueId) -> Option<Vec<ValueId>> {
        let ValueDefinition::Instruction { instruction, .. } =
            self.function.values.get(value.0 as usize)?.definition
        else {
            return None;
        };
        self.function
            .instructions
            .get(instruction.0 as usize)
            .map(|instruction| instruction.results.to_vec())
    }
    pub fn create_block(&mut self) -> BlockId {
        let id = BlockId(self.function.blocks.len() as u32);
        self.function.blocks.push(Block {
            id,
            parameters: Vec::new(),
            instructions: Vec::new(),
            terminator: None,
            metadata: None,
        });
        if id == BlockId(0)
            && let Some(ty) = self
                .function
                .signatures
                .get(&self.function.signature)
                .and_then(|signature| signature.context_type)
        {
            self.context_value = Some(
                self.add_block_parameter(id, ty, ValueClass::Runtime)
                    .expect("fresh context entry block exists"),
            );
        }
        id
    }
    pub fn context_value(&self) -> Option<ValueId> {
        self.context_value
    }
    pub fn set_context_value(&mut self, value: Option<ValueId>) {
        self.context_value = value;
    }
    pub fn set_place_declaration_name(
        &mut self,
        id: PlaceId,
        name: impl Into<String>,
    ) -> Result<(), BuildError> {
        let place = self
            .function
            .places
            .get_mut(id.0 as usize)
            .ok_or(BuildError::UnknownPlace(id))?;
        place.declaration_name = Some(name.into());
        Ok(())
    }
    pub fn add_block_parameter(
        &mut self,
        block: BlockId,
        ty: TypeId,
        class: ValueClass,
    ) -> Result<ValueId, BuildError> {
        self.block(block)?;
        self.check_value_capacity(1)?;
        let value = self.new_value(ty, ValueDefinition::BlockParameter { block, class });
        self.block_mut(block)?
            .parameters
            .push(BlockParam { value, ty, class });
        Ok(value)
    }
    pub fn add_stack_place(&mut self, ty: TypeId, alignment: u32) -> PlaceId {
        self.add_place(
            ty,
            alignment,
            AddressSpace::Stack,
            PlaceRoot::Stack,
            Vec::new(),
        )
    }
    /// Create distinct local storage for a pushed Context value.
    pub fn add_context_copy_place(&mut self, ty: TypeId, alignment: u32) -> PlaceId {
        let id = self.add_stack_place(ty, alignment);
        self.function.places[id.0 as usize].initialization = PlaceInitialization::ContextCopy;
        id
    }
    /// Create local storage whose first read can request its qualified binder value.
    pub fn add_binder_input_place(
        &mut self,
        ty: TypeId,
        alignment: u32,
        key: BinderInputKey,
    ) -> PlaceId {
        let id = self.add_stack_place(ty, alignment);
        self.function.places[id.0 as usize].initialization =
            PlaceInitialization::BinderInput(Box::new(key));
        id
    }
    /// Give storage Jai's `---` semantics, including raw snapshot destinations.
    pub fn mark_explicitly_uninitialized(&mut self, id: PlaceId) -> Result<(), BuildError> {
        let place = self
            .function
            .places
            .get_mut(id.0 as usize)
            .ok_or(BuildError::UnknownPlace(id))?;
        place.initialization = PlaceInitialization::ExplicitlyUninitialized;
        Ok(())
    }
    pub fn add_global_place(
        &mut self,
        ty: TypeId,
        alignment: u32,
        key: GlobalKey,
        symbol: impl Into<String>,
    ) -> PlaceId {
        self.add_place(
            ty,
            alignment,
            AddressSpace::Global,
            PlaceRoot::Global {
                key,
                symbol: symbol.into(),
            },
            Vec::new(),
        )
    }
    pub fn add_wasm_image_directory(&mut self, ty: TypeId, alignment: u32) -> PlaceId {
        self.add_place(
            ty,
            alignment,
            AddressSpace::External,
            PlaceRoot::WasmImageDirectory,
            Vec::new(),
        )
    }
    pub fn add_external_place(
        &mut self,
        ty: TypeId,
        alignment: u32,
        symbol: impl Into<String>,
        library: Option<std::sync::Arc<crate::ExternalDataLibrary>>,
    ) -> PlaceId {
        self.add_place(
            ty,
            alignment,
            AddressSpace::External,
            PlaceRoot::External {
                symbol: symbol.into(),
                library,
            },
            Vec::new(),
        )
    }
    pub fn add_data_image_place(
        &mut self,
        ty: TypeId,
        alignment: u32,
        key: GlobalKey,
        symbol: impl Into<String>,
    ) -> PlaceId {
        self.add_place(
            ty,
            alignment,
            AddressSpace::DataImage,
            PlaceRoot::DataImage {
                key,
                symbol: symbol.into(),
            },
            Vec::new(),
        )
    }
    pub fn append_constant(
        &mut self,
        block: BlockId,
        ty: TypeId,
        constant: ConstId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::Constant { constant },
            source,
        )
    }
    pub fn append_function_ref(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        symbol: impl Into<String>,
        signature: SignatureId,
        foreign_library: Option<ForeignProcedureLibrary>,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        if !self.function.signatures.contains_key(&signature) {
            return Err(BuildError::UnknownSignature(signature));
        }
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::FunctionRef {
                symbol: symbol.into(),
                signature,
                foreign_library: foreign_library.map(Box::new),
            },
            source,
        )
    }
    pub fn append_binary(
        &mut self,
        block: BlockId,
        ty: TypeId,
        lhs: ValueId,
        rhs: ValueId,
        op: BinaryOp,
        overflow: OverflowMode,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::Binary {
                op,
                lhs,
                rhs,
                overflow,
            },
            source,
        )
    }
    pub fn append_pointer_mask(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        pointer: ValueId,
        mask: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::PointerMask { pointer, mask },
            source,
        )
    }
    pub fn append_pointer_offset(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        pointer: ValueId,
        offset: ValueId,
        subtract: bool,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::PointerOffset {
                pointer,
                offset,
                subtract,
            },
            source,
        )
    }
    pub fn append_atomic_load_acquire(
        &mut self,
        block: BlockId,
        ty: TypeId,
        place: PlaceId,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::AtomicLoadAcquire { place },
            None,
        )
    }
    pub fn append_atomic_store_release(
        &mut self,
        block: BlockId,
        place: PlaceId,
        value: ValueId,
    ) -> Result<(), BuildError> {
        self.append_instruction(
            block,
            InstructionKind::AtomicStoreRelease { place, value },
            None,
            None,
        )
        .map(|_| ())
    }
    pub fn append_atomic_cmp_xchg(
        &mut self,
        block: BlockId,
        ty: TypeId,
        place: PlaceId,
        expected: ValueId,
        desired: ValueId,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::AtomicCmpXchg {
                place,
                expected,
                desired,
            },
            None,
        )
    }

    pub fn append_compare(
        &mut self,
        block: BlockId,
        bool_ty: TypeId,
        lhs: ValueId,
        rhs: ValueId,
        op: CompareOp,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            bool_ty,
            ValueClass::Runtime,
            InstructionKind::Compare { op, lhs, rhs },
            source,
        )
    }
    pub fn append_select(
        &mut self,
        block: BlockId,
        ty: TypeId,
        condition: ValueId,
        then_value: ValueId,
        else_value: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::Select {
                condition,
                then_value,
                else_value,
            },
            source,
        )
    }
    pub fn append_cast(
        &mut self,
        block: BlockId,
        to: TypeId,
        value: ValueId,
        kind: CastKind,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            to,
            ValueClass::Runtime,
            InstructionKind::Cast { value, to, kind },
            source,
        )
    }
    /// Acquire a fresh object in this activation's storage group.
    pub fn append_acquire_scoped(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        scope: StorageScopeId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::AcquireScoped { scope },
            source,
        )
    }
    /// Move all live storage into a distinct group without moving its bytes.
    /// An empty source is a no-op; the source can immediately be reused.
    pub fn append_promote_scope(
        &mut self,
        block: BlockId,
        from: StorageScopeId,
        to: StorageScopeId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        if from == to {
            return Err(BuildError::SameStorageScope);
        }
        self.append_instruction(
            block,
            InstructionKind::PromoteScope { from, to },
            None,
            source,
        )
        .map(|_| ())
    }
    /// Release all objects currently in the group, leaving it reusable.
    pub fn append_release_scope(
        &mut self,
        block: BlockId,
        scope: StorageScopeId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(block, InstructionKind::ReleaseScope { scope }, None, source)
            .map(|_| ())
    }
    /// Reserve `count` elements for a call-scoped borrow. See
    /// [`InstructionKind::AcquireTemporary`] for the extent precondition.
    pub fn append_acquire_temporary(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        count: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::AcquireTemporary { count },
            source,
        )
    }
    /// Release by the original SSA result, in reverse order of acquisition.
    pub fn append_release_temporary(
        &mut self,
        block: BlockId,
        pointer: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(
            block,
            InstructionKind::ReleaseTemporary { pointer },
            None,
            source,
        )
        .map(|_| ())
    }
    /// Transfer the innermost reservation to a lexical storage group in place.
    pub fn append_retain_temporary(
        &mut self,
        block: BlockId,
        pointer: ValueId,
        scope: StorageScopeId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(
            block,
            InstructionKind::RetainTemporary { pointer, scope },
            None,
            source,
        )
        .map(|_| ())
    }
    pub fn append_alloc_stack(
        &mut self,
        block: BlockId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(block, InstructionKind::AllocStack { place }, None, source)
            .map(|_| ())
    }
    pub fn append_address_of(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::AddressOf {
                place,
                to: pointer_ty,
            },
            source,
        )
    }
    pub fn append_array_count(
        &mut self,
        block: BlockId,
        count_ty: TypeId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            count_ty,
            ValueClass::Runtime,
            InstructionKind::ArrayCount { place },
            source,
        )
    }
    pub fn append_array_data(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::ArrayData { place },
            source,
        )
    }
    pub fn append_array_view_from_place(
        &mut self,
        block: BlockId,
        view_ty: TypeId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            view_ty,
            ValueClass::Runtime,
            InstructionKind::ArrayViewFromPlace { place, to: view_ty },
            source,
        )
    }
    pub fn append_array_view_from_array(
        &mut self,
        block: BlockId,
        view_ty: TypeId,
        place: PlaceId,
        offset: ValueId,
        count: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            view_ty,
            ValueClass::Runtime,
            InstructionKind::ArrayViewFromArray {
                place,
                offset,
                count,
                to: view_ty,
            },
            source,
        )
    }
    pub fn append_array_view_from_data(
        &mut self,
        block: BlockId,
        view_ty: TypeId,
        data: ValueId,
        count: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            view_ty,
            ValueClass::Runtime,
            InstructionKind::ArrayViewFromData {
                data,
                count,
                to: view_ty,
            },
            source,
        )
    }
    pub fn append_string_data(
        &mut self,
        block: BlockId,
        pointer_ty: TypeId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            pointer_ty,
            ValueClass::Runtime,
            InstructionKind::StringData { place },
            source,
        )
    }
    pub fn append_string_from_data(
        &mut self,
        block: BlockId,
        string_ty: TypeId,
        data: ValueId,
        count: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            string_ty,
            ValueClass::Runtime,
            InstructionKind::StringFromData { data, count },
            source,
        )
    }
    pub fn append_context_create(
        &mut self,
        block: BlockId,
        ty: TypeId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::ContextCreate { ty },
            source,
        )
    }
    pub fn append_load(
        &mut self,
        block: BlockId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        let ty = self.place(place)?.ty;
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::Load { place },
            source,
        )
    }
    /// Observe a binder input without requesting its still-unwritten lanes.
    pub fn append_observe_binder(
        &mut self,
        block: BlockId,
        place: PlaceId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        let ty = self.place(place)?.ty;
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::ObserveBinder { place },
            source,
        )
    }
    pub fn append_context_local_defaults(
        &mut self,
        block: BlockId,
        writes: Vec<(jai_semantic_model::AggregateMemberId, PlaceId)>,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(
            block,
            InstructionKind::ContextLocalDefaults { writes },
            None,
            source,
        )
        .map(|_| ())
    }
    pub fn append_store(
        &mut self,
        block: BlockId,
        place: PlaceId,
        value: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(block, InstructionKind::Store { place, value }, None, source)
            .map(|_| ())
    }
    pub fn append_call(
        &mut self,
        block: BlockId,
        callee: Callee,
        arguments: Vec<ValueId>,
        source: Option<DebugSourcePosition>,
        inlining: jai_base::Inlining,
    ) -> Result<Vec<ValueId>, BuildError> {
        let signature = match &callee {
            Callee::Direct { signature, .. } | Callee::Indirect { signature, .. } => *signature,
        };
        let definition = self
            .function
            .signatures
            .get(&signature)
            .ok_or(BuildError::UnknownSignature(signature))?
            .clone();
        let context = if definition.has_context() {
            Some(self.context_value.ok_or(BuildError::MissingContext)?)
        } else {
            None
        };
        self.append_values_instruction(
            block,
            &definition.returns,
            ValueClass::Runtime,
            InstructionKind::Call {
                callee,
                context,
                arguments: arguments.into_boxed_slice(),
                inlining,
            },
            source,
        )
    }
    pub fn append_inline_asm(
        &mut self,
        block: BlockId,
        region: InlineAsmRegion,
        inputs: Vec<ValueId>,
        output_types: Vec<TypeId>,
        clobbers: Vec<TextRange>,
        source: Option<DebugSourcePosition>,
    ) -> Result<Vec<ValueId>, BuildError> {
        self.append_values_instruction(
            block,
            &output_types,
            ValueClass::Runtime,
            InstructionKind::InlineAsm {
                region: Box::new(region),
                inputs,
                clobbers,
            },
            source,
        )
    }
    pub fn append_compile_time(
        &mut self,
        block: BlockId,
        op: CompileTimeOp,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(block, InstructionKind::CompileTime(op), None, source)
            .map(|_| ())
    }
    pub fn append_compile_time_value(
        &mut self,
        block: BlockId,
        ty: TypeId,
        op: CompileTimeOp,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::CompileTimeOnly,
            InstructionKind::CompileTime(op),
            source,
        )
    }
    pub fn append_compile_time_values(
        &mut self,
        block: BlockId,
        types: &[TypeId],
        op: CompileTimeOp,
        source: Option<DebugSourcePosition>,
    ) -> Result<Vec<ValueId>, BuildError> {
        self.append_values_instruction(
            block,
            types,
            ValueClass::CompileTimeOnly,
            InstructionKind::CompileTime(op),
            source,
        )
    }
    pub fn append_execution_resource(
        &mut self,
        block: BlockId,
        result_types: &[TypeId],
        operation: ExecutionResourceOp,
        source: Option<DebugSourcePosition>,
    ) -> Result<Vec<ValueId>, BuildError> {
        if result_types.len() != operation.result_count() {
            return Err(BuildError::WrongResultCount {
                expected: operation.result_count(),
                actual: result_types.len(),
            });
        }
        self.append_values_instruction(
            block,
            result_types,
            ValueClass::Runtime,
            InstructionKind::ExecutionResource(operation),
            source,
        )
    }
    pub fn append_raw_bytes(
        &mut self,
        block: BlockId,
        bytes: Vec<u8>,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        if bytes.is_empty() {
            return Err(BuildError::EmptyRawBytes);
        }
        self.append_instruction(block, InstructionKind::RawBytes { bytes }, None, source)
            .map(|_| ())
    }
    pub fn append_check(
        &mut self,
        block: BlockId,
        kind: CheckKind,
        value: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(block, InstructionKind::Check { kind, value }, None, source)
            .map(|_| ())
    }
    pub fn append_byte_compare(
        &mut self,
        block: BlockId,
        result: TypeId,
        lhs: ValueId,
        rhs: ValueId,
        count: ValueId,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            result,
            ValueClass::Runtime,
            InstructionKind::ByteCompare { lhs, rhs, count },
            None,
        )
    }
    pub fn append_byte_transfer(
        &mut self,
        block: BlockId,
        dest: ValueId,
        source: ByteSource<ValueId>,
        count: ValueId,
    ) -> Result<(), BuildError> {
        self.append_instruction(
            block,
            InstructionKind::ByteTransfer {
                dest,
                source,
                count,
            },
            None,
            None,
        )
        .map(|_| ())
    }
    pub fn append_scalar_intrinsic(
        &mut self,
        block: BlockId,
        ty: TypeId,
        op: crate::ScalarIntrinsic,
        value: ValueId,
        funnel: Option<[ValueId; 2]>,
    ) -> Result<ValueId, BuildError> {
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::ScalarIntrinsic { op, value, funnel },
            None,
        )
    }
    pub fn append_debug_break(
        &mut self,
        block: BlockId,
        source: DebugSourcePosition,
    ) -> Result<(), BuildError> {
        self.append_instruction(block, InstructionKind::DebugBreak, None, Some(source))
            .map(|_| ())
    }
    /// Complete a CTFE entry's initialization once the selected graph is
    /// known. Keep instruction identities (and their call edges) stable;
    /// move only the block's execution order, as for stack-slot hoisting.
    /// `initialize` must append to `block` using only values available at
    /// its first Context push. Discard the builder if initialization fails.
    pub fn before_context_push<E: From<BuildError>>(
        &mut self,
        block: BlockId,
        initialize: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<(), E> {
        let instructions = &self.block(block)?.instructions;
        let push = instructions
            .iter()
            .position(|id| {
                matches!(
                    self.function.instructions[id.0 as usize].kind,
                    InstructionKind::ContextPush { .. }
                )
            })
            .ok_or(BuildError::MissingContext)?;
        let end = instructions.len();
        initialize(self)?;
        self.block_mut(block)?.instructions[push..].rotate_left(end - push);
        Ok(())
    }

    pub fn append_context_push(
        &mut self,
        block: BlockId,
        value: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        let ty = self
            .value_type(value)
            .ok_or(BuildError::UnknownValue(value))?;
        self.append_value_instruction(
            block,
            ty,
            ValueClass::Runtime,
            InstructionKind::ContextPush { value },
            source,
        )
    }
    pub fn append_context_restore(
        &mut self,
        block: BlockId,
        value: ValueId,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        self.append_instruction(
            block,
            InstructionKind::ContextRestore { value },
            None,
            source,
        )
        .map(|_| ())
    }
    pub fn set_terminator(
        &mut self,
        block: BlockId,
        terminator: Terminator,
        source: Option<DebugSourcePosition>,
    ) -> Result<(), BuildError> {
        if self.block(block)?.terminator.is_some() {
            return Err(BuildError::TerminatorAlreadySet(block));
        }
        let debug_location = if self.function.flags.debug {
            self.selected_debug_location(source.clone())?
        } else {
            None
        };
        let runtime_source = self.selected_runtime_source(source.clone())?;
        let diagnostic_source =
            self.selected_diagnostic_source(source.clone(), runtime_source.as_ref())?;
        if !self.is_runtime()
            && let Some(location) = self.operation_location
            && (diagnostic_source.is_none()
                || self.locations.sources[location.0.index()].caller.is_some())
            && !matches!(
                terminator,
                Terminator::Branch { .. } | Terminator::Unreachable
            )
        {
            // Avoid a boxed native metadata record for every predicate.
            self.locations.set_terminator(block, location);
        }
        let target = self.block_mut(block)?;
        target.terminator = Some(terminator);
        target.metadata = TerminatorMetadata {
            source: source.as_ref().map(DebugSourcePosition::span),
            diagnostic_source,
            runtime_source,
            debug_location,
        }
        .into_optional();
        Ok(())
    }
    /// How many terminator edges built so far lead to `target`.
    pub fn edges_into(&self, target: BlockId) -> usize {
        self.function
            .blocks
            .iter()
            .filter_map(|block| block.terminator.as_ref())
            .map(|terminator| {
                terminator_successors(terminator)
                    .filter(|successor| *successor == target)
                    .count()
            })
            .sum()
    }
    pub fn block_is_terminated(&self, block: BlockId) -> bool {
        self.function
            .blocks
            .get(block.0 as usize)
            .is_some_and(|block| block.terminator.is_some())
    }
    pub fn finish(self) -> Result<Function, Vec<VerifyError>> {
        let function = self.finish_for_graph();
        function.verify().map(|()| function)
    }

    /// Finalize the instruction layout without verifying it. The resulting raw
    /// body must still pass structural and typed verification at program seal.
    pub fn finish_for_graph(mut self) -> Function {
        if !self.is_runtime() {
            if self.operation_location.is_some() {
                self.finish_location_run(self.operation_location);
            }
            if !self.locations.instructions.is_empty() || !self.locations.terminators.is_empty() {
                self.locations.instructions.shrink_to_fit();
                self.function.ctfe = Some(Box::new(self.locations));
            }
            // The VM reserves fixed frame slots at entry. Native codegen also
            // allocates once, but needs the original declaration sites for
            // debug initialization on each trip through a loop.
            let mut allocations = Vec::new();
            for block in &mut self.function.blocks {
                let mut retained = Vec::with_capacity(block.instructions.len());
                for instruction in block.instructions.drain(..) {
                    if matches!(
                        self.function.instructions[instruction.0 as usize].kind,
                        InstructionKind::AllocStack { .. }
                    ) {
                        allocations.push(instruction);
                    } else {
                        retained.push(instruction);
                    }
                }
                block.instructions = retained;
            }
            allocations.sort_by_key(|instruction| instruction.0);
            if let Some(entry) = self.function.blocks.first_mut() {
                allocations.extend(std::mem::take(&mut entry.instructions));
                entry.instructions = allocations;
            }
        }
        let referenced = self
            .function
            .instructions
            .iter()
            .filter_map(|instruction| match &instruction.kind {
                InstructionKind::Call {
                    callee: Callee::Direct { signature, .. } | Callee::Indirect { signature, .. },
                    ..
                }
                | InstructionKind::FunctionRef { signature, .. } => Some(*signature),
                _ => None,
            })
            .chain([self.function.signature])
            .collect::<BTreeSet<_>>();
        self.function
            .signatures
            .retain(|signature, _| referenced.contains(signature));
        self.function.effects = self.function.derived_effects();
        self.function
    }

    fn next_place_id(&self) -> PlaceId {
        PlaceId(self.function.places.len() as u32)
    }
    fn add_place(
        &mut self,
        ty: TypeId,
        alignment: u32,
        address_space: AddressSpace,
        root: PlaceRoot,
        projections: Vec<Projection>,
    ) -> PlaceId {
        let id = self.next_place_id();
        self.function.places.push(Place {
            id,
            storage_root: id,
            ty,
            declared_alignment: alignment,
            alignment,
            declaration_name: None,
            address_space,
            initialization: PlaceInitialization::Tracked,
            root,
            projections,
        });
        id
    }
    // Check the last ID before adding any values in a multi-result batch.
    fn check_value_capacity(&self, count: usize) -> Result<(), BuildError> {
        if count != 0
            && self.function.values.len() as u64 + (count - 1) as u64 > u64::from(u32::MAX)
        {
            return Err(BuildError::ValueIdOverflow);
        }
        Ok(())
    }
    fn new_value(&mut self, ty: TypeId, definition: ValueDefinition) -> ValueId {
        let id = ValueId(self.function.values.len() as u32);
        self.function.values.push(Value { id, ty, definition });
        id
    }
    fn append_value_instruction(
        &mut self,
        block: BlockId,
        ty: TypeId,
        class: ValueClass,
        kind: InstructionKind,
        source: Option<DebugSourcePosition>,
    ) -> Result<ValueId, BuildError> {
        let results = self.append_instruction(block, kind, Some((&[ty], class)), source)?;
        Ok(results[0])
    }
    fn append_values_instruction(
        &mut self,
        block: BlockId,
        types: &[TypeId],
        class: ValueClass,
        kind: InstructionKind,
        source: Option<DebugSourcePosition>,
    ) -> Result<Vec<ValueId>, BuildError> {
        let results = self.append_instruction(block, kind, Some((types, class)), source)?;
        Ok(results.to_vec())
    }
    fn append_instruction(
        &mut self,
        block: BlockId,
        kind: InstructionKind,
        outputs: Option<(&[TypeId], ValueClass)>,
        source: Option<DebugSourcePosition>,
    ) -> Result<&[ValueId], BuildError> {
        if let Some((types, _)) = outputs {
            self.check_value_capacity(types.len())?;
        }
        let debug_location_state = if matches!(self.debug_location, DebugLocationOverride::Suppress)
            || matches!(&kind, InstructionKind::AllocStack { .. })
        {
            DebugLocationState::Suppress
        } else {
            DebugLocationState::Inherit
        };
        let source_location =
            if self.function.flags.debug && debug_location_state == DebugLocationState::Inherit {
                self.selected_debug_location(source.clone())?
            } else {
                None
            };
        // DWARF tracks the enclosing statement. A runtime check needs the
        // actual operation, including in a #no_debug procedure. The backend
        // alone decides whether to emit the hook and file/line arguments.
        let runtime_source = if self.is_runtime()
            && let Some((slot, range)) = self.operation_location
            && source.is_none()
            && self.runtime_source.is_none()
            && match kind {
                InstructionKind::Binary { op, overflow, .. } => {
                    op.has_independent_count()
                        || op.can_fault_on_zero_integer_divisor()
                        || (overflow == OverflowMode::Checked
                            && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul))
                },
                InstructionKind::Check { .. }
                | InstructionKind::AcquireScoped { .. }
                | InstructionKind::AcquireTemporary { .. }
                | InstructionKind::ArrayViewFromArray { .. }
                | InstructionKind::ProjectIndex {
                    bounds_check: true, ..
                }
                | InstructionKind::Cast {
                    kind:
                        CastKind::Explicit
                        | CastKind::AutoCoerce
                        | CastKind::LiteralFit
                        | CastKind::UncheckedFloatToInt,
                    ..
                } => true,
                _ => false,
            } {
            Some(
                jai_base::RuntimeSourceSite::bind_source(
                    self.operation_source(slot).clone(),
                    range,
                )
                .map_err(BuildError::InvalidDebugSource)?,
            )
        } else {
            self.selected_runtime_source(source.clone())?
        };
        let diagnostic_source =
            self.selected_diagnostic_source(source.clone(), runtime_source.as_ref())?;
        let id = InstId(self.function.instructions.len() as u32);
        // Publish only after all fallible source, capacity and block checks.
        self.block_mut(block)?.instructions.push(id);
        if let Some(constant) = kind.physical_constant() {
            self.function.constants.insert(constant);
        }
        let results = match outputs {
            None => Default::default(),
            Some((types, class)) => types
                .iter()
                .map(|&ty| {
                    self.new_value(ty, ValueDefinition::Instruction {
                        instruction: id,
                        class,
                    })
                })
                .collect(),
        };
        self.function
            .instructions
            .push(Instruction { id, kind, results });
        let metadata = InstructionMetadata {
            source: source.as_ref().map(DebugSourcePosition::span),
            diagnostic_source,
            runtime_source,
            debug_location: debug_location_state,
        };
        if metadata != InstructionMetadata::default() {
            self.function.instruction_metadata.push((id, metadata));
        }
        if self.function.flags.debug
            && debug_location_state == DebugLocationState::Inherit
            && let Some(location) = source_location
        {
            self.function.source_map.push(SourceMapEntry {
                instruction: id,
                span: source
                    .as_ref()
                    .map(DebugSourcePosition::span)
                    .unwrap_or_else(|| location.position.span()),
                location,
            });
        }
        Ok(&self.function.instructions.last().unwrap().results)
    }
    fn block(&self, id: BlockId) -> Result<&Block, BuildError> {
        self.function
            .blocks
            .get(id.0 as usize)
            .ok_or(BuildError::UnknownBlock(id))
    }
    fn block_mut(&mut self, id: BlockId) -> Result<&mut Block, BuildError> {
        self.function
            .blocks
            .get_mut(id.0 as usize)
            .ok_or(BuildError::UnknownBlock(id))
    }
    fn place(&self, id: PlaceId) -> Result<&Place, BuildError> {
        self.function
            .places
            .get(id.0 as usize)
            .ok_or(BuildError::UnknownPlace(id))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildError {
    ValueIdOverflow,
    WrongResultCount { expected: usize, actual: usize },
    InvalidDebugSource(jai_base::SourceProjectionError),
    UnknownBlock(BlockId),
    UnknownPlace(PlaceId),
    UnknownValue(ValueId),
    UnknownSignature(SignatureId),
    MissingContext,
    TerminatorAlreadySet(BlockId),
    SameStorageScope,
    EmptyRawBytes,
    DebugScopesAlreadyInstalled,
    DuplicateDebugScopeSource(u32),
    DebugScopeCountOverflow,
    DebugInfoDisabled,
}

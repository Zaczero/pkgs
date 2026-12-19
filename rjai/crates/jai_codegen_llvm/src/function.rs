//! Native SSA/block construction. Pending phi operands cross the emission walk,
//! while stack allocation has a separate, permanently positioned entry builder.

use jai_abi::{AbiOperandRole as Role, ReturnTransport};
use jai_jir::{BlockId, Instruction};
use jai_llvm::{
    BasicBlock, BinaryOperation as Bin, Builder, CastOperation as Cast, FloatPredicate as Fp,
    IntPredicate as Ip, IntegerFlags, Type as LlType, TypeKind,
};

use super::*;

mod casts;
mod checks;
pub(crate) mod comparison;
mod debug_events;
mod folded_call;
mod inline_asm;
mod memory;
pub(crate) mod output;
mod transport;
use memory::{ScopedStack, StackOwner, StaticBytes};
use transport::CopyKind;

/// A referenced filename's constant address and its module-local identity.
#[derive(Clone)]
struct CheckFile<'m, 'ctx> {
    id: usize,
    address: Native<'m, 'ctx>,
}

/// Module-private check data, separate from the source program's symbol namespace.
#[derive(Default)]
pub(super) struct CheckCache<'m, 'ctx> {
    pub(super) hooks: CheckHooks,
    providers: [Option<Rc<checks::Provider<'m, 'ctx>>>; CheckHook::ALL.len()],
    assertion: Option<Native<'m, 'ctx>>,
    files: BTreeMap<String, CheckFile<'m, 'ctx>>,
    arithmetic:
        BTreeMap<(&'static str, u32, usize, checks::ArithmeticTrace), Rc<LlFunction<'m, 'ctx>>>,
}

impl CheckCache<'_, '_> {
    pub(super) fn new(hooks: CheckHooks) -> Self {
        Self {
            hooks,
            ..Self::default()
        }
    }
}

/// The compiler byte-order endpoint, materialized only for units that use it.
pub(super) struct ByteComparison<'m, 'ctx> {
    name: &'static str,
    callee: Option<Rc<LlFunction<'m, 'ctx>>>,
}

impl ByteComparison<'_, '_> {
    pub(super) fn new(name: &'static str) -> Self {
        Self { name, callee: None }
    }
}

pub(super) fn emit_function<'m>(
    mut folded: evaluate::Plan,
    aggregates: &data_image::Aggregates<'m, 'm>,
    types: &TypeCache<'_, '_, 'm>,
    module: &'m Module<'m>,
    symbols: &mut NamedValues<'m, 'm>,
    checks: &mut CheckCache<'m, 'm>,
    byte_comparison: &mut ByteComparison<'m, 'm>,
    wasm_output_flag: Option<LlType<'m>>,
    naked: &crate::inline_asm::NakedBodies,
    name: &str,
    body: &LlvmEmissionFunction<'_>,
    native: &LlFunction<'m, 'm>,
    plan: &AbiPlan,
    debug: Option<(
        &debug::DebugEmitter<'_, '_, 'm, 'm>,
        debug::FunctionScope<'_, 'm, 'm>,
    )>,
) -> Result<(), CodegenError> {
    let function = body.function();
    let entry = function
        .blocks
        .first()
        .ok_or_else(|| invalid("function has no entry block"))?;
    if let Some((_, debug)) = &debug {
        native.set_subprogram(debug.subprogram)?;
    }
    if naked.contains(types.emitter, name) {
        let debug = debug
            .map(|(di, scope)| di.function(function, scope, |_, _| false))
            .transpose()?;
        let block = module.append_basic_block(native, "bb0")?;
        let mut builder = module.builder()?;
        builder.position_at_end(&block)?;
        for instruction in &function.instructions {
            let InstructionKind::RawBytes { bytes } = &instruction.kind else {
                continue;
            };
            if let Some(debug) = &debug {
                builder.set_current_debug_location2(Some(
                    debug
                        .locations
                        .get(&instruction.id.0)
                        .copied()
                        .unwrap_or(debug.unattributed),
                ))?;
            }
            asm(
                types,
                module,
                &mut builder,
                &crate::inline_asm::raw_bytes(bytes),
                "~{memory}",
            )?;
        }
        // A raw body has one block. Its return is a terminator, not part of
        // the final #bytes directive.
        if let Some(debug) = &debug {
            builder.set_current_debug_location2(Some(debug.terminator(entry.id)))?;
        }
        if !function.flags.policy.is_no_call() {
            asm(types, module, &mut builder, "ret", "")?;
        }
        builder.build_unreachable()?;
        return Ok(());
    }
    let blocks = function
        .blocks
        .iter()
        .map(|block| module.append_basic_block(native, &format!("bb{}", block.id.0)))
        .collect::<Result<Vec<_>, _>>()?;
    let allocas = module.builder()?;
    let mut builder = module.builder()?;
    builder.position_at_end(&blocks[0])?;
    let mut state = FunctionBuilderState {
        aggregates,
        types,
        module,
        symbols,
        checks,
        byte_comparison,
        wasm_output_flag,
        naked,
        body,
        native,
        plan,
        allocas,
        last_alloca: None,
        builder,
        blocks,
        values: vec![None; function.values.len()],
        raw_values: BTreeMap::new(),
        stack_marks: BTreeMap::new(),
        scoped_stack: ScopedStack::default(),
        single_use_local: None,
        descriptor_aliases: BTreeSet::new(),
        places: vec![None; function.places.len()],
        output_slots: Vec::new(),
        incoming: Vec::new(),
        current: 0,
        outline_arithmetic: false,
        debug_policy: debug_events::DebugPolicy::None,
    };
    if let Some((_, debug)) = &debug {
        state.set_debug_policy(debug_events::DebugPolicy::Unlocated(debug.unattributed))?;
    }
    state.parameters(entry)?;
    let debug = debug
        .map(|(di, scope)| {
            di.function(function, scope, |id, place| state.incoming_home(id, place))
                .map(|info| (di.records(), info))
        })
        .transpose()?;
    if let Some((di, debug)) = &debug {
        state.debug_parameters(di, debug)?;
    }
    state.set_debug_policy(debug_events::DebugPolicy::None)?;
    state.constant_homes(&folded)?;
    // Allocate each frame slot once in instruction order, independent of
    // block layout. Skip homes already backed by parameters or constants.
    let mut scopes = BTreeSet::new();
    let mut promoted = BTreeSet::new();
    let mut packs = false;
    for instruction in &function.instructions {
        match instruction.kind {
            InstructionKind::AcquireScoped { scope }
            | InstructionKind::RetainTemporary { scope, .. } => {
                scopes.insert(scope);
            },
            InstructionKind::PromoteScope { from, to } => {
                scopes.extend([from, to]);
                promoted.insert(from);
            },
            InstructionKind::AcquireTemporary { .. } => packs = true,
            _ => (),
        }
        if let InstructionKind::AllocStack { place } = instruction.kind
            && state.places[place.0 as usize].is_none()
        {
            let row = &function.places[place.0 as usize];
            let slot = state.slot(types.addressable(row.ty)?, row.alignment)?;
            state.places[place.0 as usize] = Some(Rc::new(slot));
        }
    }
    if !scopes.is_empty() {
        state.start_scoped_stack(scopes, promoted, packs)?;
    }
    let order = function.emission_order();
    state.prepare_blocks(&order, debug.as_ref().map(|(_, info)| info))?;
    let outline = types.emitter.debug_format.is_some()
        && !types.emitter.optimized
        && types.emitter.arithmetic_overflow_check == jai_base::RuntimeCheckMode::NONFATAL
        && types
            .emitter
            .check_hooks
            .contains(CheckHook::ArithmeticOverflow);
    // Sequential output borrows cannot overlap. Reinitialize one small
    // writable range per invocation instead of growing the frame per call.
    let temporary = if types.emitter.is_wasm64()
        && let Some(max) = folded
            .calls
            .values()
            .filter_map(|plan| plan.effect.output().map(|output| output.bytes.len()))
            .max()
    {
        Some(state.slot(types.bytes(max as u64)?, 1)?)
    } else {
        None
    };
    for &id in order.reachable() {
        state.current = id.0 as usize;
        let block = &function.blocks[state.current];
        // Avoid adding calls to small blocks such as loop increments. Outlining
        // pays for itself where many failure edges divide one straight-line run.
        state.outline_arithmetic = outline
            && block
                .instructions
                .iter()
                .filter(|id| state.needs_arithmetic_guard(&function.instructions[id.0 as usize]))
                .nth(3)
                .is_some();
        state
            .builder
            .position_at_end(&state.blocks[state.current])?;
        for (index, &id) in block.instructions.iter().enumerate() {
            let instruction = &function.instructions[id.0 as usize];
            if let Some((di, debug)) = &debug {
                let policy = match function.instruction_metadata(instruction.id).debug_location {
                    jai_jir::DebugLocationState::Inherit => debug_events::DebugPolicy::Located(
                        debug
                            .locations
                            .get(&id.0)
                            .copied()
                            .unwrap_or(debug.unattributed),
                    ),
                    jai_jir::DebugLocationState::Suppress => {
                        debug_events::DebugPolicy::Unlocated(debug.unattributed)
                    },
                };
                state.set_debug_policy(policy)?;
                if let Some(events) = debug
                    .before
                    .get(&crate::debug::DebugEmissionSite::Instruction(id))
                {
                    state.debug_events(di, debug, events)?;
                }
            }
            if matches!(instruction.kind, InstructionKind::Call { .. })
                && let Some(plan) = folded.calls.remove(&id)
            {
                state.folded_call(instruction, &plan, temporary.as_ref())
            } else {
                state.instruction(instruction, &block.instructions[index + 1..])
            }
            .map_err(|error| {
                error.at_source(function.instruction_metadata(instruction.id).source)
            })?;
            if let Some((di, debug)) = &debug
                && let Some(events) = debug.after.get(&id.0)
            {
                state.debug_events(di, debug, events)?;
            }
        }
        if let Some((di, debug)) = &debug {
            let location = debug.terminator(block.id);
            state.set_debug_policy(debug_events::DebugPolicy::Located(location))?;
            if let Some(events) = debug
                .before
                .get(&crate::debug::DebugEmissionSite::Terminator(block.id))
            {
                state.debug_events(di, debug, events)?;
            }
        }
        state.terminate(
            block
                .terminator
                .as_ref()
                .ok_or_else(|| invalid("missing JIR terminator"))?,
            folded.branches.remove(&block.id),
        )?;
    }
    for edge in &state.incoming {
        let parameters = &function.blocks[edge.target.0 as usize].parameters;
        for (parameter, source) in parameters.iter().zip(&edge.arguments) {
            state
                .value(parameter.value)?
                .add_incoming(&[(&*state.value(*source)?, &edge.predecessor)])?;
        }
    }
    Ok(())
}

struct Incoming<'m, 'ctx> {
    target: BlockId,
    arguments: Vec<ValueId>,
    predecessor: BasicBlock<'m, 'ctx>,
}

type Native<'m, 'ctx> = Rc<Value<'m, 'ctx>>;

#[derive(Clone)]
enum Operand<'s, 'm, 'ctx> {
    Native(Native<'m, 'ctx>),
    Sparse(&'s data_image::Sparse<'m, 'ctx>),
}

struct FunctionBuilderState<'s, 'a, 'f, 'm, 'ctx> {
    types: &'s TypeCache<'s, 'a, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &'s mut NamedValues<'m, 'ctx>,
    checks: &'s mut CheckCache<'m, 'ctx>,
    byte_comparison: &'s mut ByteComparison<'m, 'ctx>,
    wasm_output_flag: Option<LlType<'ctx>>,
    naked: &'s crate::inline_asm::NakedBodies,
    body: &'s LlvmEmissionFunction<'f>,
    native: &'s LlFunction<'m, 'ctx>,
    plan: &'s AbiPlan,
    allocas: Builder<'m, 'ctx>,
    last_alloca: Option<Value<'m, 'ctx>>,
    builder: Builder<'m, 'ctx>,
    blocks: Vec<BasicBlock<'m, 'ctx>>,
    incoming: Vec<Incoming<'m, 'ctx>>,
    current: usize,
    outline_arithmetic: bool,
    aggregates: &'s data_image::Aggregates<'m, 'ctx>,
    values: Vec<Option<Operand<'s, 'm, 'ctx>>>,
    raw_values: BTreeMap<ValueId, Native<'m, 'ctx>>,
    /// Saved SP for packs alone, exact reservation header on a shared stack.
    stack_marks: BTreeMap<ValueId, Value<'m, 'ctx>>,
    scoped_stack: ScopedStack<'m, 'ctx>,
    single_use_local: Option<Vec<bool>>,
    descriptor_aliases: BTreeSet<PlaceId>,
    places: Vec<Option<Native<'m, 'ctx>>>,
    /// Incoming result destinations as (logical result ordinal, pointer), in
    /// canonical operand order. Marker results have none.
    output_slots: Vec<(usize, Value<'m, 'ctx>)>,
    debug_policy: debug_events::DebugPolicy<'m, 'ctx>,
}

impl<'s, 'm, 'ctx> FunctionBuilderState<'s, '_, '_, 'm, 'ctx> {
    /// Keep native layout in JIR order. Phi inputs are attached after all
    /// bodies exist, including producers on backedges.
    fn prepare_blocks(
        &mut self,
        order: &jai_jir::EmissionOrder,
        debug: Option<&debug::FunctionDebug<'m, 'ctx>>,
    ) -> Result<(), CodegenError> {
        let blocks = &self.body.function().blocks;
        for (index, block) in blocks.iter().enumerate().skip(1) {
            if order.is_reachable(block.id) && block.parameters.is_empty() {
                continue;
            }
            self.builder.position_at_end(&self.blocks[index])?;
            if !order.is_reachable(block.id) {
                // No dominance guarantee in dead code. Keep the label but
                // neither read undefined operands nor add dead phi edges.
                if let Some(debug) = debug {
                    self.set_debug_policy(debug_events::DebugPolicy::Located(
                        debug.terminator(block.id),
                    ))?;
                }
                self.builder.build_unreachable()?;
                self.set_debug_policy(debug_events::DebugPolicy::None)?;
                continue;
            }
            for param in &block.parameters {
                let ty = self.value_type(param.ty)?;
                let phi = self.builder.build_phi(ty, c"")?;
                self.bind(param.value, Rc::new(phi));
            }
        }
        Ok(())
    }

    fn bind(&mut self, id: ValueId, value: Native<'m, 'ctx>) {
        self.values[id.0 as usize] = Some(Operand::Native(value));
    }

    fn operand(&self, id: ValueId) -> Result<Operand<'s, 'm, 'ctx>, CodegenError> {
        self.values[id.0 as usize]
            .clone()
            .ok_or(CodegenError::MissingValue(id))
    }
    fn value(&self, id: ValueId) -> Result<Native<'m, 'ctx>, CodegenError> {
        match self.operand(id)? {
            Operand::Native(value) => Ok(value),
            Operand::Sparse(source) => source.address(self.types, self.module, self.symbols),
        }
    }
    fn value_type(&self, ty: TypeId) -> Result<LlType<'ctx>, CodegenError> {
        if self.types.emitter.uses_aggregate_storage(ty)? {
            self.types.ptr()
        } else {
            self.types.ty(ty)
        }
    }
    fn lir_type(&self, id: ValueId) -> TypeId {
        self.body.function().values[id.0 as usize].ty
    }
    fn symbol(&self, source: &str) -> Result<Native<'m, 'ctx>, CodegenError> {
        self.symbols
            .get(&self.types.emitter.symbol(source))
            .cloned()
            .ok_or_else(|| invalid(format!("missing native symbol `{source}`")))
    }
    fn slot(&mut self, ty: LlType<'ctx>, alignment: u32) -> Result<Value<'m, 'ctx>, CodegenError> {
        self.allocas
            .position_after_allocas(&self.blocks[0], self.last_alloca.as_ref())?;
        let slot = self.allocas.build_alloca(ty, c"")?;
        slot.set_alignment(alignment.max(1))?;
        self.last_alloca = Some(slot.clone());
        Ok(slot)
    }
    fn storage_slot(&mut self, ty: TypeId) -> Result<Value<'m, 'ctx>, CodegenError> {
        self.slot(
            self.types.storage(ty)?,
            align(self.types.emitter.type_alignment(ty)?)?,
        )
    }
    // Both memory and an assembly register can contain a noncanonical
    // boolean. The VM tests the entire byte, not just its bottom bit.
    fn bool_from_byte(&mut self, value: &Value<'_, 'ctx>) -> Result<Value<'m, 'ctx>, CodegenError> {
        let zero = self.module.const_null(value.ty())?;
        Ok(self.builder.build_icmp(Ip::NotEqual, value, &zero, c"")?)
    }
    fn load(
        &mut self,
        ty: LlType<'ctx>,
        pointer: &Value<'_, 'ctx>,
        alignment: u32,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        // Loading i1 would assume canonical bytes even for aliased storage.
        let boolean = ty.integer_width() == Some(1);
        let storage = if boolean { self.types.int(8)? } else { ty };
        let value = self.builder.build_load2(storage, pointer, c"")?;
        value.set_alignment(alignment.max(1))?;
        if boolean {
            return self.bool_from_byte(&value);
        }
        Ok(value)
    }
    fn store(
        &mut self,
        value: &Value<'_, 'ctx>,
        pointer: &Value<'_, 'ctx>,
        alignment: u32,
    ) -> Result<(), CodegenError> {
        let byte;
        let value = if value.ty().integer_width() == Some(1) {
            byte = self
                .builder
                .build_cast(Cast::ZExt, value, self.types.int(8)?, c"")?;
            &byte
        } else {
            value
        };
        self.builder
            .build_store(value, pointer)?
            .set_alignment(alignment.max(1))?;
        Ok(())
    }
    fn bytes_at(
        &mut self,
        pointer: &Value<'m, 'ctx>,
        displacement: u64,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if displacement == 0 {
            return Ok(pointer.clone());
        }
        let index = self
            .module
            .const_int(self.types.int(64)?, displacement, false)?;
        Ok(self
            .builder
            .build_gep2(self.types.int(8)?, pointer, &[&index], c"")?)
    }
    fn binary(
        &mut self,
        op: Bin,
        left: &Value<'_, 'ctx>,
        right: &Value<'_, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        Ok(self
            .builder
            .build_binary(op, left, right, IntegerFlags::default(), c"")?)
    }
    fn call_intrinsic(
        &mut self,
        name: &str,
        types: &[LlType<'ctx>],
        arguments: &[&Value<'m, 'ctx>],
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let function = self.module.get_intrinsic_declaration(name, types)?;
        self.located_call(|builder| builder.call(&function, arguments, ""))
    }
    // A Jai resizable-array parameter aliases the actual descriptor, which
    // can be a packed field. Its local layout is not an alignment promise.
    fn place_alignment(&self, row: &jai_jir::Place) -> u32 {
        if self.descriptor_aliases.contains(&row.storage_root) {
            1
        } else {
            row.alignment.max(1)
        }
    }
    fn place(&self, id: PlaceId) -> Result<Native<'m, 'ctx>, CodegenError> {
        if let Some(pointer) = &self.places[id.0 as usize] {
            return Ok(Rc::clone(pointer));
        }
        let place = self
            .body
            .function()
            .places
            .get(id.0 as usize)
            .ok_or(CodegenError::MissingPlace(id))?;
        if place.projections.is_empty() {
            match &place.root {
                PlaceRoot::Global { symbol, .. }
                | PlaceRoot::External { symbol, .. }
                | PlaceRoot::DataImage { symbol, .. } => return self.symbol(symbol),
                PlaceRoot::WasmImageDirectory => {
                    return self
                        .symbols
                        .get(jai_runtime_abi::WASM_IMAGE_DIRECTORY)
                        .cloned()
                        .ok_or_else(|| invalid("missing wasm heap directory"));
                },
                PlaceRoot::Pointer { value } => return self.value(*value),
                PlaceRoot::Stack => {},
            }
        }
        Err(CodegenError::MissingPlace(id))
    }

    fn instruction(
        &mut self,
        instruction: &Instruction,
        following: &[jai_jir::InstId],
    ) -> Result<(), CodegenError> {
        let result = match &instruction.kind {
            InstructionKind::Constant { constant } => {
                let id = instruction.results[0];
                let ty = self.lir_type(id);
                match self.aggregates.get(constant) {
                    None => Rc::new(data_image::constant(
                        self.types,
                        self.module,
                        self.symbols,
                        ty,
                        *constant,
                    )?),
                    Some(data_image::Aggregate::Image(slot)) => {
                        self.value_from_storage(id, ty, Rc::clone(slot))?
                    },
                    Some(data_image::Aggregate::Sparse(sparse)) => {
                        self.values[id.0 as usize] = Some(Operand::Sparse(sparse));
                        return Ok(());
                    },
                    Some(data_image::Aggregate::Local(storage)) => {
                        let e = self.types.emitter;
                        let slot = Rc::new(self.storage_slot(ty)?);
                        self.zero(&slot, e.layout_size(ty)?)?;
                        for piece in storage.pieces() {
                            let source_size = e.layout_size(piece.source_type())?;
                            let destination = self.bytes_at(&slot, piece.destination())?;
                            let source = data_image::storage_constant(
                                self.types,
                                self.module,
                                self.symbols,
                                piece.source_type(),
                                piece.source(),
                            )?;
                            if piece.source_offset() == 0 && piece.size() == source_size {
                                self.store(&source, &destination, 1)?;
                            } else if let Some(bytes) =
                                data_image::piece_bytes(e, piece, source_size)?
                            {
                                let source = self.module.const_string_in_context2(&bytes, false)?;
                                self.store(&source, &destination, 1)?;
                            } else {
                                let temporary = self.slot(
                                    source.ty(),
                                    align(e.type_alignment(piece.source_type())?)?,
                                )?;
                                self.store(&source, &temporary, 1)?;
                                let address = self.bytes_at(&temporary, piece.source_offset())?;
                                self.copy_disjoint(&destination, &address, piece.size())?;
                            }
                        }
                        self.value_from_storage(id, ty, slot)?
                    },
                }
            },
            InstructionKind::FunctionRef { symbol, .. } => self.symbol(symbol)?,
            InstructionKind::AllocStack { place }
            | InstructionKind::ProjectDereference { result: place, .. } => {
                if let InstructionKind::ProjectDereference { pointer, .. } = instruction.kind {
                    self.places[place.0 as usize] = Some(self.value(pointer)?);
                }
                let row = &self.body.function().places[place.0 as usize];
                // Stamp the declaration, not the physical reservation. Both
                // entry allocas and cells retained by defers can be reused.
                if self.types.emitter.poison_uninitialized
                    && row.initialization == jai_jir::PlaceInitialization::ExplicitlyUninitialized
                    && let size @ 1..=4096 = self.types.emitter.layout_size(row.ty)?
                {
                    self.poison_local(self.place(*place)?.as_ref(), size)?;
                }
                return Ok(());
            },
            InstructionKind::AcquireTemporary { count } => Rc::new(self.acquire_temporary(
                instruction.results[0],
                Some(*count),
                StackOwner::Pack(instruction.results[0]),
            )?),
            InstructionKind::AcquireScoped { scope } => Rc::new(self.acquire_temporary(
                instruction.results[0],
                None,
                StackOwner::Scope(*scope),
            )?),
            InstructionKind::ReleaseTemporary { pointer } => {
                self.release_stack(StackOwner::Pack(*pointer))?;
                return Ok(());
            },
            InstructionKind::RetainTemporary { pointer, scope } => {
                self.retain_temporary(*pointer, *scope)?;
                return Ok(());
            },
            InstructionKind::PromoteScope { from, to } => {
                self.promote_scope(*from, *to)?;
                return Ok(());
            },
            InstructionKind::ReleaseScope { scope } => {
                self.release_stack(StackOwner::Scope(*scope))?;
                return Ok(());
            },
            InstructionKind::AddressOf { place, .. } => self.place(*place)?,
            InstructionKind::Load { place } => {
                let row = &self.body.function().places[place.0 as usize];
                let pointer = self.place(*place)?;
                let size = self.types.emitter.layout_size(row.ty)?;
                if size == 0 {
                    // A marker can have an address at the end of an object.
                    // The LLVM storage placeholder must never be read there.
                    Rc::new(self.module.const_null(self.types.ty(row.ty)?)?)
                } else if self.types.emitter.is_aggregate_payload(row.ty)
                    && self.direct_store(instruction.results[0], following)
                {
                    // The sole reader is Store's overlap-safe raw byte transfer.
                    // Don't bind a borrowed address as a reusable SSA snapshot.
                    self.raw_values.insert(instruction.results[0], pointer);
                    return Ok(());
                } else if self.types.emitter.uses_aggregate_storage(row.ty)? {
                    let slot = self.storage_slot(row.ty)?;
                    self.copy_disjoint(&slot, &pointer, size)?;
                    Rc::new(slot)
                } else if self.types.emitter.is_aggregate_payload(row.ty) {
                    // Preserve loaded padding and pointer-bearing union members at the load,
                    // not at a later reinterpret/box/store after the source can change.
                    let slot = Rc::new(self.storage_slot(row.ty)?);
                    self.copy_disjoint(&slot, &pointer, size)?;
                    let value = self.load(
                        self.types.ty(row.ty)?,
                        &slot,
                        align(self.types.emitter.type_alignment(row.ty)?)?,
                    )?;
                    self.raw_values.insert(instruction.results[0], slot);
                    Rc::new(value)
                } else {
                    Rc::new(self.load(
                        self.types.ty(row.ty)?,
                        &pointer,
                        self.place_alignment(row),
                    )?)
                }
            },
            InstructionKind::AtomicLoadAcquire { place } => {
                let ty = self.body.function().places[place.0 as usize].ty;
                let pointer = self.place(*place)?;
                // Atomic JIR already carries the storage type (u8 for bool).
                let load = self
                    .builder
                    .build_load2(self.types.ty(ty)?, &pointer, c"")?;
                load.set_alignment(align(self.types.emitter.type_alignment(ty)?)?)?;
                load.set_ordering(jai_llvm::AtomicOrdering::Acquire)?;
                Rc::new(load)
            },
            InstructionKind::AtomicStoreRelease { place, value } => {
                let ty = self.body.function().places[place.0 as usize].ty;
                let pointer = self.place(*place)?;
                let value = self.value(*value)?;
                let store = self.builder.build_store(&value, &pointer)?;
                store.set_alignment(align(self.types.emitter.type_alignment(ty)?)?)?;
                store.set_ordering(jai_llvm::AtomicOrdering::Release)?;
                return Ok(());
            },
            InstructionKind::AtomicCmpXchg {
                place,
                expected,
                desired,
            } => {
                let pointer = self.place(*place)?;
                let expected = self.value(*expected)?;
                let desired = self.value(*desired)?;
                let ordering = jai_llvm::AtomicOrdering::SequentiallyConsistent;
                let observed = self.builder.build_atomic_cmp_xchg(
                    &pointer, &expected, &desired, ordering, ordering, false,
                )?;
                Rc::new(self.builder.build_extract_value(&observed, 0, c"")?)
            },
            InstructionKind::Store { place, value } => {
                let row = &self.body.function().places[place.0 as usize];
                if self.types.emitter.is_void_type(row.ty) {
                    return Ok(());
                }
                let pointer = self.place(*place)?;
                if let Some(raw) = self.raw_values.get(value).cloned() {
                    if !Rc::ptr_eq(&pointer, &raw) {
                        self.copy(&pointer, &raw, self.types.emitter.layout_size(row.ty)?)?;
                    }
                } else if self.types.emitter.uses_aggregate_storage(row.ty)? {
                    let function = self.body.function();
                    // A constant lives in immutable storage or a private slot;
                    // a materialized Load likewise owns a private snapshot. Even
                    // a destination reached through a pointer cannot alias it.
                    let disjoint = match crate::body::defining_instruction(function, *value)
                        .map(|op| &op.kind)
                    {
                        Some(InstructionKind::Constant { .. } | InstructionKind::Load { .. }) => {
                            true
                        },
                        None => {
                            row.projections.is_empty()
                                && matches!(row.root, PlaceRoot::Stack)
                                && matches!(function.values[value.0 as usize].definition,
                                jai_jir::ValueDefinition::BlockParameter { block, .. } if block.0 == 0)
                        },
                        _ => false,
                    };
                    let kind = if disjoint {
                        CopyKind::Disjoint
                    } else {
                        CopyKind::MayOverlap
                    };
                    self.write_operand(&pointer, *value, row.ty, kind)?;
                } else {
                    self.store(&*self.value(*value)?, &pointer, self.place_alignment(row))?;
                }
                return Ok(());
            },
            InstructionKind::ProjectMember { result, base } => {
                let row = &self.body.function().places[result.0 as usize];
                let offset = match row.projections.last() {
                    Some(
                        Projection::Member { byte_offset, .. }
                        | Projection::Tag { byte_offset, .. },
                    ) => *byte_offset,
                    _ => return Err(invalid("missing member displacement")),
                };
                let base = self.place(*base)?;
                // Only member/tag chains rooted in compiler-owned storage
                // prove that address formation stays within one allocation.
                let pointer = if offset != 0
                    && matches!(
                        row.root,
                        PlaceRoot::Stack | PlaceRoot::Global { .. } | PlaceRoot::DataImage { .. }
                    )
                    && row
                        .projections
                        .iter()
                        .all(|p| matches!(p, Projection::Member { .. } | Projection::Tag { .. }))
                {
                    let index = self.module.const_int(self.types.int(64)?, offset, false)?;
                    self.builder
                        .build_inbounds_gep2(self.types.int(8)?, &base, &[&index], c"")?
                } else {
                    self.bytes_at(&base, offset)?
                };
                self.places[result.0 as usize] = Some(Rc::new(pointer));
                return Ok(());
            },
            InstructionKind::ProjectIndex {
                result,
                base,
                index,
                bounds_check,
            } => {
                self.project_index(instruction, *result, *base, *index, *bounds_check)?;
                return Ok(());
            },
            InstructionKind::PointerMask { pointer, mask } => {
                let pointer = self.value(*pointer)?;
                let mask = self.value(*mask)?;
                Rc::new(
                    self.call_intrinsic("llvm.ptrmask", &[pointer.ty(), mask.ty()], &[
                        &pointer, &mask,
                    ])?,
                )
            },
            InstructionKind::PointerOffset {
                pointer,
                offset,
                subtract,
            } => Rc::new(self.pointer_offset(*pointer, *offset, *subtract)?),
            InstructionKind::ArrayCount { place } => Rc::new(self.array_count(*place)?),
            InstructionKind::ArrayData { place } | InstructionKind::StringData { place } => {
                self.array_data(*place, true)?
            },
            InstructionKind::ArrayViewFromPlace { place, to } => {
                let count = self.array_count(*place)?;
                let data = self.array_data(*place, true)?;
                Rc::new(self.descriptor(*to, &count, &data)?)
            },
            InstructionKind::ArrayViewFromArray {
                place,
                offset,
                count,
                to,
            } => Rc::new(self.slice(instruction, *place, *offset, *count, *to)?),
            InstructionKind::ArrayViewFromData { data, count, to } => {
                Rc::new(self.descriptor(*to, &*self.value(*count)?, &*self.value(*data)?)?)
            },
            InstructionKind::StringFromData { data, count } => Rc::new(self.descriptor(
                self.lir_type(instruction.results[0]),
                &*self.value(*count)?,
                &*self.value(*data)?,
            )?),
            InstructionKind::ContextCreate { ty } => Rc::new(self.context_create(*ty)?),
            InstructionKind::ContextPush { value } => Rc::new(self.context_push(*value)?),
            InstructionKind::ContextRestore { value } => return self.context_restore(*value),
            InstructionKind::Check { kind, value } => {
                self.emit_check(instruction, *kind, *value)?;
                return Ok(());
            },
            InstructionKind::Binary {
                op,
                lhs,
                rhs,
                overflow,
            } => Rc::new(self.emit_binary(instruction, *op, *lhs, *rhs, *overflow)?),
            InstructionKind::Compare { op, lhs, rhs } => {
                Rc::new(self.emit_compare(*op, *lhs, *rhs)?)
            },
            InstructionKind::Select {
                condition,
                then_value,
                else_value,
            } => {
                let (condition, yes, no) = (
                    self.value(*condition)?,
                    self.value(*then_value)?,
                    self.value(*else_value)?,
                );
                Rc::new(self.builder.build_select(&condition, &yes, &no, c"")?)
            },
            InstructionKind::Cast {
                value,
                kind: CastKind::Distinct,
                ..
            } => {
                let id = instruction.results[0];
                self.values[id.0 as usize] = Some(self.operand(*value)?);
                if let Some(raw) = self.raw_values.get(value).cloned() {
                    self.raw_values.insert(id, raw);
                }
                return Ok(());
            },
            InstructionKind::Cast { value, to, kind } => {
                self.emit_cast(instruction, *value, *to, *kind)?
            },
            InstructionKind::Call {
                callee,
                context,
                arguments,
                inlining,
            } => return self.emit_call(instruction, callee, *context, arguments, *inlining),
            InstructionKind::ByteCompare { lhs, rhs, count } => {
                Rc::new(self.compare_bytes(*lhs, *rhs, *count)?)
            },
            InstructionKind::ByteTransfer {
                dest,
                source,
                count,
            } => {
                return self.byte_transfer(*dest, *source, *count);
            },
            InstructionKind::ScalarIntrinsic { op, value, funnel } => {
                let a = self.value(*value)?;
                let mut args = vec![Rc::clone(&a)];
                if op.zero_flag() {
                    args.push(Rc::new(self.module.const_null(self.types.int(1)?)?));
                }
                for &id in funnel.iter().flatten() {
                    args.push(self.value(id)?);
                }
                Rc::new(self.call_intrinsic(
                    op.llvm_base(),
                    &[a.ty()],
                    &args.iter().map(Rc::as_ref).collect::<Vec<_>>(),
                )?)
            },
            InstructionKind::DebugBreak => {
                self.call_intrinsic("llvm.debugtrap", &[], &[])?;
                return Ok(());
            },
            InstructionKind::DebugValue { .. } => return Ok(()),
            InstructionKind::ExecutionResource(_) => {
                // The native runtime is not managed by a compiler activation.
                for &id in &instruction.results {
                    let zero = self.module.const_null(self.types.ty(self.lir_type(id))?)?;
                    let inactive = self.builder.build_freeze(&zero, c"")?;
                    self.bind(id, Rc::new(inactive));
                }
                return Ok(());
            },
            InstructionKind::InlineAsm {
                region,
                inputs,
                clobbers,
            } => {
                self.inline_asm(instruction, region, inputs, clobbers)?;
                return Ok(());
            },
            InstructionKind::RawBytes { bytes } => {
                let clobbers =
                    crate::inline_asm::raw_byte_clobbers(self.types.emitter.target.physical())
                        .ok_or_else(|| invalid("#bytes unsupported on this target"))?;
                self.asm(&crate::inline_asm::raw_bytes(bytes), &clobbers)?;
                return Ok(());
            },
            kind => {
                return Err(CodegenError::UnsupportedInstruction(format!(
                    "direct LLVM: {kind:?}"
                )));
            },
        };
        let [id] = instruction.results.as_slice() else {
            return Err(invalid("wrong direct instruction result count"));
        };
        self.bind(*id, result);
        Ok(())
    }

    fn emit_binary(
        &mut self,
        instruction: &Instruction,
        op: BinaryOp,
        lhs: ValueId,
        rhs: ValueId,
        overflow: OverflowMode,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let ty = self.lir_type(lhs);
        let (left, right) = (self.value(lhs)?, self.value(rhs)?);
        let emitter = self.types.emitter;
        let float = emitter.is_float(ty);
        if !float && op.has_independent_count() {
            return self.shift_or_rotate(instruction, op, ty, self.lir_type(rhs), &left, &right);
        }
        if !float && op.can_fault_on_zero_integer_divisor() {
            return self.divide(instruction, op, ty, overflow, &left, &right);
        }
        if self.needs_arithmetic_guard(instruction) {
            return self.checked_binary(instruction, op, ty, &left, &right);
        }
        let op = match (op, float) {
            (BinaryOp::Add, true) => Bin::FAdd,
            (BinaryOp::Sub, true) => Bin::FSub,
            (BinaryOp::Mul, true) => Bin::FMul,
            (BinaryOp::Div, true) => Bin::FDiv,
            (BinaryOp::Rem, true) => Bin::FRem,
            (BinaryOp::Add, false) => Bin::Add,
            (BinaryOp::Sub, false) => Bin::Sub,
            (BinaryOp::Mul, false) => Bin::Mul,
            (BinaryOp::And, false) => Bin::And,
            (BinaryOp::Or, false) => Bin::Or,
            (BinaryOp::Xor, false) => Bin::Xor,
            _ => {
                return Err(CodegenError::UnsupportedInstruction(format!(
                    "direct binary {op:?}"
                )));
            },
        };
        self.binary(op, &left, &right)
    }

    fn emit_compare(
        &mut self,
        op: CompareOp,
        lhs: ValueId,
        rhs: ValueId,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let ty = self.lir_type(lhs);
        let (left, right) = (self.value(lhs)?, self.value(rhs)?);
        let emitter = self.types.emitter;
        if emitter.is_float(ty) {
            let predicate = match op {
                CompareOp::Equal => Fp::OrderedEqual,
                CompareOp::NotEqual => Fp::UnorderedNotEqual,
                CompareOp::Less => Fp::OrderedLess,
                CompareOp::LessEqual => Fp::OrderedLessEqual,
                CompareOp::Greater => Fp::OrderedGreater,
                CompareOp::GreaterEqual => Fp::OrderedGreaterEqual,
            };
            return Ok(self.builder.build_fcmp(predicate, &left, &right, c"")?);
        }
        if !matches!(left.ty().kind(), TypeKind::Integer | TypeKind::Pointer)
            || emitter.uses_aggregate_storage(ty)?
        {
            return self.compare_aggregate(op, ty, &left, &right);
        }
        let signed = emitter.is_signed_integer(ty);
        let predicate = match (op, signed) {
            (CompareOp::Equal, _) => Ip::Equal,
            (CompareOp::NotEqual, _) => Ip::NotEqual,
            (CompareOp::Less, true) => Ip::SignedLess,
            (CompareOp::LessEqual, true) => Ip::SignedLessEqual,
            (CompareOp::Greater, true) => Ip::SignedGreater,
            (CompareOp::GreaterEqual, true) => Ip::SignedGreaterEqual,
            (CompareOp::Less, false) => Ip::UnsignedLess,
            (CompareOp::LessEqual, false) => Ip::UnsignedLessEqual,
            (CompareOp::Greater, false) => Ip::UnsignedGreater,
            (CompareOp::GreaterEqual, false) => Ip::UnsignedGreaterEqual,
        };
        Ok(self.builder.build_icmp(predicate, &left, &right, c"")?)
    }

    fn emit_cast(
        &mut self,
        instruction: &Instruction,
        input: ValueId,
        to: TypeId,
        kind: CastKind,
    ) -> Result<Native<'m, 'ctx>, CodegenError> {
        let from = self.lir_type(input);
        let e = self.types.emitter;
        if kind == CastKind::Reinterpret {
            let source_size = e.any_payload_size(from)?;
            let target_size = e.any_payload_size(to)?;
            if source_size != target_size {
                return Err(invalid(format!(
                    "reinterpret changes size from {source_size} to {target_size} bytes"
                )));
            }
            if target_size == 0 {
                return Ok(Rc::new(self.module.const_null(self.types.ty(to)?)?));
            }
            let alignment = align(
                e.any_payload_alignment(from)?
                    .max(e.any_payload_alignment(to)?),
            )?;
            let slot = Rc::new(self.slot(self.types.bytes(source_size)?, alignment)?);
            self.snapshot_bytes(&slot, input, from)?;
            return self.value_from_storage(instruction.results[0], to, slot);
        }
        if matches!(e.types.get(to), Some(Type::Primitive(PrimitiveType::Any))) {
            if matches!(e.types.get(from), Some(Type::Primitive(PrimitiveType::Any))) {
                return self.value(input);
            }
            let descriptor = kind
                .any_descriptor()
                .ok_or_else(|| invalid("Any conversion has no selected descriptor"))?;
            let payload = e
                .types
                .get(from)
                .and_then(|ty| kind.any_payload_type(from, ty))
                .ok_or_else(|| invalid("invalid Any operand"))?;
            let root = e.boxed_type_info_root(descriptor, payload)?;
            let info = self.symbol(root)?;
            let address = if matches!(kind, CastKind::BorrowAny(_)) {
                self.value(input)?
            } else {
                let size = e.any_payload_size(from)?;
                let slot = self.slot(
                    self.types.bytes(size.max(1))?,
                    align(e.any_payload_alignment(from)?)?,
                )?;
                if size != 0 {
                    self.snapshot_bytes(&slot, input, from)?;
                }
                Rc::new(slot)
            };
            return Ok(Rc::new(self.build_pair(
                self.types.ty(to)?,
                &info,
                &address,
            )?));
        }
        let value = self.value(input)?;
        let dest = self.types.ty(to)?;
        if e.integer_bits(from).is_some() && e.is_pointer_shaped(to) {
            let word = self.types.int((e.target.pointer_size() * 8) as u32)?;
            let resized = self.integer_cast(&value, word, e.is_signed_integer(from))?;
            return Ok(Rc::new(self.builder.build_cast(
                Cast::IntegerToPointer,
                resized.as_ref().unwrap_or(&value),
                dest,
                c"",
            )?));
        }
        if e.is_float(from) && !e.is_float(to) {
            return Ok(Rc::new(self.float_to_integer(
                instruction,
                from,
                to,
                kind,
                &value,
            )?));
        }
        let converted = if dest == value.ty() {
            Rc::clone(&value)
        } else {
            let op = match e.cast_op(from, to, kind)? {
                "trunc" => Cast::Trunc,
                "zext" => Cast::ZExt,
                "sext" => Cast::SExt,
                "fptrunc" => Cast::FloatTrunc,
                "fpext" => Cast::FloatExt,
                "uitofp" => Cast::UnsignedToFloat,
                "sitofp" => Cast::SignedToFloat,
                "ptrtoint" => Cast::PointerToInteger,
                "bitcast" => Cast::Bitcast,
                name => return Err(invalid(format!("direct cast {name}"))),
            };
            Rc::new(self.builder.build_cast(op, &value, dest, c"")?)
        };
        if matches!(kind, CastKind::Explicit | CastKind::AutoCoerce) {
            self.integer_cast_guard(instruction, from, to, &value, &converted)?;
        }
        Ok(converted)
    }

    fn value_from_storage(
        &mut self,
        result: ValueId,
        ty: TypeId,
        slot: Native<'m, 'ctx>,
    ) -> Result<Native<'m, 'ctx>, CodegenError> {
        if self.types.emitter.uses_aggregate_storage(ty)? {
            return Ok(slot);
        }
        let value = self.load(
            self.types.ty(ty)?,
            &slot,
            align(self.types.emitter.type_alignment(ty)?)?,
        )?;
        // A scalar bool has now been observed. A subsequent store or cast
        // must use that value rather than resurrect the unnormalized byte.
        if value.ty().integer_width() != Some(1) {
            self.raw_values.insert(result, slot);
        }
        Ok(Rc::new(value))
    }

    /// Reinterpretation, Any boxing and indirect variadic actuals all
    /// materialize in a distinct new slot. Keep padding and raw bool lanes.
    fn snapshot_bytes(
        &mut self,
        destination: &Value<'m, 'ctx>,
        id: ValueId,
        ty: TypeId,
    ) -> Result<(), CodegenError> {
        if let Some(source) = self.raw_values.get(&id).cloned() {
            self.copy_disjoint(destination, &source, self.types.emitter.layout_size(ty)?)
        } else {
            self.write_operand(destination, id, ty, CopyKind::Disjoint)
        }
    }

    // LLVM identifies phi operands by predecessor, not by successor slot.
    // Use the actual tail after guards and other intra-block splits. Only a
    // second edge to the same parameterized block needs its own predecessor.
    fn edge(
        &mut self,
        target: BlockId,
        arguments: &[ValueId],
        repeated: bool,
    ) -> Result<usize, CodegenError> {
        let mut destination = target.0 as usize;
        if arguments.is_empty() {
            return Ok(destination);
        }
        let predecessor = if repeated {
            let index = self.blocks.len();
            let edge = self
                .module
                .append_basic_block(self.native, &format!("bb{}_edge{index}", self.current))?;
            let mut builder = self.module.builder()?;
            builder.position_at_end(&edge)?;
            if let debug_events::DebugPolicy::Located(location) = self.debug_policy {
                builder.set_current_debug_location2(Some(location))?;
            }
            builder.build_br(&self.blocks[destination])?;
            self.blocks.push(edge);
            destination = index;
            builder.insertion_block()?
        } else {
            self.builder.insertion_block()?
        };
        self.incoming.push(Incoming {
            target,
            arguments: arguments.into(),
            predecessor,
        });
        Ok(destination)
    }

    fn terminate(
        &mut self,
        terminator: &Terminator,
        bypass: Option<evaluate::Bypass>,
    ) -> Result<(), CodegenError> {
        if let Some(plan) = &bypass {
            self.write_locals(&plan.writes)?;
        }
        match terminator {
            Terminator::Return { values } => self.emit_return(values)?,
            Terminator::Branch { target, arguments } => {
                let edge = self.edge(*target, arguments, false)?;
                self.builder.build_br(&self.blocks[edge])?;
            },
            Terminator::ConditionalBranch {
                condition,
                then_target,
                then_arguments,
                else_target,
                else_arguments,
            } => {
                let condition = if let Some(take_then) = bypass.and_then(|plan| plan.take_then) {
                    // Retain both edges and their original phi operands. Only
                    // this use of the condition changes, not its SSA binding.
                    Rc::new(self.module.const_int(
                        self.types.int(1)?,
                        u64::from(take_then),
                        false,
                    )?)
                } else {
                    self.value(*condition)?
                };
                let yes = self.edge(*then_target, then_arguments, false)?;
                let no = self.edge(*else_target, else_arguments, else_target == then_target)?;
                self.builder
                    .build_cond_br(&condition, &self.blocks[yes], &self.blocks[no])?;
            },
            Terminator::Switch {
                value,
                cases,
                default,
                default_arguments,
            } => {
                let value = self.value(*value)?;
                let fallback = self.edge(*default, default_arguments, false)?;
                let switch = self.builder.build_switch(
                    &value,
                    &self.blocks[fallback],
                    cases.len() as u32,
                )?;
                let mut seen = jai_base::HashSet::default();
                for case in cases {
                    let repeated = !case.arguments.is_empty()
                        && (case.target == *default || !seen.insert(case.target));
                    let destination = self.edge(case.target, &case.arguments, repeated)?;
                    let key = data_image::integer(self.module, value.ty(), case.value as u128)?;
                    switch.add_case(&key, &self.blocks[destination])?;
                }
            },
            Terminator::Trap { .. } => {
                self.call_intrinsic("llvm.trap", &[], &[])?;
                self.builder.build_unreachable()?;
            },
            Terminator::Unreachable => {
                self.builder.build_unreachable()?;
            },
            Terminator::HostEffect(effect)
                if let Some(output) = self
                    .types
                    .emitter
                    .output_effect(self.body.function(), effect) =>
            {
                self.emit_output(output)?
            },
            other => {
                return Err(CodegenError::UnsupportedTerminator(format!(
                    "direct LLVM: {other:?}"
                )));
            },
        }
        Ok(())
    }
}

fn asm<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    builder: &mut Builder<'m, 'ctx>,
    template: &str,
    constraints: &str,
) -> Result<(), CodegenError> {
    let signature = types
        .context
        .function_type(types.context.void_type()?, &[], false)?;
    let value = module.get_inline_asm(
        &signature,
        template.as_bytes(),
        constraints.as_bytes(),
        jai_llvm::InlineAsmOptions {
            side_effects: true,
            ..Default::default()
        },
    )?;
    builder.build_call2(&signature, &value, &[], c"")?;
    Ok(())
}

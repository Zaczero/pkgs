//! Marshal JIR values with the canonical native parameter and return plan.

use jai_abi::{
    AbiPiece, DirectTransport, Extension, TypedValue, ValueKind, VariadicBuffer,
    VariadicBufferEntryKind, VariadicTransport,
};
use jai_jir::ByteSource;
use jai_llvm::{Attribute, AttributeIndex};

use super::*;
use crate::abi_plan::{AbiParameterCarrier, LoweredAbiParameter, MemoryParameterPassing, Snapshot};

#[derive(Clone, Copy)]
pub(super) enum CopyKind {
    MayOverlap,
    Disjoint,
}

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    fn single_local_use(&mut self, value: ValueId) -> bool {
        self.single_use_local
            .get_or_insert_with(|| self.body.function().single_use_local_values())[value.0 as usize]
    }

    /// Delay reading the bytes only across a declaration with no runtime writes.
    /// A `---` declaration may poison its storage, even on a loop backedge.
    /// Keep emitting every instruction's debug events at its original site:
    /// these describe places and constants, not intermediate SSA results.
    pub(super) fn direct_store(&mut self, loaded: ValueId, following: &[jai_jir::InstId]) -> bool {
        let function = self.body.function();
        let mut next = following
            .iter()
            .map(|id| &function.instructions[id.0 as usize].kind);
        let store = match next.next() {
            Some(InstructionKind::AllocStack { place })
                if matches!(
                    function.places[place.0 as usize].initialization,
                    jai_jir::PlaceInitialization::Tracked
                        | jai_jir::PlaceInitialization::ContextCopy
                ) =>
            {
                next.next()
            },
            other => other,
        };
        matches!(store, Some(InstructionKind::Store { value, .. }) if *value == loaded)
            && self.single_local_use(loaded)
    }

    pub(super) fn parameters(&mut self, entry: &jai_jir::Block) -> Result<(), CodegenError> {
        let canonical = self.plan.canonical();
        let context = usize::from(canonical.context().is_some());
        let mut physical = 0;
        let native = self.native;
        let mut next = || {
            let arg = native.parameter(physical);
            physical += 1;
            arg
        };
        let function = self.body.function();
        let mut homes = BTreeMap::new();
        // The parameter prologue initializes fresh storage. A later assignment
        // to an existing local must not turn it into the incoming ABI slot.
        for [alloc, store] in entry.instructions.array_windows() {
            if let InstructionKind::AllocStack { place } =
                function.instructions[alloc.0 as usize].kind
                && let InstructionKind::Store { place: dest, value } =
                    function.instructions[store.0 as usize].kind
                && place == dest
                && function.places[place.0 as usize].initialization
                    == jai_jir::PlaceInitialization::Tracked
            {
                homes.entry(value).or_insert(place);
            }
        }
        for role in canonical.operands() {
            match role {
                Role::HiddenSret => {
                    // A C hidden result pointer carries the only logical result.
                    self.output_slots.push((0, next()?));
                },
                Role::Result(index) => {
                    self.output_slots.push((index, next()?));
                },
                Role::Context => {
                    self.bind(entry.parameters[0].value, Rc::new(next()?));
                },
                Role::VariadicBuffer => {
                    // The C variadic pseudo-parameter is not a JIR formal.
                    let _ = next()?;
                },
                Role::Parameter(index) => {
                    let param = &entry.parameters[index + context];
                    let typed = &canonical.parameters()[index];
                    let ty = self.types.ty(param.ty)?;
                    let value = match self.types.emitter.lower_abi_parameter(typed)? {
                        LoweredAbiParameter::Ignore => self.module.const_null(ty)?,
                        LoweredAbiParameter::BoolByte => {
                            self.builder.build_cast(Cast::Trunc, &next()?, ty, c"")?
                        },
                        LoweredAbiParameter::Memory {
                            passing,
                            copy_alignment,
                        } => {
                            let source = Rc::new(next()?);
                            let alias = passing == MemoryParameterPassing::Alias;
                            // Outgoing private copies may be over-aligned (16 bytes
                            // on Win64). Clang callers can supply only the record's
                            // layout alignment, including for a mutable parameter home.
                            let incoming_alignment =
                                if passing == MemoryParameterPassing::ExplicitCopy {
                                    copy_alignment.min(typed.value().layout().alignment().get())
                                } else {
                                    copy_alignment
                                };
                            // Jai descriptors alias by contract. For a private copy,
                            // writes to the home must not change later SSA reads.
                            if let Some(&home) = homes.get(&param.value)
                                && (alias
                                    || (u64::from(function.places[home.0 as usize].alignment)
                                        <= incoming_alignment
                                        && self.single_local_use(param.value)))
                            {
                                if alias {
                                    self.descriptor_aliases.insert(home);
                                }
                                self.places[home.0 as usize] = Some(Rc::clone(&source));
                            }
                            self.raw_values.insert(param.value, Rc::clone(&source));
                            let value = if self.types.emitter.uses_aggregate_storage(param.ty)? {
                                source
                            } else {
                                let alignment = if alias { 1 } else { align(incoming_alignment)? };
                                Rc::new(self.load(ty, &source, alignment)?)
                            };
                            self.bind(param.value, value);
                            continue;
                        },
                        LoweredAbiParameter::Direct(carriers) => {
                            if let [carrier] = carriers.as_slice()
                                && self.types.identity_scalar_parameter(typed, carrier)?
                            {
                                next()?
                            } else if let Some(snapshot) =
                                self.types
                                    .ssa_snapshot(canonical, typed.value(), ty, &carriers)?
                            {
                                self.assemble_snapshot(snapshot, |_, _| Ok(next()?))?
                            } else {
                                let slot = self.storage_slot(param.ty)?;
                                self.zero(&slot, self.types.emitter.layout_size(param.ty)?)?;
                                for carrier in &carriers {
                                    self.unpack_carrier(carrier, &slot, &next()?)?;
                                }
                                self.load(
                                    ty,
                                    &slot,
                                    align(self.types.emitter.type_alignment(param.ty)?)?,
                                )?
                            }
                        },
                    };
                    self.bind(param.value, Rc::new(value));
                },
            }
        }
        Ok(())
    }

    /// Reuse an aggregate's image only if its initializer is the sole write
    /// and no address escapes. Check every projection of the same allocation,
    /// including uses that precede the initializer in instruction order.
    pub(super) fn constant_homes(&mut self, folded: &evaluate::Plan) -> Result<(), CodegenError> {
        let function = self.body.function();
        let e = self.types.emitter;
        let mut candidates = BTreeMap::new();
        for instruction in &function.instructions {
            if let InstructionKind::Store { place, value } = instruction.kind
                && let Some(InstructionKind::Constant { constant }) =
                    crate::body::defining_instruction(function, value).map(|op| &op.kind)
                && let Some(data_image::Aggregate::Image(image)) = self.aggregates.get(constant)
            {
                let row = &function.places[place.0 as usize];
                if row.storage_root == place
                    && matches!(row.root, PlaceRoot::Stack)
                    && row.initialization == jai_jir::PlaceInitialization::Tracked
                    && e.uses_aggregate_storage(row.ty)?
                    && u64::from(row.alignment) <= e.type_alignment(row.ty)?
                {
                    candidates.insert(place, (instruction.id, image));
                }
            }
        }
        let root = |id: PlaceId| function.places[id.0 as usize].storage_root;
        for instruction in &function.instructions {
            if candidates.is_empty() {
                return Ok(());
            }
            match instruction.kind {
                InstructionKind::AllocStack { .. }
                | InstructionKind::ProjectIndex { .. }
                | InstructionKind::ProjectMember { .. }
                | InstructionKind::ArrayCount { .. } => {},
                // Jai passes a loaded resizable array by alias, not snapshot.
                InstructionKind::Load { place }
                    if !matches!(
                        e.types
                            .get(e.types.strip_distinct(function.places[place.0 as usize].ty)),
                        Some(Type::ResizableArray { .. })
                    ) => {},
                _ => instruction.kind.visit_places(|place| {
                    let root = root(place);
                    if candidates
                        .get(&root)
                        .is_some_and(|(init, _)| *init != instruction.id)
                    {
                        candidates.remove(&root);
                    }
                }),
            }
        }
        // A folded region can replay the initializer as a byte write.
        let mut exclude_writes = |writes: &[evaluate::LocalWrite]| {
            for write in writes {
                candidates.remove(&root(write.destination.place));
                if let evaluate::Stored::Pointer(at) = &write.value {
                    candidates.remove(&root(at.place));
                }
            }
        };
        for branch in folded.branches.values() {
            exclude_writes(&branch.writes);
        }
        for call in folded.calls.values() {
            if let evaluate::Effect::Writes(writes) = &call.effect {
                exclude_writes(writes);
            }
        }
        for (place, (_, image)) in candidates {
            self.places[place.0 as usize] = Some(Rc::clone(image));
        }
        Ok(())
    }

    pub(super) fn byte_transfer(
        &mut self,
        dest: ValueId,
        source: ByteSource<ValueId>,
        count: ValueId,
    ) -> Result<(), CodegenError> {
        let dest = self.value(dest)?;
        let input = self.value(source.operand())?;
        let count = self.value(count)?;
        let zero = self.module.const_null(count.ty())?;
        let positive = self
            .builder
            .build_icmp(Ip::SignedGreater, &count, &zero, c"")?;
        let first = self.module.append_basic_block(self.native, "bytes.start")?;
        let end = self.module.append_basic_block(self.native, "bytes.end")?;
        self.builder.build_cond_br(&positive, &first, &end)?;
        self.builder.position_at_end(&first)?;
        if self.types.emitter.bulk_memory {
            let no = self.module.const_null(self.types.int(1)?)?;
            let args = [&*dest, &*input, &*count, &no];
            let pointers = [dest.ty(), input.ty(), count.ty()];
            let fill = [dest.ty(), count.ty()];
            let (name, types): (_, &[_]) = match source {
                ByteSource::Copy(_) => ("llvm.memcpy", &pointers),
                ByteSource::Move(_) => ("llvm.memmove", &pointers),
                ByteSource::Fill(_) => ("llvm.memset", &fill),
            };
            self.call_intrinsic(name, types, &args)?;
        } else {
            // LLVM's .inline intrinsics require constant lengths.
            let one = self.module.const_int(count.ty(), 1, false)?;
            let last = self.binary(Bin::Sub, &count, &one)?;
            let transfer = match source {
                ByteSource::Copy(_) => ByteSource::Copy(&*input),
                ByteSource::Move(_) => ByteSource::Move(&*input),
                ByteSource::Fill(_) => ByteSource::Fill(&*input),
            };
            self.transfer_loop(&dest, transfer, self.types.int(8)?, &last)?;
        }
        self.builder.build_br(&end)?;
        self.builder.position_at_end(&end)?;
        Ok(())
    }

    /// General place assignment permits self-assignment and overlapping projections.
    pub(super) fn copy(
        &mut self,
        destination: &Value<'m, 'ctx>,
        source: &Value<'m, 'ctx>,
        size: u64,
    ) -> Result<(), CodegenError> {
        self.copy_bytes(destination, source, size, CopyKind::MayOverlap)
    }

    /// Copy into a distinct freshly allocated slot, or from immutable storage.
    pub(super) fn copy_disjoint(
        &mut self,
        destination: &Value<'m, 'ctx>,
        source: &Value<'m, 'ctx>,
        size: u64,
    ) -> Result<(), CodegenError> {
        self.copy_bytes(destination, source, size, CopyKind::Disjoint)
    }

    fn copy_bytes(
        &mut self,
        destination: &Value<'m, 'ctx>,
        source: &Value<'m, 'ctx>,
        size: u64,
        kind: CopyKind,
    ) -> Result<(), CodegenError> {
        if size == 0 {
            return Ok(());
        }
        // Even two disjoint memcpy.inline calls through a private snapshot
        // can fold into a single memmove libcall at -O2 (LLVM 22).
        if !self.types.emitter.bulk_memory {
            return self.inline_move(destination, source, size, kind);
        }
        let count = self.module.const_int(self.types.int(64)?, size, false)?;
        let no = self.module.const_int(self.types.int(1)?, 0, false)?;
        self.call_intrinsic(
            // With bulk memory available let the target choose a libcall.
            // memcpy.inline expands large AArch64 snapshots store by store.
            match kind {
                CopyKind::Disjoint => "llvm.memcpy",
                CopyKind::MayOverlap => "llvm.memmove",
            },
            &[destination.ty(), source.ty(), count.ty()],
            &[destination, source, &count, &no],
        )?;
        Ok(())
    }

    /// LLVM has no memmove.inline. Copy in address order away from unread
    /// bytes, without allocating a temporary as large as the source.
    fn inline_move(
        &mut self,
        destination: &Value<'m, 'ctx>,
        source: &Value<'m, 'ctx>,
        size: u64,
        kind: CopyKind,
    ) -> Result<(), CodegenError> {
        if size <= self.types.emitter.aggregate_storage_threshold() {
            let bits = self.types.int((size * 8) as u32)?;
            let snapshot = self.load(bits, source, 1)?;
            return self.store(&snapshot, destination, 1);
        }

        // Save a partial final word before either direction can overwrite it.
        let word = self.types.int(64)?;
        let words = size / 8;
        let tail = if !size.is_multiple_of(8) {
            let from = self.bytes_at(source, words * 8)?;
            Some(self.load(self.types.int((size % 8 * 8) as u32)?, &from, 1)?)
        } else {
            None
        };
        let last = self.module.const_int(word, words - 1, false)?;
        let transfer = match kind {
            CopyKind::Disjoint => ByteSource::Copy(source),
            CopyKind::MayOverlap => ByteSource::Move(source),
        };
        self.transfer_loop(destination, transfer, word, &last)?;
        if let Some(tail) = tail {
            let to = self.bytes_at(destination, words * 8)?;
            self.store(&tail, &to, 1)?;
        }
        Ok(())
    }

    // Inclusive, nonempty range. Share direction selection between fixed-size
    // aggregate moves and dynamic transfers without a freestanding libcall.
    fn transfer_loop(
        &mut self,
        destination: &Value<'m, 'ctx>,
        source: ByteSource<&Value<'m, 'ctx>>,
        element: LlType<'ctx>,
        last: &Value<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let input = source.operand();
        let first = self.module.const_null(last.ty())?;
        let one = self.module.const_int(last.ty(), 1, false)?;
        let (start, step) = if let ByteSource::Move(pointer) = source {
            let backwards =
                self.builder
                    .build_icmp(Ip::UnsignedGreater, destination, pointer, c"")?;
            let minus_one = self.module.const_int(last.ty(), u64::MAX, false)?;
            (
                self.builder.build_select(&backwards, last, &first, c"")?,
                self.builder
                    .build_select(&backwards, &minus_one, &one, c"")?,
            )
        } else {
            (first, one)
        };
        let before = self.builder.insertion_block()?;
        let body = self.module.append_basic_block(self.native, "move.body")?;
        let end = self.module.append_basic_block(self.native, "move.end")?;
        self.builder.build_br(&body)?;
        self.builder.position_at_end(&body)?;
        let index = self.builder.build_phi(last.ty(), c"")?;
        let to = self
            .builder
            .build_gep2(element, destination, &[&index], c"")?;
        if matches!(source, ByteSource::Fill(_)) {
            self.store(input, &to, 1)?;
        } else {
            let from = self.builder.build_gep2(element, input, &[&index], c"")?;
            let value = self.load(element, &from, 1)?;
            self.store(&value, &to, 1)?;
        }
        let next = self.binary(Bin::Add, &index, &step)?;
        index.add_incoming(&[(&start, &before), (&next, &body)])?;
        // Stepping below zero also leaves the unsigned range.
        let done = self
            .builder
            .build_icmp(Ip::UnsignedGreater, &next, last, c"")?;
        self.builder.build_cond_br(&done, &end, &body)?;
        self.builder.position_at_end(&end)?;
        Ok(())
    }

    pub(super) fn zero(&mut self, slot: &Value<'m, 'ctx>, size: u64) -> Result<(), CodegenError> {
        self.fill(slot, size, 0)
    }

    pub(super) fn poison_local(
        &mut self,
        slot: &Value<'m, 'ctx>,
        size: u64,
    ) -> Result<(), CodegenError> {
        const PATTERN: u8 = 0xAA;
        // At O0 AArch64 expands memset.inline to a straight-line store per
        // 16 bytes. Keep large fills compact even without a libc provider.
        if self.types.emitter.target.cpu() == jai_semantic_model::TargetCpu::Arm64 && size > 256 {
            let word = self.types.int(64)?;
            let pattern = self
                .module
                .const_int(word, u64::from_ne_bytes([PATTERN; 8]), false)?;
            let last = self.module.const_int(word, size / 8 - 1, false)?;
            self.transfer_loop(slot, ByteSource::Fill(&pattern), word, &last)?;
            if !size.is_multiple_of(8) {
                let tail = self.bytes_at(slot, size - size % 8)?;
                self.fill(&tail, size % 8, PATTERN)?;
            }
            return Ok(());
        }
        self.fill(slot, size, PATTERN)
    }

    fn fill(&mut self, slot: &Value<'m, 'ctx>, size: u64, pattern: u8) -> Result<(), CodegenError> {
        if size == 0 {
            return Ok(());
        }
        let count = self.module.const_int(self.types.int(64)?, size, false)?;
        let byte = self
            .module
            .const_int(self.types.int(8)?, pattern.into(), false)?;
        let no = self.module.const_int(self.types.int(1)?, 0, false)?;
        self.call_intrinsic("llvm.memset.inline", &[slot.ty(), count.ty()], &[
            slot, &byte, &count, &no,
        ])?;
        Ok(())
    }

    /// Materialize a complete value. Only a use requiring an actual LLVM
    /// operand (e.g. a phi input) needs the address of a sparse constant.
    pub(super) fn write_operand(
        &mut self,
        destination: &Value<'m, 'ctx>,
        id: ValueId,
        ty: TypeId,
        kind: CopyKind,
    ) -> Result<(), CodegenError> {
        match self.operand(id)? {
            Operand::Sparse(source) => {
                if self.types.emitter.layout_size(ty)? != source.size {
                    return Err(invalid("constant transfer changes size"));
                }
                self.zero(destination, source.size)?;
                for (offset, value) in &source.stores {
                    let address = self.bytes_at(destination, *offset)?;
                    self.store(value, &address, 1)?;
                }
                Ok(())
            },
            // The initializer already backs this read-only home.
            Operand::Native(value) if std::ptr::eq(destination, value.as_ref()) => Ok(()),
            Operand::Native(value) => self.copy_value(destination, ty, &value, kind),
        }
    }

    fn copy_value(
        &mut self,
        destination: &Value<'m, 'ctx>,
        ty: TypeId,
        value: &Value<'m, 'ctx>,
        kind: CopyKind,
    ) -> Result<(), CodegenError> {
        let size = self.types.emitter.layout_size(ty)?;
        if self.types.emitter.uses_aggregate_storage(ty)? {
            self.copy_bytes(destination, value, size, kind)
        } else if size == 0 {
            Ok(())
        } else {
            self.store(
                value,
                destination,
                align(self.types.emitter.type_alignment(ty)?)?,
            )
        }
    }

    pub(super) fn read_value(
        &mut self,
        slot: Value<'m, 'ctx>,
        ty: TypeId,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if self.types.emitter.uses_aggregate_storage(ty)? {
            Ok(slot)
        } else {
            self.load(
                self.types.ty(ty)?,
                &slot,
                align(self.types.emitter.type_alignment(ty)?)?,
            )
        }
    }

    fn pack_piece(
        &mut self,
        pointer: &Value<'m, 'ctx>,
        piece: &AbiPiece,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let ty = self.types.scalar(piece.carrier())?;
        let bits = ty.integer_width().map_or_else(
            || {
                self.types
                    .emitter
                    .abi_scalar_bits(piece.carrier())
                    .map(u32::from)
            },
            Ok,
        )?;
        if let [fragment] = piece.source_fragments()
            && fragment.carrier_offset().get() == 0
        {
            let source = self.bytes_at(pointer, fragment.source().offset().get())?;
            let source_bits = (fragment.source().size().get() * 8) as u32;
            // The one-byte storage of a singleton bool is normalized by
            // load, even without the scalar's extension attribute.
            if bits == source_bits || (bits == 1 && source_bits == 8) {
                return self.load(ty, &source, 1);
            }
            if matches!(piece.extension(), Extension::Sign | Extension::Zero) {
                let value = self.load(self.types.int(source_bits)?, &source, 1)?;
                let op = if piece.extension() == Extension::Sign {
                    Cast::SExt
                } else {
                    Cast::ZExt
                };
                return Ok(self.builder.build_cast(op, &value, ty, c"")?);
            }
        }
        let int = self.types.int(bits)?;
        let mut assembled = self.module.const_null(int)?;
        for fragment in piece.source_fragments() {
            let address = self.bytes_at(pointer, fragment.source().offset().get())?;
            let narrow = self
                .types
                .int((fragment.source().size().get() * 8) as u32)?;
            let raw = self.load(narrow, &address, 1)?;
            let wide = if narrow == int {
                raw
            } else {
                self.builder.build_cast(Cast::ZExt, &raw, int, c"")?
            };
            let offset = fragment.carrier_offset().get() * 8;
            let part = if offset == 0 {
                wide
            } else {
                let shift = self.module.const_int(int, offset, false)?;
                self.binary(Bin::Shl, &wide, &shift)?
            };
            assembled = self.binary(Bin::Or, &assembled, &part)?;
        }
        self.carrier_from_integer(assembled, ty)
    }

    fn carrier_from_integer(
        &mut self,
        value: Value<'m, 'ctx>,
        ty: LlType<'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if value.ty() == ty {
            return Ok(value);
        }
        let op = if ty.kind() == TypeKind::Pointer {
            Cast::IntegerToPointer
        } else {
            Cast::Bitcast
        };
        Ok(self.builder.build_cast(op, &value, ty, c"")?)
    }

    fn unpack_piece(
        &mut self,
        pointer: &Value<'m, 'ctx>,
        piece: &AbiPiece,
        value: &Value<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let bits = value.ty().integer_width().map_or_else(
            || {
                self.types
                    .emitter
                    .abi_scalar_bits(piece.carrier())
                    .map(u32::from)
            },
            Ok,
        )?;
        if let [fragment] = piece.source_fragments()
            && fragment.carrier_offset().get() == 0
            && (u64::from(bits) == fragment.source().size().get() * 8
                || (bits == 1 && fragment.source().size().get() == 1))
        {
            let address = self.bytes_at(pointer, fragment.source().offset().get())?;
            return self.store(value, &address, 1);
        }
        let int = self.types.int(bits)?;
        let raw;
        let value = if value.ty() == int {
            value
        } else {
            let op = if value.ty().kind() == TypeKind::Pointer {
                Cast::PointerToInteger
            } else {
                Cast::Bitcast
            };
            raw = self.builder.build_cast(op, value, int, c"")?;
            &raw
        };
        for fragment in piece.source_fragments() {
            let address = self.bytes_at(pointer, fragment.source().offset().get())?;
            let offset = fragment.carrier_offset().get() * 8;
            let shifted;
            let raw = if offset == 0 {
                value
            } else {
                let shift = self.module.const_int(int, offset, false)?;
                shifted = self.binary(Bin::LShr, value, &shift)?;
                &shifted
            };
            let narrow = self
                .types
                .int((fragment.source().size().get() * 8) as u32)?;
            let converted;
            let value = if narrow == int {
                raw
            } else {
                converted = self.builder.build_cast(
                    if bits < narrow.integer_width().unwrap() {
                        Cast::ZExt
                    } else {
                        Cast::Trunc
                    },
                    raw,
                    narrow,
                    c"",
                )?;
                &converted
            };
            self.store(value, &address, 1)?;
        }
        Ok(())
    }

    fn insert_lane(
        &mut self,
        aggregate: &Value<'m, 'ctx>,
        field: &Value<'m, 'ctx>,
        lane: u32,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if aggregate.ty().kind() == TypeKind::Vector {
            let index = self
                .module
                .const_int(self.types.int(32)?, u64::from(lane), false)?;
            Ok(self
                .builder
                .build_insert_element(aggregate, field, &index, c"")?)
        } else {
            Ok(self
                .builder
                .build_insert_value(aggregate, field, lane, c"")?)
        }
    }

    fn extract_lane(
        &mut self,
        aggregate: &Value<'m, 'ctx>,
        lane: u32,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if aggregate.ty().kind() == TypeKind::Vector {
            let index = self
                .module
                .const_int(self.types.int(32)?, u64::from(lane), false)?;
            Ok(self.builder.build_extract_element(aggregate, &index, c"")?)
        } else {
            Ok(self.builder.build_extract_value(aggregate, lane, c"")?)
        }
    }

    fn pack_carrier(
        &mut self,
        carrier: &AbiParameterCarrier<'_>,
        pointer: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        match carrier {
            AbiParameterCarrier::Scalar(piece) => self.pack_piece(pointer, piece),
            AbiParameterCarrier::Integer128 => {
                self.load(abi::carrier_type(self.types, carrier)?, pointer, 1)
            },
            AbiParameterCarrier::PaddedInteger128 { low, high } => {
                let ty = self.types.int(128)?;
                let low = self.pack_piece(pointer, low)?;
                let high = self.pack_piece(pointer, high)?;
                let low = self.builder.build_cast(Cast::ZExt, &low, ty, c"")?;
                let high = self.builder.build_cast(Cast::ZExt, &high, ty, c"")?;
                let shift = self.module.const_int(ty, 64, false)?;
                let high = self.binary(Bin::Shl, &high, &shift)?;
                self.binary(Bin::Or, &low, &high)
            },
            AbiParameterCarrier::Grouped { lanes, .. } => {
                let ty = abi::carrier_type(self.types, carrier)?;
                let mut packed = self.module.get_poison(ty)?;
                for &(lane, piece) in lanes {
                    let value = self.pack_piece(pointer, piece)?;
                    packed = self.insert_lane(&packed, &value, lane)?;
                }
                Ok(packed)
            },
        }
    }

    fn unpack_carrier(
        &mut self,
        carrier: &AbiParameterCarrier<'_>,
        pointer: &Value<'m, 'ctx>,
        value: &Value<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        match carrier {
            AbiParameterCarrier::Scalar(piece) => self.unpack_piece(pointer, piece, value),
            AbiParameterCarrier::Integer128 => self.store(value, pointer, 1),
            AbiParameterCarrier::PaddedInteger128 { low, high } => {
                let word = self.types.int(64)?;
                let lo = self.builder.build_cast(Cast::Trunc, value, word, c"")?;
                self.unpack_piece(pointer, low, &lo)?;
                let shift = self.module.const_int(value.ty(), 64, false)?;
                let hi = self.binary(Bin::LShr, value, &shift)?;
                let hi = self.builder.build_cast(Cast::Trunc, &hi, word, c"")?;
                self.unpack_piece(pointer, high, &hi)
            },
            AbiParameterCarrier::Grouped { lanes, .. } => {
                for &(lane, piece) in lanes {
                    let scalar = self.extract_lane(value, lane)?;
                    self.unpack_piece(pointer, piece, &scalar)?;
                }
                Ok(())
            },
        }
    }

    fn assemble_snapshot(
        &mut self,
        snapshot: Snapshot<'ctx>,
        mut lane: impl FnMut(&mut Self, u32) -> Result<Value<'m, 'ctx>, CodegenError>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let first = lane(self, 0)?;
        let (storage, field) = match snapshot {
            Snapshot::One(ty) => (ty, first),
            Snapshot::Pair(ty) => {
                let second = lane(self, 1)?;
                return self.build_pair(ty, &first, &second);
            },
            Snapshot::Vector { storage, vector } => {
                let second = lane(self, 1)?;
                let empty = self.module.get_poison(vector)?;
                let partial = self.insert_lane(&empty, &first, 0)?;
                (storage, self.insert_lane(&partial, &second, 1)?)
            },
        };
        let empty = self.module.get_poison(storage)?;
        self.insert_lane(&empty, &field, 0)
    }

    fn split_snapshot(
        &mut self,
        snapshot: Snapshot<'ctx>,
        value: &Value<'m, 'ctx>,
    ) -> Result<(Value<'m, 'ctx>, Option<Value<'m, 'ctx>>), CodegenError> {
        let vector;
        let pair = match snapshot {
            Snapshot::One(_) => return Ok((self.extract_lane(value, 0)?, None)),
            Snapshot::Pair(_) => value,
            Snapshot::Vector { .. } => {
                vector = self.extract_lane(value, 0)?;
                &vector
            },
        };
        Ok((
            self.extract_lane(pair, 0)?,
            Some(self.extract_lane(pair, 1)?),
        ))
    }

    fn unpack_return(
        &mut self,
        plan: &jai_abi::CanonicalAbiPlan,
        direct: &DirectTransport,
        payload: TypedValue,
        ty: TypeId,
        call: Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let actual = self.types.ty(ty)?;
        if call.ty() == actual {
            return Ok(call);
        }
        if direct.is_win64_i128_result() {
            return Ok(self.builder.build_cast(Cast::Bitcast, &call, actual, c"")?);
        }
        let carriers = self.types.emitter.lower_direct_abi_carriers(direct)?;
        let lane = |state: &mut Self, index| -> Result<_, CodegenError> {
            if carriers.len() == 1 {
                Ok(call.clone())
            } else {
                Ok(state.builder.build_extract_value(&call, index, c"")?)
            }
        };
        if let Some(snapshot) = self.types.ssa_snapshot(plan, payload, actual, &carriers)? {
            return self.assemble_snapshot(snapshot, lane);
        }
        let slot = self.storage_slot(ty)?;
        self.zero(&slot, self.types.emitter.layout_size(ty)?)?;
        for (index, carrier) in carriers.iter().enumerate() {
            let value = lane(self, index as u32)?;
            self.unpack_carrier(carrier, &slot, &value)?;
        }
        self.read_value(slot, ty)
    }

    fn pack_return(
        &mut self,
        direct: &DirectTransport,
        payload: TypedValue,
        ty: TypeId,
        value: &Value<'m, 'ctx>,
    ) -> Result<Option<Value<'m, 'ctx>>, CodegenError> {
        let result_ty = self.native.return_type();
        if result_ty == value.ty() {
            return Ok(None);
        }
        if direct.is_win64_i128_result() {
            return Ok(Some(self.builder.build_cast(
                Cast::Bitcast,
                value,
                result_ty,
                c"",
            )?));
        }
        let carriers = self.types.emitter.lower_direct_abi_carriers(direct)?;
        let plan = self.plan.canonical();
        if let Some(snapshot) = self
            .types
            .ssa_snapshot(plan, payload, value.ty(), &carriers)?
        {
            let (first, second) = self.split_snapshot(snapshot, value)?;
            return Ok(Some(match second {
                Some(second) => self.build_pair(result_ty, &first, &second)?,
                None => first,
            }));
        }
        let slot = self.storage_slot(ty)?;
        self.copy_value(&slot, ty, value, CopyKind::Disjoint)?;
        if let [carrier] = carriers.as_slice() {
            return self.pack_carrier(carrier, &slot).map(Some);
        }
        let mut result = self.module.get_poison(result_ty)?;
        for (index, carrier) in carriers.iter().enumerate() {
            let value = self.pack_carrier(carrier, &slot)?;
            result = self
                .builder
                .build_insert_value(&result, &value, index as u32, c"")?;
        }
        Ok(Some(result))
    }

    pub(super) fn emit_return(&mut self, values: &[ValueId]) -> Result<(), CodegenError> {
        match self.plan.canonical().return_transport() {
            ReturnTransport::Void => {
                self.builder.build_ret_void()?;
            },
            ReturnTransport::JaiScalarPair(_) => {
                let mut payloads = self
                    .plan
                    .canonical()
                    .result_payloads()
                    .map(|(i, _)| values[i]);
                let (Some(a), Some(b)) = (payloads.next(), payloads.next()) else {
                    return Err(invalid("expected two scalar return operands"));
                };
                let pair = self.build_pair(
                    self.native.return_type(),
                    &*self.value(a)?,
                    &*self.value(b)?,
                )?;
                self.builder.build_ret(&pair)?;
            },
            ReturnTransport::Direct(direct) => {
                let (index, payload) = self
                    .plan
                    .canonical()
                    .result_payloads()
                    .next()
                    .ok_or_else(|| invalid("missing direct result"))?;
                let id = values[index];
                let value = self.value(id)?;
                let packed = self.pack_return(direct, payload, self.lir_type(id), &value)?;
                self.builder.build_ret(packed.as_ref().unwrap_or(&value))?;
            },
            transport @ (ReturnTransport::Indirect(_) | ReturnTransport::JaiOutputSlots(_)) => {
                // Each Jai payload has its own private output slot. Use that
                // fact before lowering to a freestanding loop: LLVM cannot
                // recover a fixed stride from the address comparison.
                let kind = if matches!(transport, ReturnTransport::JaiOutputSlots(_)) {
                    CopyKind::Disjoint
                } else {
                    CopyKind::MayOverlap
                };
                for slot in 0..self.output_slots.len() {
                    // A `Value` is a plain LLVM handle; the copy releases the
                    // borrow of `self` that `write_operand` needs.
                    let (index, destination) = self.output_slots[slot].clone();
                    let &id = values
                        .get(index)
                        .ok_or_else(|| invalid("missing return operand for ABI destination"))?;
                    self.write_operand(&destination, id, self.lir_type(id), kind)?;
                }
                self.builder.build_ret_void()?;
            },
        }
        Ok(())
    }

    fn wasm_variadic_buffer(
        &mut self,
        buffer: &VariadicBuffer,
        arguments: &[ValueId],
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if arguments.len() != buffer.entries().len() {
            return Err(invalid(
                "wasm variadic actuals disagree with their buffer plan",
            ));
        }
        let layout = buffer.layout();
        if layout.size() == 0 {
            return Ok(self.module.const_null(self.types.ptr()?)?);
        }
        let storage = self.slot(
            self.types.bytes(layout.size())?,
            align(layout.alignment().get())?,
        )?;
        for (&argument, entry) in arguments.iter().zip(buffer.entries()) {
            let ty = self.lir_type(argument);
            if ty != entry.source_type() || ty != entry.promoted_type() {
                return Err(invalid(
                    "wasm variadic argument is not its planned promoted type",
                ));
            }
            let Some(range) = entry.representation() else {
                continue;
            };
            let destination = self.bytes_at(&storage, range.offset().get())?;
            let alignment = align(entry.alignment().get())?;
            match entry.kind() {
                VariadicBufferEntryKind::Ignored => {
                    return Err(invalid("ignored variadic entry has storage"));
                },
                VariadicBufferEntryKind::AggregatePointer {
                    pointee,
                    copy_alignment,
                    ..
                } => {
                    let copy = self.slot(self.types.ty(*pointee)?, align(copy_alignment.get())?)?;
                    self.snapshot_bytes(&copy, argument, *pointee)?;
                    self.store(&copy, &destination, alignment)?;
                },
                VariadicBufferEntryKind::Scalar { scalar, extension } => {
                    let value = self.value(argument)?;
                    if self.types.emitter.layout_size(ty)? == range.size().get() {
                        self.store(&value, &destination, alignment)?;
                    } else {
                        let carrier = self.types.scalar(*scalar)?;
                        let extended =
                            self.integer_cast(&value, carrier, *extension == Extension::Sign)?;
                        self.store(extended.as_ref().unwrap_or(&value), &destination, alignment)?;
                    }
                },
            }
        }
        Ok(storage)
    }

    pub(super) fn emit_call(
        &mut self,
        instruction: &Instruction,
        callee: &Callee,
        context: Option<ValueId>,
        arguments: &[ValueId],
        inlining: jai_base::Inlining,
    ) -> Result<(), CodegenError> {
        let func = self.body.function();
        let sig = &func.signatures[&match callee {
            Callee::Direct { signature, .. } | Callee::Indirect { signature, .. } => *signature,
        }];
        if let Callee::Direct { symbol, .. } = callee
            && symbol.starts_with("llvm.")
        {
            if sig.has_context() || sig.variadic {
                return Err(invalid(format!(
                    "intrinsic {symbol} cannot accept a context or variadic arguments"
                )));
            }
            let signature = self.types.intrinsic_type(sig)?;
            // Intrinsics use their semantic operands (including immarg and tuple results), not the C ABI carriers.
            let args = arguments
                .iter()
                .map(|&id| self.value(id))
                .collect::<Result<Vec<_>, _>>()?;
            let args = args.iter().map(Rc::as_ref).collect::<Vec<_>>();
            let name = if let Some(intrinsic) =
                crate::wasm_intrinsics::WasmMemoryIntrinsic::from_symbol(symbol)
            {
                self.types
                    .validate_wasm_memory_intrinsic_signature(intrinsic, sig)?;
                let mut id = arguments[0];
                if let Some(jai_jir::Instruction {
                    kind:
                        InstructionKind::Cast {
                            kind: CastKind::LiteralFit,
                            value,
                            ..
                        },
                    ..
                }) = crate::body::defining_instruction(func, id)
                {
                    id = *value;
                }
                if !matches!(
                    self.types.emitter.defining_constant(func, id),
                    Some(ConstantValue::Integer(_))
                ) {
                    return Err(CodegenError::UnsupportedInstruction(format!(
                        "`{symbol}` memory index must be an integer constant"
                    )));
                }
                symbol.clone()
            } else {
                self.types.canonical_intrinsic(symbol, &signature)?
            };
            let pointer = match self.symbols.get(&name) {
                Some(value) => Rc::clone(value),
                None => {
                    let value = Rc::new(
                        self.module
                            .get_or_add_function(&name, &signature)?
                            .as_value()?,
                    );
                    self.symbols.insert(name, Rc::clone(&value));
                    value
                },
            };
            let call = self.call_with_location(&signature, &pointer, &args)?;
            if let [id] = instruction.results.as_slice() {
                self.bind(*id, Rc::new(call));
            } else {
                for (index, id) in instruction.results.iter().enumerate() {
                    let field = self.builder.build_extract_value(&call, index as u32, c"")?;
                    self.bind(*id, Rc::new(field));
                }
            }
            return Ok(());
        }
        let pointer = match callee {
            Callee::Direct { symbol, .. } => self.symbol(symbol)?,
            Callee::Indirect { value, .. } => self.value(*value)?,
        };
        let argument_types = arguments
            .iter()
            .map(|&id| self.lir_type(id))
            .collect::<Vec<_>>();
        let plan = self.types.emitter.abi_call_plan(
            self.body,
            instruction.id,
            callee,
            sig,
            &argument_types,
        )?;
        let mut lowered = abi::LoweredSignature::lower(self.types, sig, &plan, abi::Site::Call)?;
        let canonical = plan.canonical();
        if arguments.len() < sig.parameters.len() {
            return Err(invalid("call argument count disagrees with ABI signature"));
        }
        let mut args = Vec::<Native<'m, 'ctx>>::new();
        // Destinations are contiguous in canonical operand order. Record their
        // actual range: a source parameter can consume zero or several carriers.
        let mut outputs = 0..0;
        for role in canonical.operands() {
            match role {
                Role::HiddenSret | Role::Result(_) => {
                    let index = if let Role::Result(index) = role {
                        index
                    } else {
                        0
                    };
                    if outputs.is_empty() {
                        outputs.start = args.len();
                    } else {
                        debug_assert_eq!(outputs.end, args.len());
                    }
                    args.push(Rc::new(self.storage_slot(sig.returns[index])?));
                    outputs.end = args.len();
                },
                Role::Context => {
                    args.push(self.value(context.ok_or_else(|| invalid("missing call context"))?)?)
                },
                Role::VariadicBuffer => {
                    let VariadicTransport::WasmBuffer(buffer) = canonical.variadic() else {
                        return Err(invalid("missing wasm variadic buffer plan"));
                    };
                    args.push(Rc::new(self.wasm_variadic_buffer(
                        buffer,
                        &arguments[sig.parameters.len()..],
                    )?));
                },
                Role::Parameter(index) => {
                    let param = &canonical.parameters()[index];
                    let ty = param.value().ty();
                    let actual = *arguments
                        .get(index)
                        .ok_or_else(|| invalid("call argument missing from ABI plan"))?;
                    if index >= sig.parameters.len() {
                        let VariadicTransport::NativeTail(tail) = canonical.variadic() else {
                            return Err(invalid("unexpected native variadic operand"));
                        };
                        let promotion = tail
                            .promotions()
                            .get(index - sig.parameters.len())
                            .ok_or_else(|| invalid("missing native variadic promotion"))?;
                        if promotion.source_type() != self.lir_type(actual)
                            || promotion.promoted_type() != ty
                            || self.lir_type(actual) != ty
                        {
                            return Err(invalid(format!(
                                "C variadic argument {index} is not promoted: {:?} requires {ty:?}",
                                self.lir_type(actual)
                            )));
                        }
                    }
                    match self.types.emitter.lower_abi_parameter(param)? {
                        LoweredAbiParameter::Ignore => {},
                        LoweredAbiParameter::BoolByte => {
                            args.push(Rc::new(self.builder.build_cast(
                                Cast::ZExt,
                                &*self.value(actual)?,
                                self.types.int(8)?,
                                c"",
                            )?))
                        },
                        LoweredAbiParameter::Memory {
                            passing,
                            copy_alignment,
                            ..
                        } => {
                            let load = match crate::body::defining_instruction(func, actual) {
                                Some(Instruction {
                                    kind: InstructionKind::Load { place },
                                    ..
                                }) => Some(*place),
                                _ => None,
                            };
                            if passing == MemoryParameterPassing::Alias {
                                if let Some(place) = load {
                                    args.push(self.place(place)?);
                                    continue;
                                }
                                let value = self.value(actual)?;
                                if value.ty().kind() == jai_llvm::TypeKind::Pointer {
                                    args.push(value);
                                    continue;
                                }
                            }
                            // Only nonempty aggregate loads have a snapshot. Empty
                            // loads produce an SSA placeholder without reading storage;
                            // an indirect ABI parameter still needs its own slot.
                            if load.is_some()
                                && param.value().layout().size() != 0
                                && self.types.emitter.is_aggregate_payload(ty)
                            {
                                let snapshot = if let Some(raw) = self.raw_values.get(&actual) {
                                    Rc::clone(raw)
                                } else {
                                    self.value(actual)?
                                };
                                if self.types.emitter.type_alignment(ty)? >= copy_alignment
                                    && (passing == MemoryParameterPassing::ByVal
                                        || self.single_local_use(actual))
                                {
                                    args.push(snapshot);
                                } else {
                                    let slot =
                                        self.slot(self.types.ty(ty)?, align(copy_alignment)?)?;
                                    self.copy_disjoint(
                                        &slot,
                                        &snapshot,
                                        self.types.emitter.layout_size(ty)?,
                                    )?;
                                    args.push(Rc::new(slot));
                                }
                            } else {
                                let slot = self.slot(self.types.ty(ty)?, align(copy_alignment)?)?;
                                self.write_operand(&slot, actual, ty, CopyKind::Disjoint)?;
                                args.push(Rc::new(slot));
                            }
                        },
                        LoweredAbiParameter::Direct(carriers) => {
                            let value = self.value(actual)?;
                            if let [carrier] = carriers.as_slice()
                                && self.types.identity_scalar_parameter(param, carrier)?
                            {
                                args.push(value);
                            } else if let Some(snapshot) = self.types.ssa_snapshot(
                                canonical,
                                param.value(),
                                value.ty(),
                                &carriers,
                            )? {
                                let (first, second) = self.split_snapshot(snapshot, &value)?;
                                args.push(Rc::new(first));
                                if let Some(second) = second {
                                    args.push(Rc::new(second));
                                }
                            } else {
                                let slot = self.storage_slot(ty)?;
                                self.copy_value(&slot, ty, &value, CopyKind::Disjoint)?;
                                for carrier in &carriers {
                                    args.push(Rc::new(self.pack_carrier(carrier, &slot)?));
                                }
                            }
                        },
                    }
                },
            }
        }
        // Runtime_Support and an authored import can spell the same Wasm i32
        // flag as bool or s32. LLVM requires the exact declaration type even
        // when both lower to i32, or it emits a trapping bitcast stub.
        let adapted;
        let signature = if let Some(target) = self.wasm_output_flag
            && matches!(callee, Callee::Direct { symbol, .. } if symbol == WASM_WRITE_STRING)
            && let [count, data, flag] = args.as_mut_slice()
            && sig.returns.is_empty()
            && !sig.variadic
            && matches!(
                (flag.ty().integer_width(), target.integer_width()),
                (Some(1), Some(32)) | (Some(32), Some(1))
            ) {
            *flag = Rc::new(if target.integer_width() == Some(1) {
                let zero = self.module.const_null(flag.ty())?;
                self.builder.build_icmp(Ip::NotEqual, flag, &zero, c"")?
            } else {
                self.builder.build_cast(Cast::ZExt, flag, target, c"")?
            });
            lowered.adapt_wasm_output_flag(target);
            adapted = self.types.context.function_type(
                self.types.context.void_type()?,
                &[count.ty(), data.ty(), target],
                false,
            )?;
            &adapted
        } else {
            &lowered.ty
        };
        let references = args.iter().map(Rc::as_ref).collect::<Vec<_>>();
        let call = self.call_with_location(signature, &pointer, &references)?;
        lowered.apply_to_call(&call)?;
        match inlining {
            jai_base::Inlining::Automatic => {},
            jai_base::Inlining::Always => {
                if self
                    .naked
                    .may_force_inline(self.types.emitter, func, callee)?
                {
                    call.add_call_site_attribute(AttributeIndex::Function, Attribute::AlwaysInline)?
                }
            },
            jai_base::Inlining::Never => {
                call.add_call_site_attribute(AttributeIndex::Function, Attribute::NoInline)?
            },
        }
        // The verifier requires one JIR result per logical return. Markers
        // consume neither an LLVM pair field nor an output destination.
        let mut field = 0;
        let mut outputs = args[outputs].iter();
        for (&id, &payload) in instruction.results.iter().zip(canonical.returns()) {
            let ty = self.lir_type(id);
            let result = match (canonical.return_transport(), payload.kind()) {
                (ReturnTransport::Void, _) | (_, ValueKind::Marker) => {
                    self.module.const_null(self.types.ty(ty)?)?
                },
                (ReturnTransport::JaiScalarPair(_), _) => {
                    let value = self.builder.build_extract_value(&call, field, c"")?;
                    field += 1;
                    value
                },
                (ReturnTransport::Direct(direct), _) => {
                    self.unpack_return(canonical, direct, payload, ty, call.clone())?
                },
                (ReturnTransport::Indirect(_) | ReturnTransport::JaiOutputSlots(_), _) => {
                    let slot = outputs
                        .next()
                        .ok_or_else(|| invalid("missing ABI result destination"))?;
                    self.read_value((**slot).clone(), ty)?
                },
            };
            self.bind(id, Rc::new(result));
        }
        Ok(())
    }
}

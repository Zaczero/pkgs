//! Places, descriptors, and the typed context-pointer transport.

use super::*;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum StackOwner {
    Pack(ValueId),
    Scope(jai_jir::StorageScopeId),
}

#[derive(Default)]
enum StackBase<'m, 'ctx> {
    #[default]
    PacksOnly,
    Single(jai_jir::StorageScopeId, Value<'m, 'ctx>),
    Chain(Value<'m, 'ctx>),
}

/// A physical chain protects live extents during crossed releases. Scope
/// links follow ownership order instead: a transferred pack can be older
/// than even a retired member, so a reusable active flag could revive it.
#[derive(Default)]
pub(super) struct ScopedStack<'m, 'ctx> {
    base: StackBase<'m, 'ctx>,
    scopes: BTreeMap<jai_jir::StorageScopeId, ScopeList<'m, 'ctx>>,
}

#[derive(Clone)]
struct ScopeList<'m, 'ctx> {
    head: Value<'m, 'ctx>,
    // Only a group that can be promoted needs a tail slot. It points
    // to the last OWNER_LINK, or to the head slot when empty.
    tail: Option<Value<'m, 'ctx>>,
}

// Previous physical head, saved SP, ownership link. Null means retired;
// a pack links to itself and a scope list ends at its own head slot.
const SAVED_SP: u64 = 8;
const OWNER_LINK: u64 = 16;
const HEADER_BYTES: u64 = 24;

/// Keep binary initializers distinct from counted output, including in
/// source-linked listings where only the latter has a text preview.
pub(super) enum StaticBytes<'a> {
    Output(&'a [u8]),
    Initializer(&'a [u8]),
    Result(&'a [u8], TypeId),
}

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    pub(super) fn static_bytes(
        &mut self,
        data: StaticBytes<'_>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let (name, bytes, alignment) = match data {
            StaticBytes::Output(bytes) => ("__jai_static_bytes", bytes, 1),
            StaticBytes::Initializer(bytes) => ("__jai_aggregate_constant_local", bytes, 1),
            StaticBytes::Result(bytes, ty) => (
                "__jai_aggregate_constant_local",
                bytes,
                align(self.types.emitter.type_alignment(ty)?)?,
            ),
        };
        let count_ty = self.types.int(64)?;
        let value = self.module.const_string_in_context2(bytes, false)?;
        let global = self.module.add_global(value.ty(), name)?;
        global.set_initializer(&value)?;
        global.set_global_constant(true)?;
        global.as_value().set_alignment(alignment)?;
        global.as_value().set_linkage(Linkage::Private)?;
        global
            .as_value()
            .set_unnamed_addr(jai_llvm::UnnamedAddress::Global)?;
        let zero = self.module.const_null(count_ty)?;
        let data = self
            .module
            .const_gep2(self.types.int(8)?, global.as_value(), &[&zero])?;
        Ok(data)
    }

    fn collection_ty(&self, place: PlaceId) -> TypeId {
        self.types
            .emitter
            .types
            .strip_distinct(self.body.function().places[place.0 as usize].ty)
    }
    fn address_int(&self) -> Result<LlType<'ctx>, CodegenError> {
        self.types
            .int((self.types.emitter.target.int_size() * 8) as u32)
    }

    // LLVM sign-extends narrow GEP indices. Apply Jai signedness at the
    // address width first, before scaling or negating a displacement.
    fn address_operand(&mut self, id: ValueId) -> Result<Value<'m, 'ctx>, CodegenError> {
        let value = self.value(id)?;
        let signed = self.types.emitter.is_signed_integer(self.lir_type(id));
        Ok(self
            .integer_cast(&value, self.address_int()?, signed)?
            .unwrap_or_else(|| (*value).clone()))
    }

    fn descriptor_member(
        &mut self,
        place: PlaceId,
        field: &str,
        ty: LlType<'ctx>,
        alignment: u64,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let base = self.place(place)?;
        let offset = self
            .types
            .emitter
            .member_offset(self.collection_ty(place), field)?;
        let address = self.bytes_at(&base, offset)?;
        let row = &self.body.function().places[place.0 as usize];
        let alignment = align(alignment)?.min(self.place_alignment(row));
        self.load(ty, &address, alignment)
    }

    pub(super) fn array_count(&mut self, place: PlaceId) -> Result<Value<'m, 'ctx>, CodegenError> {
        let ty = self.address_int()?;
        if let Some(Type::FixedArray { length, .. }) =
            self.types.emitter.types.get(self.collection_ty(place))
        {
            return Ok(self.module.const_int(ty, *length, false)?);
        }
        self.descriptor_member(place, "count", ty, self.types.emitter.target.int_size())
    }

    pub(super) fn array_data(
        &mut self,
        place: PlaceId,
        empty_is_null: bool,
    ) -> Result<Native<'m, 'ctx>, CodegenError> {
        let emitter = self.types.emitter;
        match emitter.types.get(self.collection_ty(place)) {
            Some(Type::FixedArray { length: 0, .. }) if empty_is_null => {
                Ok(Rc::new(self.module.const_null(self.types.ptr()?)?))
            },
            Some(Type::FixedArray { .. }) => self.place(place),
            _ => Ok(Rc::new(self.descriptor_member(
                place,
                "data",
                self.types.ptr()?,
                emitter.target.pointer_align(),
            )?)),
        }
    }

    fn element(&self, id: TypeId) -> Result<LlType<'ctx>, CodegenError> {
        match self.types.emitter.types.get(id) {
            Some(
                Type::FixedArray { element, .. }
                | Type::ArrayView { element }
                | Type::ResizableArray { element },
            ) => self.types.storage(*element),
            Some(Type::Primitive(PrimitiveType::String)) => self.types.int(8),
            _ => Err(unsupported_type(id, "not an array-like place")),
        }
    }

    pub(super) fn descriptor(
        &mut self,
        ty: TypeId,
        count: &Value<'m, 'ctx>,
        data: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        self.build_pair(self.types.ty(ty)?, count, data)
    }

    pub(super) fn build_pair(
        &mut self,
        ty: LlType<'ctx>,
        first: &Value<'m, 'ctx>,
        second: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let initial = self.module.get_poison(ty)?;
        let partial = self.builder.build_insert_value(&initial, first, 0, c"")?;
        Ok(self.builder.build_insert_value(&partial, second, 1, c"")?)
    }

    pub(super) fn project_index(
        &mut self,
        instruction: &Instruction,
        result: PlaceId,
        base: PlaceId,
        index: ValueId,
        checked: bool,
    ) -> Result<(), CodegenError> {
        let original = self.value(index)?;
        let e = self.types.emitter;
        let signed = e.is_signed_integer(self.lir_type(index));
        let offset = self.integer_cast(&original, self.address_int()?, signed)?;
        let offset = offset.as_ref().unwrap_or(&original);
        let ty = self.collection_ty(base);
        let element = self.element(ty)?;
        // A byte indexes all 256 entries of a lookup table. Only fixed arrays
        // prove a lower bound on length; a view may be empty (or malformed).
        let width = original.ty().integer_width().unwrap_or(0);
        let fits = !signed
            && (1..64).contains(&width)
            && matches!(e.types.get(ty), Some(Type::FixedArray { length, .. }) if *length >= 1u64 << width);
        if checked && e.array_bounds_check && !fits {
            let length = self.array_count(base)?;
            let full = width > 64;
            let compared = if full { &*original } else { offset };
            let valid = if let Some(Type::FixedArray { length: size, .. }) = e.types.get(ty) {
                // Unsigned comparison rejects negative indices too. Cap the
                // limit for signed word indices even for huge zero-size arrays.
                let limit = if signed && !full {
                    (*size).min(1 << 63)
                } else {
                    *size
                };
                let bound = self.module.const_int(compared.ty(), limit, false)?;
                self.builder
                    .build_icmp(Ip::UnsignedLess, compared, &bound, c"")?
            } else if (!signed && width < 64)
                || compared
                    .constant_u64_bits()?
                    .is_some_and(|i| i <= i64::MAX as u64)
            {
                // A nonnegative index fits in a signed word. A single signed
                // comparison also rejects malformed negative descriptor counts.
                self.builder
                    .build_icmp(Ip::SignedLess, offset, &length, c"")?
            } else {
                // Negative descriptor counts admit no index. Clamp the
                // comparison bound only; reports preserve the original count.
                let zero = self.module.const_null(length.ty())?;
                let bound = self.call_intrinsic("llvm.smax", &[length.ty()], &[&length, &zero])?;
                let converted = self.integer_cast(&bound, compared.ty(), false)?;
                self.builder.build_icmp(
                    Ip::UnsignedLess,
                    compared,
                    converted.as_ref().unwrap_or(&bound),
                    c"",
                )?
            };
            self.guard(&valid, true, |state| {
                // The address offset has only the low word. Recover the rest
                // on the failure edge, and only for runtimes that accept it.
                let wide_hook = CheckHook::ArrayBoundsWide;
                if (full || (width == 64 && !signed)) && e.check_hooks.contains(wide_hook) {
                    let high = if full {
                        let shift = state.module.const_int(original.ty(), 64, false)?;
                        let shifted = state.binary(Bin::LShr, &original, &shift)?;
                        state
                            .builder
                            .build_cast(Cast::Trunc, &shifted, offset.ty(), c"")?
                    } else {
                        state.module.const_null(offset.ty())?
                    };
                    let sign =
                        state
                            .module
                            .const_int(state.types.int(8)?, u64::from(signed), false)?;
                    return state
                        .check_report(instruction, wide_hook, &[offset, &high, &sign, &length]);
                }
                state.check_report(instruction, CheckHook::ArrayBounds, &[offset, &length])
            })?;
        }
        let pointer = self.array_data(base, false)?;
        // A checked index and a complete compiler-owned allocation prove the
        // GEP stays in the same object. A borrowed pointer or view does not.
        let owner = &self.body.function().places[base.0 as usize];
        let value = if checked
            && e.array_bounds_check
            && matches!(e.types.get(ty), Some(Type::FixedArray { .. }))
            && owner.projections.is_empty()
            && matches!(
                owner.root,
                PlaceRoot::Stack | PlaceRoot::Global { .. } | PlaceRoot::DataImage { .. }
            ) {
            self.builder
                .build_inbounds_gep2(element, &pointer, &[offset], c"")?
        } else {
            self.builder.build_gep2(element, &pointer, &[offset], c"")?
        };
        self.places[result.0 as usize] = Some(Rc::new(value));
        Ok(())
    }

    pub(super) fn slice(
        &mut self,
        instruction: &Instruction,
        place: PlaceId,
        offset: ValueId,
        count: ValueId,
        to: TypeId,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let offset = &self.address_operand(offset)?;
        let count = &self.address_operand(count)?;
        let maximum = self.array_count(place)?;
        let inside = self
            .builder
            .build_icmp(Ip::UnsignedLessEqual, offset, &maximum, c"")?;
        let remaining = self.binary(Bin::Sub, &maximum, offset)?;
        let short_enough =
            self.builder
                .build_icmp(Ip::UnsignedLessEqual, count, &remaining, c"")?;
        let valid = self.binary(Bin::And, &inside, &short_enough)?;
        self.guard(&valid, true, |state| {
            state.check_report(instruction, CheckHook::SliceBounds, &[
                offset, count, &maximum,
            ])
        })?;
        let source = self.array_data(place, false)?;
        let element = self.element(self.collection_ty(place))?;
        let data = self.builder.build_gep2(element, &source, &[offset], c"")?;
        self.descriptor(to, count, &data)
    }

    pub(super) fn start_scoped_stack(
        &mut self,
        scopes: BTreeSet<jai_jir::StorageScopeId>,
        promoted: BTreeSet<jai_jir::StorageScopeId>,
        packs: bool,
    ) -> Result<(), CodegenError> {
        let ptr = self.types.ptr()?;
        if !packs && scopes.len() == 1 {
            // Fixed slots are always inserted before this mark. Only this
            // scope can move SP, even on paths with zero or many acquisitions.
            let entry = self.call_intrinsic("llvm.stacksave", &[ptr], &[])?;
            self.scoped_stack.base = StackBase::Single(*scopes.first().unwrap(), entry);
            return Ok(());
        }
        for scope in scopes {
            let slot = self.slot(ptr, 8)?;
            self.store(&slot, &slot, 8)?;
            let tail = if promoted.contains(&scope) {
                let tail = self.slot(ptr, 8)?;
                self.store(&slot, &tail, 8)?;
                Some(tail)
            } else {
                None
            };
            self.scoped_stack
                .scopes
                .insert(scope, ScopeList { head: slot, tail });
        }
        let head = self.slot(ptr, 8)?;
        self.store(&self.module.const_null(ptr)?, &head, 8)?;
        self.scoped_stack.base = StackBase::Chain(head);
        Ok(())
    }

    fn link_scope(
        &mut self,
        scope: jai_jir::StorageScopeId,
        base: &Value<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let field = self.bytes_at(base, OWNER_LINK)?;
        self.link_scope_list(scope, base, &field)
    }

    /// Join a nonempty list (possibly a singleton) without touching the
    /// physical chain. Never link to another group's reusable sentinel.
    fn link_scope_list(
        &mut self,
        scope: jai_jir::StorageScopeId,
        first: &Value<'m, 'ctx>,
        last_link: &Value<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let ScopeList { head, tail } = self.scoped_stack.scopes[&scope].clone();
        if let Some(tail) = tail {
            // Append at the link that currently contains our sentinel.
            let end = self.load(self.types.ptr()?, &tail, 8)?;
            self.store(&head, last_link, 8)?;
            self.store(first, &end, 8)?;
            self.store(last_link, &tail, 8)
        } else {
            // Ordinary groups keep the single-slot prepend path.
            let previous = self.load(self.types.ptr()?, &head, 8)?;
            self.store(&previous, last_link, 8)?;
            self.store(first, &head, 8)
        }
    }

    pub(super) fn promote_scope(
        &mut self,
        from: jai_jir::StorageScopeId,
        to: jai_jir::StorageScopeId,
    ) -> Result<(), CodegenError> {
        let ScopeList { head, tail } = self.scoped_stack.scopes[&from].clone();
        let tail = tail.expect("promotion source has a tail slot");
        let splice = self
            .module
            .append_basic_block(self.native, "scope.splice")?;
        let done = self
            .module
            .append_basic_block(self.native, "scope.promoted")?;
        let ptr = self.types.ptr()?;
        let first = self.load(ptr, &head, 8)?;
        let empty = self.builder.build_icmp(Ip::Equal, &first, &head, c"")?;
        self.builder.build_cond_br(&empty, &done, &splice)?;
        self.builder.position_at_end(&splice)?;
        let last_link = self.load(ptr, &tail, 8)?;
        self.link_scope_list(to, &first, &last_link)?;
        self.store(&head, &head, 8)?;
        self.store(&head, &tail, 8)?;
        self.builder.build_br(&done)?;
        self.builder.position_at_end(&done)?;
        Ok(())
    }

    fn pack_mark(&self, pointer: ValueId) -> Result<Value<'m, 'ctx>, CodegenError> {
        self.stack_marks
            .get(&pointer)
            .cloned()
            .ok_or(CodegenError::MissingValue(pointer))
    }

    pub(super) fn retain_temporary(
        &mut self,
        pointer: ValueId,
        scope: jai_jir::StorageScopeId,
    ) -> Result<(), CodegenError> {
        let base = self.pack_mark(pointer)?;
        self.link_scope(scope, &base)
    }

    fn retire_scope(&mut self, slot: Value<'m, 'ctx>) -> Result<(), CodegenError> {
        let ptr = self.types.ptr()?;
        let check = self.module.append_basic_block(self.native, "scope.check")?;
        let unlink = self
            .module
            .append_basic_block(self.native, "scope.unlink")?;
        let done = self.module.append_basic_block(self.native, "scope.done")?;
        self.builder.build_br(&check)?;
        self.builder.position_at_end(&check)?;
        let current = self.load(ptr, &slot, 8)?;
        let empty = self.builder.build_icmp(Ip::Equal, &current, &slot, c"")?;
        self.builder.build_cond_br(&empty, &done, &unlink)?;
        self.builder.position_at_end(&unlink)?;
        let field = self.bytes_at(&current, OWNER_LINK)?;
        let previous = self.load(ptr, &field, 8)?;
        self.store(&previous, &slot, 8)?;
        self.store(&self.module.const_null(ptr)?, &field, 8)?;
        self.builder.build_br(&check)?;
        self.builder.position_at_end(&done)?;
        Ok(())
    }

    pub(super) fn release_stack(&mut self, owner: StackOwner) -> Result<(), CodegenError> {
        let ptr = self.types.ptr()?;
        let head = match (&self.scoped_stack.base, owner) {
            (StackBase::Chain(head), _) => head.clone(),
            (StackBase::Single(scope, entry), StackOwner::Scope(id)) if *scope == id => {
                let mark = entry.clone();
                self.call_intrinsic("llvm.stackrestore", &[ptr], &[&mark])?;
                return Ok(());
            },
            (StackBase::PacksOnly, StackOwner::Pack(pointer)) => {
                let mark = self.pack_mark(pointer)?;
                self.call_intrinsic("llvm.stackrestore", &[ptr], &[&mark])?;
                return Ok(());
            },
            // Releases without a corresponding acquisition own no storage.
            _ => return Ok(()),
        };
        match owner {
            StackOwner::Pack(pointer) => {
                let base = self.pack_mark(pointer)?;
                let field = self.bytes_at(&base, OWNER_LINK)?;
                self.store(&self.module.const_null(ptr)?, &field, 8)?;
            },
            StackOwner::Scope(scope) => {
                let Some(ScopeList { head, tail }) = self.scoped_stack.scopes.get(&scope).cloned()
                else {
                    return Ok(());
                };
                if let Some(tail) = tail {
                    self.store(&head, &tail, 8)?;
                }
                self.retire_scope(head)?;
            },
        }
        // A release can cross another scope or a live pack. Pop only the
        // contiguous retired suffix; never restore through a borrowed range.
        let top = self.module.append_basic_block(self.native, "stack.top")?;
        let check = self.module.append_basic_block(self.native, "stack.check")?;
        let pop = self.module.append_basic_block(self.native, "stack.pop")?;
        let done = self.module.append_basic_block(self.native, "stack.done")?;
        self.builder.build_br(&top)?;
        self.builder.position_at_end(&top)?;
        let current = self.load(ptr, &head, 8)?;
        let empty =
            self.builder
                .build_icmp(Ip::Equal, &current, &self.module.const_null(ptr)?, c"")?;
        self.builder.build_cond_br(&empty, &done, &check)?;
        self.builder.position_at_end(&check)?;
        let field = self.bytes_at(&current, OWNER_LINK)?;
        let link = self.load(ptr, &field, 8)?;
        let retired =
            self.builder
                .build_icmp(Ip::Equal, &link, &self.module.const_null(ptr)?, c"")?;
        self.builder.build_cond_br(&retired, &pop, &done)?;
        self.builder.position_at_end(&pop)?;
        let previous = self.load(ptr, &current, 8)?;
        let field = self.bytes_at(&current, SAVED_SP)?;
        let mark = self.load(ptr, &field, 8)?;
        self.store(&previous, &head, 8)?;
        self.call_intrinsic("llvm.stackrestore", &[ptr], &[&mark])?;
        self.builder.build_br(&top)?;
        self.builder.position_at_end(&done)?;
        Ok(())
    }

    pub(super) fn acquire_temporary(
        &mut self,
        result: ValueId,
        count: Option<ValueId>,
        owner: StackOwner,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let e = self.types.emitter;
        let ty = self.lir_type(result);
        let (element, _) = e
            .types
            .get(ty)
            .and_then(Type::pointer_parts)
            .ok_or_else(|| unsupported_type(ty, "temporary needs a typed pointer"))?;
        let (stride, alignment) = e.size_and_alignment(element)?;
        let alignment = align(alignment)?;
        let word = self.types.int(64)?;
        let zero = self.module.const_null(word)?;
        let mut size = if let Some(count) = count {
            // Lowering checks the product. Empty ranges still need an address.
            let count = self.value(count)?;
            let stride = self.module.const_int(word, stride, false)?;
            let bytes = self.binary(Bin::Mul, &count, &stride)?;
            let one = self.module.const_int(word, 1, false)?;
            let empty = self.builder.build_icmp(Ip::Equal, &bytes, &zero, c"")?;
            self.builder.build_select(&empty, &one, &bytes, c"")?
        } else {
            self.module.const_int(word, stride.max(1), false)?
        };
        let header = if matches!(self.scoped_stack.base, StackBase::Chain(_)) {
            HEADER_BYTES.next_multiple_of(u64::from(alignment.min(16)))
        } else {
            0
        };
        if matches!(owner, StackOwner::Scope(_)) || header != 0 {
            // The JIR extent does not account for the private header. Reject
            // overflow before adding it, alignment slack and stack rounding.
            let limit = i64::MAX as u64 - header - u64::from(alignment.saturating_sub(16)) - 15;
            let limit = self.module.const_int(word, limit, false)?;
            let fits = self
                .builder
                .build_icmp(Ip::UnsignedLessEqual, &size, &limit, c"")?;
            self.guard(&fits, true, |_| Ok(()))?;
        }
        if header != 0 {
            let extra = self.module.const_int(word, header, false)?;
            size = self.binary(Bin::Add, &size, &extra)?;
        }

        // All supported ABIs have 16-byte stack alignment. Larger alloca
        // alignment can round SP down *after* the target's probe loop. Include
        // that space in the probed size and align within it instead.
        let mask = if alignment > 16 {
            let mask = self
                .module
                .const_int(word, u64::from(alignment - 1), false)?;
            // The unadjusted address is itself 16-byte aligned.
            let slack = self
                .module
                .const_int(word, u64::from(alignment - 16), false)?;
            size = self.binary(Bin::Add, &size, &slack)?;
            Some(mask)
        } else {
            None
        };
        let mark = self.call_intrinsic("llvm.stacksave", &[self.types.ptr()?], &[])?;
        let sp = self
            .builder
            .build_cast(Cast::PointerToInteger, &mark, word, c"")?;
        // The x86 probe loop compares addresses unsigned: a wrapping subtraction
        // would skip the probes. Split before alloca even for constant counts
        // so LLVM does not treat the allocation as a fixed entry slot.
        let padding = self.module.const_int(word, 15, false)?;
        let rounded = self.binary(Bin::Add, &size, &padding)?;
        let mask16 = self.module.const_int(word, !15, false)?;
        let required = self.binary(Bin::And, &rounded, &mask16)?;
        let mut fits = self
            .builder
            .build_icmp(Ip::UnsignedGreater, &sp, &required, c"")?;
        if e.is_wasm64() {
            let in_bounds = self.wasm_stack_fits(&sp, &required)?;
            fits = self.binary(Bin::And, &fits, &in_bounds)?;
        }
        self.guard(&fits, true, |_| Ok(()))?;
        let byte = self.types.int(8)?;
        let base = self.builder.build_array_alloca(byte, &size, c"")?;
        base.set_alignment(16)?;
        let base = if let StackBase::Chain(head) = &self.scoped_stack.base {
            let head = head.clone();
            let previous = self.load(self.types.ptr()?, &head, 8)?;
            self.store(&previous, &base, 8)?;
            let field = self.bytes_at(&base, SAVED_SP)?;
            self.store(&mark, &field, 8)?;
            match owner {
                StackOwner::Pack(pointer) => {
                    let field = self.bytes_at(&base, OWNER_LINK)?;
                    self.store(&base, &field, 8)?;
                    self.stack_marks.insert(pointer, base.clone());
                },
                StackOwner::Scope(scope) => self.link_scope(scope, &base)?,
            }
            self.store(&base, &head, 8)?;
            self.bytes_at(&base, header)?
        } else {
            if let StackOwner::Pack(pointer) = owner {
                self.stack_marks.insert(pointer, mark);
            }
            base
        };
        let Some(mask) = mask else { return Ok(base) };
        let address = self
            .builder
            .build_cast(Cast::PointerToInteger, &base, word, c"")?;
        let negative = self.binary(Bin::Sub, &zero, &address)?;
        let offset = self.binary(Bin::And, &negative, &mask)?;
        Ok(self.builder.build_gep2(byte, &base, &[&offset], c"")?)
    }

    // Wasm address space 1 holds instance globals, not linear-memory data.
    // Coalesce all emitting CGUs without depending on startup or the allocator.
    fn wasm_stack_floor(&mut self) -> Result<Value<'m, 'ctx>, CodegenError> {
        const FLOOR: &str = "__jai_wasm_stack_floor";
        let word = self.types.int(64)?;
        let address = if let Some(value) = self.symbols.get(FLOOR) {
            if value.ty().address_space() != Some(1) {
                return Err(invalid(format!("reserved wasm stack symbol `{FLOOR}`")));
            }
            Rc::clone(value)
        } else {
            let global = self.module.add_global_in_address_space(word, 1, FLOOR)?;
            global.set_initializer(&self.module.const_null(word)?)?;
            global.as_value().set_linkage(Linkage::LinkOnceOdr)?;
            let value = Rc::new(global.as_value().clone());
            self.symbols.insert(FLOOR.into(), Rc::clone(&value));
            value
        };
        let floor = self.builder.build_load2(word, &address, c"")?;
        // The embedding writes this outside the LLVM module.
        floor.set_volatile(true)?;
        Ok(floor)
    }

    // The primary stack is described by wasm-ld. Any other stack must
    // supply a nonzero floor before entering code with dynamic temporaries.
    fn wasm_stack_fits(
        &mut self,
        sp: &Value<'m, 'ctx>,
        required: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let mut bound = |name: &str| -> Result<_, CodegenError> {
            let address = if let Some(value) = self.symbols.get(name) {
                Rc::clone(value)
            } else {
                let global = self.module.add_global(self.types.int(8)?, name)?;
                let value = Rc::new(global.as_value().clone());
                self.symbols.insert(name.into(), Rc::clone(&value));
                value
            };
            Ok(self
                .builder
                .build_cast(Cast::PointerToInteger, &address, sp.ty(), c"")?)
        };
        let low = bound("__stack_low")?;
        let high = bound("__stack_high")?;
        let configured = self.wasm_stack_floor()?;
        let zero = self.module.const_null(sp.ty())?;
        let explicit = self
            .builder
            .build_icmp(Ip::NotEqual, &configured, &zero, c"")?;
        let in_range = self
            .builder
            .build_icmp(Ip::UnsignedLessEqual, sp, &high, c"")?;
        let allowed = self.binary(Bin::Or, &explicit, &in_range)?;
        let floor = self
            .builder
            .build_select(&explicit, &configured, &low, c"")?;
        // The caller independently requires sp > required. Thus checking
        // the new bottom against low also rejects SP below the primary stack.
        let next = self.binary(Bin::Sub, sp, required)?;
        let fits = self
            .builder
            .build_icmp(Ip::UnsignedGreaterEqual, &next, &floor, c"")?;
        self.binary(Bin::And, &allowed, &fits)
    }

    pub(super) fn pointer_offset(
        &mut self,
        pointer: ValueId,
        index: ValueId,
        subtract: bool,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let e = self.types.emitter;
        let ty = self.lir_type(pointer);
        let (pointee, _) = e
            .types
            .get(ty)
            .and_then(Type::pointer_parts)
            .ok_or_else(|| unsupported_type(ty, "pointer offset needs a typed pointer"))?;
        // A raw pointer has no bound. The original checked array projection,
        // if any, owns its bounds check; address formation may reach one-past.
        let mut displacement = self.address_operand(index)?;
        if subtract {
            let zero = self.module.const_null(displacement.ty())?;
            displacement = self.binary(Bin::Sub, &zero, &displacement)?;
        }
        let pointer = self.value(pointer)?;
        Ok(self.builder.build_gep2(
            // The VM and pointer subtraction use byte steps for all zero-sized
            // pointees. A GEP over an empty struct or array would never move.
            if e.layout_size(pointee)? == 0 {
                self.types.int(8)?
            } else {
                self.types.storage(pointee)?
            },
            &pointer,
            &[&displacement],
            c"",
        )?)
    }

    pub(super) fn context_create(&mut self, ty: TypeId) -> Result<Value<'m, 'ctx>, CodegenError> {
        let Some(Type::Pointer { pointee, .. }) = self.types.emitter.types.get(ty) else {
            return Err(unsupported_type(ty, "Context needs a typed pointer"));
        };
        let slot = self.storage_slot(*pointee)?;
        self.zero(&slot, self.types.emitter.layout_size(*pointee)?)?;
        Ok(slot)
    }

    fn context_cell(&mut self) -> Result<Option<(Native<'m, 'ctx>, u32)>, CodegenError> {
        let emitter = self.types.emitter;
        if emitter.target.standalone_coff()
            || emitter.context_publication == ContextPublication::LexicalOnly
        {
            return Ok(None);
        }
        let name = crate::context::CURRENT_CONTEXT_TLS_SYMBOL;
        let cell = if let Some(value) = self.symbols.get(name) {
            Rc::clone(value)
        } else {
            let storage = self.module.add_global(self.types.ptr()?, name)?;
            if let Some(tls) = emitter.context_publication.tls_mode(emitter.target) {
                storage.set_thread_local_mode(tls)?;
            }
            let address = Rc::new(storage.as_value().clone());
            self.symbols.insert(name.into(), Rc::clone(&address));
            address
        };
        Ok(Some((cell, align(emitter.target.pointer_align())?)))
    }

    pub(super) fn context_push(&mut self, value: ValueId) -> Result<Value<'m, 'ctx>, CodegenError> {
        let pointer = self.types.ptr()?;
        let Some((cell, alignment)) = self.context_cell()? else {
            return Ok(self.module.const_null(pointer)?);
        };
        // A callback or explicit hook may have displaced the lexical pointer.
        // Return the actual publication to this activation, not a static slot.
        let previous = self.load(pointer, &cell, alignment)?;
        self.store(&*self.value(value)?, &cell, alignment)?;
        Ok(previous)
    }

    pub(super) fn context_restore(&mut self, value: ValueId) -> Result<(), CodegenError> {
        if let Some((cell, alignment)) = self.context_cell()? {
            self.store(&*self.value(value)?, &cell, alignment)?;
        }
        Ok(())
    }
}

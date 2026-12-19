use super::*;

#[cfg(test)]
std::thread_local! {
    static TYPED_NATIVE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(in crate::machine) fn take_typed_native_visits() -> usize {
    TYPED_NATIVE_VISITS.with(|visits| visits.replace(0))
}

/// Add one typed byte interval and return only its previously uncovered parts.
/// Callers key this by allocation, type and element-grid residue; overlapping
/// views therefore share work without merging different interpretations.
fn admit_typed_interval(
    covered: &mut std::collections::BTreeMap<i128, i128>,
    start: i128,
    end: i128,
) -> Vec<std::ops::Range<i128>> {
    let predecessor = covered
        .range(..start)
        .next_back()
        .filter(|(_, previous_end)| **previous_end >= start)
        .map(|(&start, &end)| (start, end));
    let overlaps = predecessor
        .into_iter()
        .chain(
            covered
                .range(start..=end)
                .map(|(&start, &end)| (start, end)),
        )
        .collect::<Vec<_>>();
    let mut gaps = Vec::new();
    let mut cursor = start;
    let mut merged_start = start;
    let mut merged_end = end;
    for (left, right) in overlaps {
        if cursor < left.min(end) {
            gaps.push(cursor..left.min(end));
        }
        cursor = cursor.max(right);
        merged_start = merged_start.min(left);
        merged_end = merged_end.max(right);
        covered.remove(&left);
    }
    if cursor < end {
        gaps.push(cursor..end);
    }
    covered.insert(merged_start, merged_end);
    gaps
}

/// Managed backing retained through a native invocation or escaped callback result.
pub(in crate::machine) struct NativeStorageUse {
    memory: Memory,
    allocation: AllocationIdentity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::machine) struct NativeStorageBackingKey(MemoryIdentity, AllocationIdentity);

pub(in crate::machine) enum NativeVisibilityPreparation {
    Ready(Vec<NativeStorageUse>),
    BinderInput(Arc<StorageInputDemand>),
}

enum NativeVisibilityDraft {
    Ready {
        memory: Memory,
        allocations: Vec<AllocationIdentity>,
    },
    BinderInput(Arc<StorageInputDemand>),
}

fn poll_admission(budget: Option<&crate::VmExecutionBudget>) -> Result<(), Fault> {
    if let Some(budget) = budget {
        budget.poll().map_err(Fault::execution_budget)?;
    }
    Ok(())
}

impl MemoryTransaction<'_> {
    fn mark_foreign(&mut self) {
        self.state.observations = None;
        self.state.foreign = true;
    }

    /// Stack roots are ordered by allocation base. A zero-byte reservation may
    /// precede a nonempty one at the same address; only the last can contain it.
    fn native_pointer_reference(
        &mut self,
        address: u64,
        frames: &[StorageReference],
    ) -> Option<StorageReference> {
        self.storage_reference(address).or_else(|| {
            let end = frames.partition_point(|r| r.allocation.address <= address);
            let reference = frames[..end].last()?;
            let offset = address - reference.allocation.address;
            (offset < reference.allocation_in(self).ok()?.size).then(|| StorageReference {
                offset: i128::from(offset),
                // Address-only recovery cannot reconstruct a source array view.
                view_origin: None,
                ..reference.clone()
            })
        })
    }

    fn prepare_native_visibility(
        &mut self,
        mut references: Vec<StorageReference>,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<NativeVisibilityDraft, Fault> {
        let mut roots: Vec<StorageReference> = Vec::new();
        let mut visited = std::collections::BTreeSet::new();
        while let Some(reference) = references.pop() {
            poll_admission(budget)?;
            if reference.domain != self.owner.identity {
                return Err(Fault::new(
                    "a native call cannot borrow storage from another execution world",
                ));
            }
            if !reference.is_live_in(self) {
                return Err(Fault::new(
                    "a native call references expired compile-time storage",
                ));
            }
            if !visited.insert(reference.allocation) {
                continue;
            }
            let root = StorageReference {
                offset: 0,
                ..reference
            };
            let extent = root.allocation_in(self)?.size;
            self.require_reflection_contents(&root, extent)?;
            let input_size = usize::try_from(extent)
                .map_err(|_| Fault::new("a native pointer extent is not addressable"))?;
            self.require_global_publication(&root, input_size)?;
            if let Some(demand) = self.input_demand(&root, input_size)? {
                return Ok(NativeVisibilityDraft::BinderInput(demand));
            }
            let range = self.reference_range(&root, extent)?;
            references.extend(
                self.state
                    .facts
                    .interpretations(range.clone(), self.state.bump)
                    .map_err(representation_fault)?
                    .filter_map(|interpretation| interpretation.storage().cloned()),
            );
            roots.push(root);
        }

        let mut allocations = Vec::new();
        jai_memory::metadata_allocation(allocations.try_reserve_exact(roots.len()));
        for root in &roots {
            root.compiler_authority_in(self)?;
            root.allocation_in(self)?
                .native_uses
                .checked_add(1)
                .ok_or_else(|| Fault::new("native-use count overflows"))?;
            allocations.push(root.allocation);
        }
        {
            let extent = self.state.bump;
            for root in &roots {
                let allocation = root.allocation_in(self)?;
                if allocation.foreign_writable {
                    continue;
                }
                let range = self.reference_range(root, allocation.size)?;
                // SAFETY: the live allocation owns this fact range; marking is
                // metadata-only before C enters. NativeCustody in foreign.rs
                // retains backing through a synchronous call, while callback
                // admission in jai_ffi/src/callback.rs protects route lifetime.
                // Neither orders bytes: VM transactions serialize with each
                // other; raw native accesses on other threads require program
                // native synchronization.
                let retired = self
                    .state
                    .facts
                    .mark_foreign_writable(range, extent, ReferenceInterpretation::NativePointer)
                    .map_err(representation_fault)?;
                self.state.retired.retire_references(retired);
                self.state.mark_foreign_writable(root.allocation);
            }
        }
        for allocation in &allocations {
            let frame = self
                .state
                .allocations
                .get_mut(allocation)
                .expect("validated native custody");
            frame.native_uses += 1;
            if frame.native_uses == 1
                && let Some(base) = frame.pending_stack
            {
                self.state
                    .pending_stacks
                    .get_mut(&base.get())
                    .expect("pending stack owner")
                    .pinned_frames += 1;
            }
        }
        Ok(NativeVisibilityDraft::Ready {
            memory: Memory(self.state.domain.upgrade().expect("a live memory owner")),
            allocations,
        })
    }

    fn validate_typed_native_storage(
        &mut self,
        image: &super::super::Image<'_>,
        roots: Vec<super::super::foreign::TypedNativeRoot>,
        frames: &[StorageReference],
        custody: &mut Vec<StorageReference>,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<Option<Arc<StorageInputDemand>>, Fault> {
        enum Pending {
            Bytes(StorageReference, u64),
            Value(
                StorageReference,
                jai_semantic_model::TypeId,
                usize,
                bool,
                Option<u64>,
            ),
            Array {
                base: StorageReference,
                ty: jai_semantic_model::TypeId,
                argument: usize,
                stride: u64,
                next: u64,
                remaining: u64,
            },
        }
        let mut pending = roots
            .into_iter()
            .map(|root| match root.target {
                super::super::foreign::NativeStorageTarget::Typed(ty) => {
                    Pending::Value(root.reference, ty, root.argument, true, root.count)
                },
                super::super::foreign::NativeStorageTarget::Bytes => {
                    Pending::Bytes(root.reference, root.count.unwrap_or(1))
                },
            })
            .collect::<Vec<_>>();
        let mut seen = std::collections::BTreeSet::new();
        let mut published_globals = std::collections::BTreeSet::new();
        let mut expanded = std::collections::BTreeMap::new();
        let mut source_layouts = jai_semantic_model::LayoutStore::new();
        let mut pointer_slots = std::collections::BTreeMap::new();
        while let Some(item) = pending.pop() {
            poll_admission(budget)?;
            #[cfg(test)]
            TYPED_NATIVE_VISITS.with(|visits| visits.set(visits.get() + 1));
            let (reference, ty, argument, expand_view, explicit_count) = match item {
                Pending::Bytes(reference, count) => {
                    if reference.domain != self.owner.identity {
                        return Err(Fault::new(
                            "a native call cannot borrow storage from another execution world",
                        ));
                    }
                    self.reference_range(&reference, count)?;
                    continue;
                },
                Pending::Value(reference, ty, argument, expand_view, count) => {
                    (reference, ty, argument, expand_view, count)
                },
                Pending::Array {
                    base,
                    ty,
                    argument,
                    stride,
                    next,
                    remaining,
                } => {
                    let reference = base.offset_bytes(i128::from(next) * i128::from(stride))?;
                    if remaining > 1 {
                        pending.push(Pending::Array {
                            base,
                            ty,
                            argument,
                            stride,
                            next: next + 1,
                            remaining: remaining - 1,
                        });
                    }
                    (reference, ty, argument, false, None)
                },
            };
            if reference.domain != self.owner.identity {
                return Err(Fault::new(
                    "a native call cannot borrow storage from another execution world",
                ));
            }
            if !seen.insert((reference.value_key(), ty, expand_view, explicit_count)) {
                continue;
            }
            let slots = match pointer_slots.entry(ty) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(super::super::foreign_values::pointer_shapes_with_layouts(
                        image,
                        &mut source_layouts,
                        ty,
                    )?)
                },
            };
            let layout_id = source_layouts
                .layout_of(image.types, image.aggregates, ty, image.target)
                .map_err(Fault::layout)?;
            let size = source_layouts.get(layout_id).expect("source layout").size;
            if size == 0 {
                continue;
            }
            let mut count = explicit_count;
            if expand_view
                && count.is_none()
                && let Some(jai_semantic_model::ArrayViewOriginKey::Interval {
                    start,
                    element_size,
                    length,
                }) = reference.view_origin
                && element_size == size
                && reference.offset >= start
                && (reference.offset - start) % i128::from(size) == 0
            {
                let first = u64::try_from((reference.offset - start) / i128::from(size))
                    .map_err(|_| Fault::new("native typed view offset is not addressable"))?;
                if first < length {
                    count = Some(length - first);
                }
            }
            if expand_view && let Some(count) = count {
                let extent = count
                    .checked_mul(size)
                    .ok_or_else(|| Fault::new("native typed view extent overflows"))?;
                self.reference_range(&reference, extent)?;
                if count > 1 && !slots.is_empty() {
                    let start = reference.offset;
                    let end = start
                        .checked_add(i128::from(extent))
                        .ok_or_else(|| Fault::new("native typed interval overflows"))?;
                    let covered = expanded
                        .entry((
                            reference.domain,
                            reference.allocation,
                            ty,
                            start.rem_euclid(i128::from(size)),
                        ))
                        .or_insert_with(std::collections::BTreeMap::new);
                    for gap in admit_typed_interval(covered, start, end) {
                        let first = u64::try_from((gap.start - start) / i128::from(size))
                            .map_err(|_| Fault::new("native typed interval is not addressable"))?;
                        let count = u64::try_from((gap.end - gap.start) / i128::from(size))
                            .map_err(|_| Fault::new("native typed interval count overflows"))?;
                        // This Value visit already handles element zero.
                        let next = first.max(1);
                        let remaining = count.saturating_sub(next - first);
                        if remaining != 0 {
                            pending.push(Pending::Array {
                                base: reference.clone(),
                                ty,
                                argument,
                                stride: size,
                                next,
                                remaining,
                            });
                        }
                    }
                }
            }
            self.reference_range(&reference, size)?;
            if published_globals.insert((reference.domain, reference.allocation)) {
                self.require_global_publication(
                    &reference,
                    usize::try_from(size)
                        .map_err(|_| Fault::new("native source extent is not addressable"))?,
                )?;
            }
            if slots.is_empty() {
                continue;
            }
            let mut demand = None;
            for shape in slots.iter() {
                shape.for_each(&mut |pointer, guards| {
                    poll_admission(budget)?;
                    if demand.is_some() {
                        return Ok(false);
                    }
                    if pointer.target.is_handle() {
                        return Ok(true);
                    }
                    for guard in guards {
                        let offset = u64::try_from(guard.range.start).map_err(|_| {
                            Fault::new("native union tag offset is not addressable")
                        })?;
                        let length = guard.range.len();
                        if u64::try_from(guard.range.end)
                            .ok()
                            .is_none_or(|end| end > size)
                        {
                            return Err(Fault::new("native union tag lies outside its value"));
                        }
                        let tag = reference.offset_bytes(i128::from(offset))?;
                        if let Some(required) = self.input_demand(&tag, length)? {
                            demand = Some(required);
                            return Ok(false);
                        }
                        let actual = self.read_reference(&tag, length as u64)?;
                        if let Ok(bytes) = actual.initialized_bytes(0..length)
                            && bytes != guard.expected.as_slice()
                        {
                            return Ok(true);
                        }
                    }
                    if u64::try_from(pointer.range.end)
                        .ok()
                        .is_none_or(|end| end > size)
                        || pointer.range.len() != 8
                    {
                        return Err(Fault::new("native typed pointer lies outside its value"));
                    }
                    let offset = u64::try_from(pointer.range.start)
                        .map_err(|_| Fault::new("native pointer offset is not addressable"))?;
                    let field = reference.offset_bytes(i128::from(offset))?;
                    if let Some(required) = self.input_demand(&field, 8)? {
                        demand = Some(required);
                        return Ok(false);
                    }
                    let value = self.read_reference(&field, 8)?;
                    if value.initialized_bytes(0..8).is_err() {
                        // An output field has no pointer to admit until the
                        // provider initializes it.
                        return Ok(true);
                    }
                    let observation = super::interpreted_reference(&value, 0..8)
                        .map_err(|error| Fault::new(error.to_string()))?;
                    let interpretation = match observation {
                        jai_memory::ReferenceObservation::Complete(interpretation) => {
                            Some(interpretation)
                        },
                        _ => None,
                    };
                    let candidate = if interpretation
                        .and_then(ReferenceInterpretation::storage)
                        .is_some()
                    {
                        None
                    } else {
                        let bytes = value
                            .initialized_bytes(0..8)
                            .map_err(crate::machine::memory::representation_fault)?;
                        let address = u64::from_ne_bytes(bytes.try_into().expect("pointer width"));
                        self.state.check_native_address(address)?;
                        self.native_pointer_reference(address, frames)
                    };
                    let child =
                        super::super::foreign::admit_native_address(interpretation, candidate)?;
                    if let Some(child) = child {
                        let count = if let Some(offset) = pointer.count_offset {
                            let width = usize::try_from(image.target.int_size()).map_err(|_| {
                                Fault::new("native descriptor count width is not addressable")
                            })?;
                            let end = offset.checked_add(width).ok_or_else(|| {
                                Fault::new("native descriptor count extent overflows")
                            })?;
                            if u64::try_from(end).ok().is_none_or(|end| end > size) {
                                return Err(Fault::new(
                                    "native descriptor count lies outside its value",
                                ));
                            }
                            let count_ref = reference.offset_bytes(i128::from(offset as u64))?;
                            if let Some(required) = self.input_demand(&count_ref, width)? {
                                demand = Some(required);
                                return Ok(false);
                            }
                            let value = self.read_reference(&count_ref, width as u64)?;
                            match value.initialized_bytes(0..width) {
                                Ok(bytes) => {
                                    Some(super::super::foreign_values::decode_pointer_count(bytes)?)
                                },
                                Err(_) => None,
                            }
                        } else {
                            None
                        };
                        if count != Some(0)
                            && let Some(target) =
                                super::super::foreign::admit_pointer_target_with_layouts(
                                    &child,
                                    pointer.target,
                                    image,
                                    &mut source_layouts,
                                    argument,
                                )?
                        {
                            pending.push(match target {
                                super::super::foreign::NativeStorageTarget::Typed(ty) => {
                                    Pending::Value(child.clone(), ty, argument, true, count)
                                },
                                super::super::foreign::NativeStorageTarget::Bytes => {
                                    Pending::Bytes(child.clone(), count.unwrap_or(1))
                                },
                            });
                        }
                        custody.push(child);
                    }
                    Ok(true)
                })?;
                if demand.is_some() {
                    return Ok(demand);
                }
            }
        }
        Ok(None)
    }
}

impl MemoryDomain {
    /// Retained frame roots that a returned native pointer may refer into.
    pub(in crate::machine) fn returned_stack_references(
        &self,
        root: ReturnedStackIdentity,
    ) -> Result<Vec<StorageReference>, Fault> {
        self.transact(|transaction| {
            let mut pending = vec![root];
            let mut seen = std::collections::BTreeSet::new();
            let mut references = Vec::new();
            while let Some(identity) = pending.pop() {
                if !seen.insert(identity) {
                    continue;
                }
                let stack = transaction
                    .state
                    .returned_stacks
                    .get(&identity)
                    .ok_or_else(|| Fault::new("a returned native stack has expired"))?;
                pending.extend(stack.dependencies.iter().copied());
                references.extend_from_slice(stack.stack.allocations());
            }
            // A returned stack can depend on other retained stacks. Order those
            // ranges once, before looking up any native-origin pointer fields.
            if seen.len() > 1 {
                references.sort_by_key(|r| r.allocation.address);
            }
            Ok(references)
        })
    }

    pub(in crate::machine) fn mark_foreign(&self) {
        self.transact(|transaction| transaction.mark_foreign())
    }

    pub(in crate::machine) fn native_argument_reference(
        &self,
        address: u64,
        frames: &[StorageReference],
    ) -> Result<Option<StorageReference>, Fault> {
        self.transact(|tx| {
            tx.state.check_native_address(address)?;
            Ok(tx.native_pointer_reference(address, frames))
        })
    }

    pub(in crate::machine) fn native_pointer_reference(
        &self,
        address: u64,
        frames: &[StorageReference],
    ) -> Option<StorageReference> {
        self.transact(|transaction| transaction.native_pointer_reference(address, frames))
    }

    pub(in crate::machine) fn prepare_native_visibility(
        &self,
        references: Vec<StorageReference>,
    ) -> Result<NativeVisibilityPreparation, Fault> {
        match self
            .transact(|transaction| transaction.prepare_native_visibility(references, None))?
        {
            NativeVisibilityDraft::BinderInput(demand) => {
                Ok(NativeVisibilityPreparation::BinderInput(demand))
            },
            NativeVisibilityDraft::Ready {
                memory,
                allocations,
            } => {
                let mut uses = Vec::new();
                jai_memory::metadata_allocation(uses.try_reserve_exact(allocations.len()));
                uses.extend(allocations.into_iter().map(|allocation| NativeStorageUse {
                    memory: memory.clone(),
                    allocation,
                }));
                Ok(NativeVisibilityPreparation::Ready(uses))
            },
        }
    }

    /// Validate typed transitive source storage and transfer native custody in
    /// the same transaction, before the provider can observe the allocation.
    pub(in crate::machine) fn prepare_typed_native_visibility(
        &self,
        mut references: Vec<StorageReference>,
        typed: Vec<super::super::foreign::TypedNativeRoot>,
        frames: &[StorageReference],
        image: &super::super::Image<'_>,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<NativeVisibilityPreparation, Fault> {
        match self.transact(|transaction| {
            if let Some(demand) = transaction.validate_typed_native_storage(
                image,
                typed,
                frames,
                &mut references,
                budget,
            )? {
                return Ok(NativeVisibilityDraft::BinderInput(demand));
            }
            transaction.prepare_native_visibility(references, budget)
        })? {
            NativeVisibilityDraft::BinderInput(demand) => {
                Ok(NativeVisibilityPreparation::BinderInput(demand))
            },
            NativeVisibilityDraft::Ready {
                memory,
                allocations,
            } => {
                let uses = allocations
                    .into_iter()
                    .map(|allocation| NativeStorageUse {
                        memory: memory.clone(),
                        allocation,
                    })
                    .collect();
                Ok(NativeVisibilityPreparation::Ready(uses))
            },
        }
    }
}

impl NativeStorageUse {
    pub(in crate::machine) fn backing_key(&self) -> NativeStorageBackingKey {
        NativeStorageBackingKey(self.memory.0.identity, self.allocation)
    }
}

impl Drop for NativeStorageUse {
    fn drop(&mut self) {
        self.memory.0.transact(|transaction| {
            transaction.state.release_native_use(self.allocation);
            // Only this allocation's last-use transition can make an expired
            // compiler block newly reclaimable. Workspace destruction owns the
            // batch scan; dropping a call with N roots must not repeat it N times.
            if transaction
                .state
                .allocations
                .get(&self.allocation)
                .is_some_and(|allocation| {
                    allocation.native_uses == 0
                        && matches!(
                            allocation.symbolic(),
                            Some(SymbolicAllocation::Compiler { .. })
                        )
                })
            {
                transaction
                    .retire_compiler_data(&StorageReference {
                        domain: transaction.owner.identity,
                        allocation: self.allocation,
                        offset: 0,
                        view_origin: None,
                        carrier_log2: 0,
                    })
                    .expect("live compiler data has a valid extent");
            }
        });
    }
}

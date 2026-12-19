use super::*;

// Keep publication and retirement in staging order. Index by full identity:
// even at one address, zero-sized objects have distinct lifetimes.
#[derive(Default)]
struct StagedAllocation {
    pending: Option<usize>,
    authority: Option<usize>,
}

pub(in crate::machine) struct PreparedPermanentAllocations<'owner> {
    transaction: MemoryTransaction<'owner>,
    staged: HashMap<AllocationIdentity, StagedAllocation>,
    pending: Vec<(u64, AllocationBlock, AllocationLifetime)>,
    references: Vec<StorageReference>,
    descriptions: Vec<(
        StorageReference,
        u64,
        jai_semantic_model::DataImageAllocationOrigin,
        Option<MetadataAllocation>,
    )>,
    authorities: Vec<(AllocationIdentity, TypeValueAuthority)>,
    reserved_writes: Vec<(StorageReference, Representation<ReferenceInterpretation>)>,
    reservation: Option<BumpReservation>,
}

impl Drop for PreparedPermanentAllocations<'_> {
    fn drop(&mut self) {
        if let Some(reservation) = self.reservation.take() {
            self.transaction
                .cancel_reservation(reservation)
                .expect("unpublished image owns the latest extent in its memory transaction");
        }
    }
}

impl PreparedPermanentAllocations<'_> {
    /// Stage the first contents of an existing, unreadable Type reservation.
    /// Ready reflection is immutable and cannot enter this write path.
    pub(in crate::machine) fn complete_reserved_type(
        &mut self,
        storage: &StorageReference,
        value: Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let (lifetime, _) = self.lifetime(storage)?;
        if storage.offset != 0
            || lifetime
                .type_value()
                .and_then(TypeValueAuthority::pending_nominal)
                .is_none()
            || value.len() as u64 != lifetime.size
        {
            return Err(Fault::new(
                "reflection root does not match its unreadable reservation",
            ));
        }
        self.transaction
            .reference_range(storage, value.len() as u64)?;
        self.reserved_writes.push((storage.clone(), value));
        Ok(())
    }

    fn lifetime(
        &self,
        storage: &StorageReference,
    ) -> Result<(&AllocationLifetime, Option<&StagedAllocation>), Fault> {
        if storage.domain != self.transaction.owner.identity {
            return Err(Fault::new(
                "prepared allocation belongs to another memory owner",
            ));
        }
        let staged = self.staged.get(&storage.allocation);
        staged
            .and_then(|entry| entry.pending)
            .map(|index| &self.pending[index].2)
            .or_else(|| self.transaction.state.allocations.get(&storage.allocation))
            .map(|lifetime| (lifetime, staged))
            .ok_or_else(|| Fault::new("prepared allocation has no original lifetime"))
    }

    pub(in crate::machine) fn reference(&self, index: usize) -> &StorageReference {
        &self.references[index]
    }

    /// Authenticate a reused reflection root under the already-held transaction.
    pub(in crate::machine) fn verify_type_value_receipt(
        &self,
        storage: &StorageReference,
        receipt: &jai_semantic_model::SemanticTypeReceipt,
    ) -> Result<(), Fault> {
        let original = self
            .lifetime(storage)?
            .0
            .type_value()
            .ok_or_else(|| Fault::new("a reused Type_Info root lost its original receipt"))?;
        if !original
            .reflection_receipt()
            .is_some_and(|original| original.compatible_facts(receipt))
        {
            return Err(Fault::new(
                "a reused Type_Info root changed its original source",
            ));
        }
        Ok(())
    }

    pub(in crate::machine) fn describe(
        &mut self,
        storage: &StorageReference,
        alignment: u64,
        origin: jai_semantic_model::DataImageAllocationOrigin,
        metadata: Option<MetadataAllocation>,
    ) -> Result<(), Fault> {
        if !alignment.is_power_of_two() || !storage.address().is_multiple_of(alignment) {
            return Err(Fault::new(
                "data image allocation has invalid placement alignment",
            ));
        }
        let (lifetime, staged) = self.lifetime(storage)?;
        if staged.and_then(|entry| entry.pending).is_none() && lifetime.origin != origin {
            return Err(Fault::new(
                "data image allocation conflicts with its original provenance",
            ));
        }
        if let (Some(existing), Some(metadata)) = (lifetime.metadata(), &metadata)
            && (existing.record != metadata.record || existing.suffix != metadata.suffix)
        {
            return Err(Fault::new(
                "data image allocation conflicts with its original Type_Info owner",
            ));
        }
        self.descriptions
            .push((storage.clone(), alignment, origin, metadata));
        Ok(())
    }

    pub(in crate::machine) fn bind_type_value(
        &mut self,
        storage: &StorageReference,
        authority: TypeValueAuthority,
    ) -> Result<(), Fault> {
        let (lifetime, staged) = self.lifetime(storage)?;
        if storage.offset != 0
            || !(matches!(lifetime.phase, AllocationPhase::Live)
                || staged.and_then(|entry| entry.pending).is_some())
        {
            return Err(Fault::new(
                "a Type_Info authority requires a live or prepared allocation root",
            ));
        }
        let staged = staged.and_then(|entry| entry.authority);
        let current = staged
            .map(|index| &self.authorities[index].1)
            .or(lifetime.type_value());
        if let Some(existing) = current {
            if let Some(fault) = existing.failure() {
                return Err(fault.clone());
            }
            if existing.source() != authority.source()
                || existing
                    .reflection_receipt()
                    .zip(authority.reflection_receipt())
                    .is_some_and(|(existing, next)| !existing.compatible_facts(next))
            {
                return Err(Fault::new(
                    "a Type_Info allocation already belongs to a different semantic type",
                ));
            }
            if existing.owned().is_some()
                || (existing.reflection_receipt().is_some()
                    && authority.reflection_receipt().is_none())
                || (existing.reflection_receipt().is_some() && authority.owned().is_none())
            {
                return Ok(());
            }
        }
        let authority = match current.and_then(TypeValueAuthority::nominal) {
            Some(value) if authority.reflection_receipt().is_some() => {
                TypeValueAuthority::Reflected {
                    value: value.clone(),
                    reflection: Box::new(authority),
                }
            },
            _ => authority,
        };
        if let Some(index) = staged {
            self.authorities[index].1 = authority;
        } else {
            self.staged.entry(storage.allocation).or_default().authority =
                Some(self.authorities.len());
            self.authorities.push((storage.allocation, authority));
        }
        Ok(())
    }

    pub(in crate::machine) fn commit(
        mut self,
        address: u64,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<Vec<StorageReference>, Fault> {
        let state = &mut self.transaction.state;
        state.arena_span(address, value.len())?;
        let arena = Arc::clone(&state.arena);
        let span = arena.span(0, arena.reserved()).map_err(memory_fault)?;
        let start = usize::try_from(address - arena.base())
            .map_err(|_| state.invalid(address, value.len() as u64))?;
        let end = start
            .checked_add(value.len())
            .ok_or_else(|| state.invalid(address, value.len() as u64))?;
        // SAFETY: the reserved destination is checked and its canonical memory
        // transaction excludes readers until bytes and lifetimes publish together.
        let retired = unsafe { state.facts.write_repr(&span, start..end, value) }
            .map_err(representation_fault)?;
        state.retired.retire_references(retired);
        state.observe_write(address, value.len() as u64, None);
        for (storage, value) in &self.reserved_writes {
            let start = usize::try_from(storage.address() - arena.base())
                .map_err(|_| Fault::new("reserved reflection offset is not addressable"))?;
            // SAFETY: staging checked the original reservation and exact extent;
            // the same transaction excludes reads until all graph writes and
            // authority publication are complete.
            let retired = unsafe {
                state
                    .facts
                    .write_repr(&span, start..start + value.len(), value)
            }
            .map_err(representation_fault)?;
            state.retired.retire_references(retired);
            state.observe_write(
                storage.address(),
                value.len() as u64,
                Some(storage.allocation.value),
            );
        }
        self.reservation = None;
        Ok(self.publish())
    }

    fn publish(mut self) -> Vec<StorageReference> {
        let state = &mut self.transaction.state;
        for (address, block, lifetime) in std::mem::take(&mut self.pending) {
            state.allocations.insert(block.lifetime, lifetime);
            if block.size != 0 {
                state.blocks.insert(address, block);
            }
        }
        for (storage, alignment, origin, metadata) in std::mem::take(&mut self.descriptions) {
            let lifetime = state
                .allocations
                .get_mut(&storage.allocation)
                .expect("publication retains its prepared allocation");
            if lifetime.symbolic().is_none() {
                lifetime.alignment = lifetime.alignment.max(alignment);
                lifetime.origin = origin;
                if let Some(metadata) = metadata
                    && lifetime.metadata().is_none()
                {
                    lifetime.attach().metadata = Some(metadata);
                }
            }
        }
        for (allocation, authority) in std::mem::take(&mut self.authorities) {
            let lifetime = state
                .allocations
                .get_mut(&allocation)
                .expect("publication retains its prepared type authority");
            if let Some(displaced) = lifetime.attach().type_value.replace(authority) {
                state.retired.batch().authorities.push(displaced);
            }
        }
        std::mem::take(&mut self.references)
    }

    fn prepare_allocations(&mut self, allocations: &[(u64, u64)]) -> Result<(), Fault> {
        let state = &self.transaction.state;
        let mut pending = state.prepare_permanent_blocks(allocations)?;
        let normal_count = pending.len();
        jai_memory::metadata_allocation(
            pending.try_reserve(allocations.iter().filter(|(_, size)| *size == 0).count()),
        );
        let mut references = Vec::new();
        jai_memory::metadata_allocation(references.try_reserve_exact(allocations.len()));
        for &(address, size) in allocations {
            let lifetime = if size == 0 {
                state.arena_span(address, 0)?;
                let identity = AllocationIdentity {
                    value: ValueAllocationIdentity::fresh()
                        .map_err(|error| Fault::new(error.to_string()))?,
                    address,
                };
                pending.push((
                    address,
                    AllocationBlock {
                        size: 0,
                        capacity: 0,
                        freeable: false,
                        lifetime: identity,
                    },
                    MemoryState::prepared_allocation_lifetime(
                        0,
                        1,
                        jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                    ),
                ));
                identity
            } else if let Some(block) = state.blocks.get(&address) {
                block.lifetime
            } else {
                let index = pending[..normal_count]
                    .binary_search_by_key(&address, |(base, ..)| *base)
                    .expect("declared image allocation was prepared");
                pending[index].1.lifetime
            };
            references.push(StorageReference {
                view_origin: None,
                carrier_log2: 0,
                domain: self.transaction.owner.identity,
                allocation: lifetime,
                offset: 0,
            });
        }
        jai_memory::metadata_allocation(self.staged.try_reserve(pending.len()));
        for (index, (_, block, _)) in pending.iter().enumerate() {
            self.staged.entry(block.lifetime).or_default().pending = Some(index);
        }
        self.pending = pending;
        self.references = references;
        Ok(())
    }
}

impl MemoryDomain {
    pub(in crate::machine) fn prepare_permanent_allocations(
        &self,
        allocations: &[(u64, u64)],
    ) -> Result<PreparedPermanentAllocations<'_>, Fault> {
        let mut prepared = PreparedPermanentAllocations {
            transaction: self.transaction(),
            staged: HashMap::default(),
            pending: Vec::new(),
            references: Vec::new(),
            descriptions: Vec::new(),
            authorities: Vec::new(),
            reserved_writes: Vec::new(),
            reservation: None,
        };
        prepared.prepare_allocations(allocations)?;
        Ok(prepared)
    }

    pub(in crate::machine) fn prepare_image_allocations(
        &self,
        size: u64,
        alignment: u64,
        allocations: &[(u64, u64)],
    ) -> Result<(u64, PreparedPermanentAllocations<'_>), Fault> {
        let mut prepared = self.prepare_permanent_allocations(&[])?;
        let reservation = prepared.transaction.reserve_pending(size, alignment)?;
        let base = reservation.address;
        prepared.reservation = Some(reservation);
        let absolute = allocations
            .iter()
            .map(|(offset, size)| {
                base.checked_add(*offset)
                    .map(|address| (address, *size))
                    .ok_or_else(|| Fault::new("image allocation address overflow"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        prepared.prepare_allocations(&absolute)?;
        Ok((base, prepared))
    }

    /// Reuse the same description transaction as partial image placement.
    /// Do not change symbolic owners or reinterpret a view as a base.
    pub(in crate::machine) fn refine_image_alignments<'a>(
        &self,
        bindings: impl IntoIterator<
            Item = (
                &'a StorageReference,
                &'a jai_semantic_model::DataImageAllocation,
            ),
        >,
    ) -> Result<(), Fault> {
        let mut prepared = self.prepare_permanent_allocations(&[])?;
        for (storage, allocation) in bindings {
            prepared.describe(storage, allocation.align, allocation.origin, None)?;
        }
        prepared.publish();
        Ok(())
    }

    pub(in crate::machine) fn bind_type_values<'a>(
        &self,
        bindings: impl IntoIterator<Item = (&'a StorageReference, TypeValueAuthority)>,
    ) -> Result<(), Fault> {
        let mut prepared = self.prepare_permanent_allocations(&[])?;
        for (storage, authority) in bindings {
            prepared.bind_type_value(storage, authority)?;
        }
        prepared.publish();
        Ok(())
    }
}

impl Memory {
    /// A refused birth returns the original move-only reservation.
    pub(in crate::machine) fn allocate_reserved(
        &self,
        size: u64,
        align: u64,
        reservation: AllocationReservation,
        origin: Option<jai_memory::ReferenceOrigin>,
    ) -> Result<AllocationValue, (HeapFailure, AllocationReservation)> {
        self.transact(|transaction| {
            let address = transaction
                .state
                .allocate_reserved(size, align, reservation)?;
            let lifetime = transaction.state.blocks[&address].lifetime;
            Ok(transaction.allocation_value_with_origin(address, lifetime, origin))
        })
    }

    pub(in crate::machine) fn materialize_original_backing(
        &self,
        machine: &super::super::Machine,
        backing: &OriginalBacking,
        size: u64,
        align: u64,
    ) -> Result<(Allocation, bool), Fault> {
        let expected = jai_semantic_model::ArrayViewOriginKey::Interval {
            start: 0,
            element_size: 1,
            length: size.max(1),
        };
        if !matches!(
            backing.pointer.reference(0..8),
            Ok(jai_memory::ReferenceObservation::Complete(
                jai_semantic_model::ReferenceValueKey::Storage(reference)
            )) if reference.view_origin == Some(expected)
        ) {
            return Err(Fault::new("original backing has a different layout"));
        }
        let origin = backing
            .pointer
            .reference_origin(0..8)
            .map_err(representation_fault)?
            .expect("a promised pointer has a complete original reference");
        let mut storage = backing
            .storage
            .try_borrow_mut()
            .map_err(|_| Fault::new("original backing custody is already borrowed"))?;
        let state = storage.take().expect("retained backing custody");
        match state {
            BackingStorage::Materialized(allocation) => {
                let valid = allocation.belongs_to(machine)
                    && allocation
                        .value
                        .reference
                        .allocation(self.domain(), |lifetime| lifetime.size)
                        .is_ok_and(|extent| extent == size.max(1))
                    && allocation.address().is_multiple_of(align.max(1));
                *storage = Some(BackingStorage::Materialized(allocation.clone()));
                if !valid {
                    return Err(Fault::new(
                        "original backing belongs to a different memory owner or layout",
                    ));
                }
                Ok((allocation, false))
            },
            BackingStorage::Reserved(reservation) => {
                match self.allocate_reserved(size, align, reservation, Some(origin)) {
                    Ok(allocation) => {
                        self.transact(|transaction| {
                            transaction
                                .state
                                .allocations
                                .get_mut(&allocation.reference.allocation)
                                .expect("new original allocation")
                                .origin = backing.origin;
                        });
                        let allocation = allocation.retain(machine);
                        *storage = Some(BackingStorage::Materialized(allocation.clone()));
                        Ok((allocation, true))
                    },
                    Err((failure, reservation)) => {
                        *storage = Some(BackingStorage::Reserved(reservation));
                        Err(failure.into_fault())
                    },
                }
            },
        }
    }
}

#[cfg(test)]
#[test]
fn placement_distinguishes_empty_objects_from_a_reused_block_at_the_same_address() {
    use jai_semantic_model::DataImageAllocationOrigin::{Borrowed, ImageOwned};
    let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
    let (base, prepared) = memory
        .domain()
        .prepare_image_allocations(8, 8, &[(0, 8)])
        .unwrap();
    prepared
        .commit(base, &Representation::initialized(&[0; 8]).unwrap())
        .unwrap();
    let mut prepared = memory
        .domain()
        .prepare_permanent_allocations(&[(base, 0), (base, 8), (base, 0)])
        .unwrap();
    let empty = prepared.reference(2).clone();
    let existing = prepared.reference(1).clone();
    prepared.describe(&empty, 1, Borrowed, None).unwrap();
    assert!(prepared.describe(&existing, 1, Borrowed, None).is_err());
    prepared.describe(&existing, 1, ImageOwned, None).unwrap();
    let references = prepared.publish();
    assert_ne!(references[0].value_key(), empty.value_key());
    assert_eq!(references[2].value_key(), empty.value_key());
    assert_eq!(
        empty
            .allocation(memory.domain(), |lifetime| lifetime.origin)
            .unwrap(),
        Borrowed
    );
}

//! Select one physical allocation's contents without letting an address-only
//! alias replace the runtime initializer, or two initializers disagree.

use super::*;

pub(super) enum AllocationObservation<'a> {
    Backing(&'a Representation<ReferenceInterpretation>),
    Definition(&'a MachineValue),
}

impl<'a> AllocationObservation<'a> {
    pub(super) fn value(&self) -> &'a Representation<ReferenceInterpretation> {
        match self {
            Self::Backing(value) => value,
            Self::Definition(value) => value.projection().representation(),
        }
    }
}

impl<'a> Capture<'a> {
    pub(super) fn select_global(
        &mut self,
        index: usize,
        symbol: &str,
        value: &'a MachineValue,
        storage: &StorageReference,
        owner: &MemoryDomain,
    ) -> Result<(), Fault> {
        let projection = value.projection();
        if projection.global_key().is_none()
            || storage.offset != 0
            || storage.allocation(owner, |a| a.size)? != value.byte_len() as u64
            || storage
                .static_symbol(owner)?
                .is_some_and(|name| name != symbol)
        {
            return Ok(());
        }
        if self.frozen[1].is_some_and(|graph| graph.value(storage).is_some()) {
            return Err(Fault::new(
                "live global root overlaps a prepared native observation",
            ));
        }
        if let Some(AllocationObservation::Definition(previous)) = self.snapshots.get(&index) {
            if !previous.retains_same_projection(value)
                && !agree(previous, value, owner, symbol, &mut self.shared_phases)?
            {
                return Err(Fault::new(format!(
                    "independently selected contents of global `{symbol}` disagree"
                )));
            }
        } else {
            self.snapshots
                .insert(index, AllocationObservation::Definition(value));
        }
        Ok(())
    }
}

fn agree(
    first: &MachineValue,
    second: &MachineValue,
    owner: &MemoryDomain,
    symbol: &str,
    phases: &mut SharedPhases,
) -> Result<bool, Fault> {
    fn typed_foreign(
        value: &MachineValue,
        owner: &MemoryDomain,
    ) -> Result<Option<Representation<ReferenceInterpretation>>, Fault> {
        let projection = value.projection();
        let observed = projection.representation();
        if !observed
            .has_foreign_origin(0..observed.len())
            .map_err(super::super::representation_fault)?
        {
            return Ok(None);
        }
        let mut part = observed
            .project(0..observed.len())
            .map_err(super::super::representation_fault)?;
        let mut layouts = jai_semantic_model::LayoutStore::new();
        let mut layout = ForeignLayout::new(projection.image(), &mut layouts, projection.ty())?;
        // SAFETY: this is a full observation of the original live global,
        // retained with its declared type and synchronized native-value read.
        unsafe {
            interpret_native_view(&mut layout, &mut part, owner)?;
        }
        Ok(Some(part))
    }
    let a = typed_foreign(first, owner)?;
    let b = typed_foreign(second, owner)?;
    let a = a
        .as_ref()
        .unwrap_or_else(|| first.projection().representation());
    let b = b
        .as_ref()
        .unwrap_or_else(|| second.projection().representation());
    same_contents(a, b, symbol, phases)
}

/// The two freezes are independent requests for runtime contents, not merely
/// references to the same address. Neither can replace the other's selection.
pub(super) fn reconcile_backing(
    compiler: &FrozenAllocation,
    prepared: &FrozenAllocation,
    phases: &mut SharedPhases,
) -> Result<(), Fault> {
    if let (
        FrozenAllocation::Bytes { domain: ad, alignment: aa, value: a, global_origin: ag },
        FrozenAllocation::Bytes { domain: bd, alignment: ba, value: b, global_origin: bg },
    ) = (compiler, prepared)
        && ad == bd && aa == ba && ag == bg
        // Native argument discovery accepts canonical lanes only. A Compiler
        // observation requiring later typed foreign interpretation cannot agree.
        && !a.has_foreign_origin(0..a.len()).map_err(super::super::representation_fault)?
        && same_contents(a, b, "shared native backing", phases)?
    {
        return Ok(());
    }
    Err(Fault::new(
        "Compiler and original argument disagree on shared native backing",
    ))
}

fn same_contents(
    a: &Representation<ReferenceInterpretation>,
    b: &Representation<ReferenceInterpretation>,
    symbol: &str,
    phases: &mut SharedPhases,
) -> Result<bool, Fault> {
    if !a.same_initialized_lanes(b) {
        return Ok(false);
    }
    let slots = a
        .reference_ranges()
        .map_err(super::super::representation_fault)?;
    if slots
        != b.reference_ranges()
            .map_err(super::super::representation_fault)?
    {
        return Ok(false);
    }
    for range in slots {
        let left = complete_image_reference(a, range.clone(), symbol)?;
        let right = complete_image_reference(b, range, symbol)?;
        if !same_edge(left, right)? {
            return Ok(false);
        }
        if let (ReferenceInterpretation::Storage(a), ReferenceInterpretation::Storage(b)) =
            (left, right)
            && a.carrier_align() != b.carrier_align()
        {
            let strongest = a.carrier_align().max(b.carrier_align());
            phases
                .0
                .entry((a.allocation, a.offset))
                .and_modify(|current| *current = (*current).max(strongest))
                .or_insert(strongest);
        }
    }
    Ok(true)
}

fn same_edge(
    left: &ReferenceInterpretation,
    right: &ReferenceInterpretation,
) -> Result<bool, Fault> {
    use ReferenceInterpretation as R;
    let same_storage = |a: &StorageReference, b: &StorageReference| {
        a.same_allocation(b) && a.value_key() == b.value_key()
    };
    Ok(match (left, right) {
        (R::Storage(a), R::Storage(b)) => same_storage(a, b),
        (R::Type(a), R::Type(b)) => {
            same_storage(&a.storage, &b.storage)
                && a.value.reference() == b.value.reference()
                && a.value.target() == b.value.target()
        },
        (R::Reflection(a), R::Reflection(b)) => {
            same_storage(&a.storage, &b.storage) && a.record == b.record && a.kind == b.kind
        },
        (R::Procedure(a), R::Procedure(b)) => {
            a.source_signature() == b.source_signature()
                && a.value_key() == b.value_key()
                && (std::sync::Arc::ptr_eq(a.product(), b.product())
                    || (a.product().identity() == b.product().identity()
                        && match (
                            a.product().relocation_certificate()?,
                            b.product().relocation_certificate()?,
                        ) {
                            (Some(a), Some(b)) => a.same_relocation_certificate(&b),
                            (None, None) => a.body() == b.body(),
                            _ => false,
                        }))
        },
        (R::ForeignProcedure(a), R::ForeignProcedure(b)) => a.same_binding(b),
        // None of these can authorize a native relocation. If identical, keep
        // the original encoder's located refusal, not an invented binding.
        _ => std::ptr::eq(left, right),
    })
}

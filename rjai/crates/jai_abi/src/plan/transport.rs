use std::collections::BTreeSet;

use jai_semantic_model::TypeId;

use super::coercion::DirectTransport;
use super::piece::{AbiByteRange, Alignment, TypedAbiLocation, TypedStackSlot, ValueLayout};
use crate::AbiError;

fn invalid(message: &'static str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndirectPurpose {
    Snapshot,
    DescriptorAlias,
    JaiOutput,
    CCallerCopy,
    CCallerCopyByVal,
}

impl IndirectPurpose {
    pub const fn requires_copy(self) -> bool {
        matches!(
            self,
            Self::Snapshot | Self::CCallerCopy | Self::CCallerCopyByVal
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndirectTransport {
    pointee: TypeId,
    layout: ValueLayout,
    pointer: TypedAbiLocation,
    purpose: IndirectPurpose,
    temporary_alignment: Option<Alignment>,
}

impl IndirectTransport {
    pub fn new(
        pointee: TypeId,
        layout: ValueLayout,
        pointer: TypedAbiLocation,
        purpose: IndirectPurpose,
        temporary_alignment: Option<Alignment>,
    ) -> Result<Self, AbiError> {
        if !pointer.is_pointer_input() {
            return Err(invalid(
                "indirect transport requires an input pointer location",
            ));
        }
        match (purpose.requires_copy(), temporary_alignment) {
            (true, Some(alignment)) if alignment.get() >= layout.alignment().get() => {},
            (true, _) => {
                return Err(invalid(
                    "caller-owned indirect copy must preserve source alignment",
                ));
            },
            (false, None) => {},
            (false, Some(_)) => {
                return Err(invalid("aliased or output storage has no temporary copy"));
            },
        }
        Ok(Self {
            pointee,
            layout,
            pointer,
            purpose,
            temporary_alignment,
        })
    }

    pub const fn pointee(&self) -> TypeId {
        self.pointee
    }

    pub const fn layout(&self) -> ValueLayout {
        self.layout
    }

    pub const fn pointer(&self) -> TypedAbiLocation {
        self.pointer
    }

    pub const fn purpose(&self) -> IndirectPurpose {
        self.purpose
    }

    pub const fn temporary_alignment(&self) -> Option<Alignment> {
        self.temporary_alignment
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ByValTransport {
    pointee: TypeId,
    layout: ValueLayout,
    stack: TypedStackSlot,
    copy_alignment: Alignment,
    transfers: Vec<AbiByteRange>,
}

impl ByValTransport {
    pub fn new(
        pointee: TypeId,
        layout: ValueLayout,
        stack: TypedStackSlot,
        copy_alignment: Alignment,
        transfers: Vec<AbiByteRange>,
    ) -> Result<Self, AbiError> {
        if copy_alignment.get() < layout.alignment().get()
            || stack.alignment().get() < layout.alignment().get()
            || stack.size().get() < layout.size()
        {
            return Err(invalid(
                "by-value stack copy does not satisfy its source layout",
            ));
        }
        if transfers.iter().any(|range| range.end() > layout.size())
            || (!transfers
                .array_windows()
                .all(|[first, second]| first.end() <= second.offset().get())
                && !super::disjoint_ranges(
                    transfers
                        .iter()
                        .map(|range| (range.offset().get(), range.end()))
                        .collect(),
                ))
        {
            return Err(invalid("by-value transfer range is invalid or duplicated"));
        }
        Ok(Self {
            pointee,
            layout,
            stack,
            copy_alignment,
            transfers,
        })
    }

    pub const fn pointee(&self) -> TypeId {
        self.pointee
    }

    pub const fn layout(&self) -> ValueLayout {
        self.layout
    }

    pub const fn stack(&self) -> TypedStackSlot {
        self.stack
    }

    pub const fn copy_alignment(&self) -> Alignment {
        self.copy_alignment
    }

    pub fn transfers(&self) -> &[AbiByteRange] {
        &self.transfers
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParameterTransport {
    Ignore,
    Direct(DirectTransport),
    ByValStack(ByValTransport),
    Indirect(IndirectTransport),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReturnPointerEcho {
    Void,
    EchoPointer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CResultTransport {
    result: TypeId,
    layout: ValueLayout,
    pointer: TypedAbiLocation,
    attribute_alignment: Alignment,
    pointer_echo: ReturnPointerEcho,
}

impl CResultTransport {
    pub fn new(
        result: TypeId,
        layout: ValueLayout,
        pointer: TypedAbiLocation,
        attribute_alignment: Alignment,
        pointer_echo: ReturnPointerEcho,
    ) -> Result<Self, AbiError> {
        if !pointer.is_pointer_input() || attribute_alignment.get() < layout.alignment().get() {
            return Err(invalid(
                "C result pointer does not satisfy its storage layout",
            ));
        }
        Ok(Self {
            result,
            layout,
            pointer,
            attribute_alignment,
            pointer_echo,
        })
    }

    pub const fn result(&self) -> TypeId {
        self.result
    }

    pub const fn layout(&self) -> ValueLayout {
        self.layout
    }

    pub const fn pointer(&self) -> TypedAbiLocation {
        self.pointer
    }

    pub const fn attribute_alignment(&self) -> Alignment {
        self.attribute_alignment
    }

    pub const fn pointer_echo(&self) -> ReturnPointerEcho {
        self.pointer_echo
    }
}

/// Jai destinations include empty aggregates, but exclude void markers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbiOutputSlot {
    result: TypeId,
    layout: ValueLayout,
    pointer: TypedAbiLocation,
}

impl AbiOutputSlot {
    pub fn new(
        result: TypeId,
        layout: ValueLayout,
        pointer: TypedAbiLocation,
    ) -> Result<Self, AbiError> {
        if !pointer.is_pointer_input() {
            return Err(invalid("Jai output destination must be an input pointer"));
        }
        Ok(Self {
            result,
            layout,
            pointer,
        })
    }

    pub const fn result(&self) -> TypeId {
        self.result
    }

    pub const fn layout(&self) -> ValueLayout {
        self.layout
    }

    pub const fn pointer(&self) -> TypedAbiLocation {
        self.pointer
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbiOutputSlots(Vec<AbiOutputSlot>);

impl AbiOutputSlots {
    pub fn new(slots: Vec<AbiOutputSlot>) -> Result<Self, AbiError> {
        if slots.is_empty() {
            return Err(invalid(
                "Jai output-slot result must retain at least one slot",
            ));
        }
        let mut destinations = BTreeSet::new();
        if slots.iter().any(|slot| !destinations.insert(slot.pointer)) {
            return Err(invalid("Jai results cannot share an output destination"));
        }
        Ok(Self(slots))
    }

    pub fn slots(&self) -> &[AbiOutputSlot] {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReturnTransport {
    /// No physical result. A Jai call can still have logical marker results.
    Void,
    Direct(DirectTransport),
    Indirect(CResultTransport),
    /// Two independent SSA scalars, in payload order. Neither a
    /// memory aggregate nor two pieces of the same logical value.
    JaiScalarPair([TypedAbiLocation; 2]),
    /// Dense payload destinations. Operand roles carry the logical ordinals.
    JaiOutputSlots(AbiOutputSlots),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::piece::{AbiPhysicalRegister, SysVGpr, SysVXmm};

    fn alignment(value: u64) -> Alignment {
        Alignment::new(value).unwrap()
    }

    fn pointer(index: u8) -> TypedAbiLocation {
        TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(index).unwrap()))
    }

    #[test]
    fn indirect_purposes_preserve_copy_and_alias_ownership() {
        let layout = ValueLayout::new(16, alignment(8));
        let snapshot = IndirectTransport::new(
            TypeId(1),
            layout,
            pointer(0),
            IndirectPurpose::Snapshot,
            Some(alignment(8)),
        )
        .unwrap();
        let alias = IndirectTransport::new(
            TypeId(1),
            layout,
            pointer(1),
            IndirectPurpose::DescriptorAlias,
            None,
        )
        .unwrap();
        assert!(snapshot.purpose().requires_copy());
        assert!(!alias.purpose().requires_copy());
        assert!(
            IndirectTransport::new(
                TypeId(1),
                layout,
                pointer(2),
                IndirectPurpose::Snapshot,
                None
            )
            .is_err()
        );
        assert!(
            IndirectTransport::new(
                TypeId(1),
                layout,
                TypedAbiLocation::Register(AbiPhysicalRegister::SysVXmm(SysVXmm::new(0).unwrap())),
                IndirectPurpose::DescriptorAlias,
                None,
            )
            .is_err()
        );
    }

    #[test]
    fn jai_output_slots_preserve_zero_sized_results_and_unique_pointers() {
        let slots = AbiOutputSlots::new(vec![
            AbiOutputSlot::new(TypeId(1), ValueLayout::new(0, alignment(1)), pointer(0)).unwrap(),
            AbiOutputSlot::new(TypeId(2), ValueLayout::new(8, alignment(8)), pointer(1)).unwrap(),
        ])
        .unwrap();
        assert_eq!(slots.slots().len(), 2);
        assert!(
            AbiOutputSlots::new(vec![
                AbiOutputSlot::new(TypeId(1), ValueLayout::new(8, alignment(8)), pointer(0))
                    .unwrap(),
                AbiOutputSlot::new(TypeId(2), ValueLayout::new(8, alignment(8)), pointer(0))
                    .unwrap(),
            ])
            .is_err()
        );
    }

    #[test]
    fn byval_transfers_preserve_unsorted_input_but_reject_overlap() {
        let layout = ValueLayout::new(8, alignment(8));
        let stack = TypedStackSlot::new(0, 8, 8).unwrap();
        let range = |start, size| AbiByteRange::within(start, size, 8).unwrap();
        let build = |ranges| ByValTransport::new(TypeId(1), layout, stack, alignment(8), ranges);
        let valid = vec![range(6, 2), range(0, 2), range(2, 4)];
        assert_eq!(build(valid.clone()).unwrap().transfers(), valid);
        assert!(build(vec![range(6, 2), range(0, 2), range(1, 4)]).is_err());
    }

    #[test]
    fn c_sret_alignment_and_byval_storage_are_checked() {
        let layout = ValueLayout::new(8, alignment(8));
        assert!(
            CResultTransport::new(
                TypeId(1),
                layout,
                pointer(0),
                alignment(4),
                ReturnPointerEcho::Void,
            )
            .is_err()
        );
        let stack = TypedStackSlot::new(0, 8, 8).unwrap();
        let transfers = vec![AbiByteRange::within(0, 8, 8).unwrap()];
        assert!(ByValTransport::new(TypeId(1), layout, stack, alignment(8), transfers).is_ok());
    }
}

//! An immutable per-call ABI plan, its physical operands and diagnostic text.

pub(crate) mod canonical;
mod coercion;
mod piece;
mod transport;
mod variadic;

pub use canonical::{CanonicalAbiPlan, TypedParameter, TypedValue, ValueKind};
pub use coercion::{
    CoercionField, CoercionLeaf, CoercionPart, CoercionPath, CoercionShape, DirectTransport,
};
pub use piece::{
    Aarch64V, Aarch64X, AbiByteRange, AbiPhysicalRegister, AbiPiece, AbiScalar, AbiSourceFragment,
    Alignment, ByteOffset, ByteSize, Count, Extension, IntegerWidth, ParameterIndex, RegisterClass,
    SysVGpr, SysVXmm, TypedAbiLocation, TypedStackSlot, ValueLayout, Win64Gpr, Win64Xmm,
};
pub(crate) use piece::{WIN64_ARGUMENT_POSITIONS, WIN64_SHADOW_BYTES, WIN64_SLOT_BYTES};
pub use transport::{
    AbiOutputSlot, AbiOutputSlots, ByValTransport, CResultTransport, IndirectPurpose,
    IndirectTransport, ParameterTransport, ReturnPointerEcho, ReturnTransport,
};
pub use variadic::{
    NativeVariadicTail, ParameterCount, SysVXmmCount, VariadicBuffer, VariadicBufferEntry,
    VariadicBufferEntryKind, VariadicTransport,
};

use crate::AbiError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbiPlan {
    canonical: Box<CanonicalAbiPlan>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AbiOperandRole {
    HiddenSret,
    Context,
    Parameter(usize),
    VariadicBuffer,
    /// Logical result ordinal, not the physical slot number.
    Result(usize),
}

impl AbiPlan {
    pub(crate) fn new_typed(plan: CanonicalAbiPlan) -> Self {
        Self {
            canonical: Box::new(plan),
        }
    }
    /// Immutable target-qualified transport decisions for this call.
    pub fn canonical(&self) -> &CanonicalAbiPlan {
        &self.canonical
    }
    pub fn operands(&self) -> impl Iterator<Item = AbiOperandRole> + '_ {
        self.canonical.operands()
    }
    pub fn print(&self) -> String {
        format!(
            "{:?} sret={}\n{:#?}",
            self.canonical.convention(),
            matches!(
                self.canonical.return_transport(),
                ReturnTransport::Indirect(_)
            ),
            self.canonical
        )
    }
}

/// Round a stack cursor or allocation to its ABI alignment without wrapping.
pub(crate) fn align_up(value: u64, alignment: u64) -> Result<u64, AbiError> {
    value
        .checked_next_multiple_of(alignment)
        .ok_or_else(|| AbiError::InvalidPlan("ABI alignment overflows".into()))
}

/// Fixed Darwin arguments occupy just their scalar storage. Generic
/// AAPCS64 and Darwin's anonymous arguments consume whole eightbytes.
pub(crate) fn arm64_scalar_slot(
    stack: &mut u64,
    layout: ValueLayout,
    packed: bool,
) -> Result<TypedStackSlot, AbiError> {
    let minimum = if packed { 1 } else { 8 };
    let alignment = layout.alignment().get().max(minimum);
    let size = layout.size().max(minimum);
    let offset = align_up(*stack, alignment)?;
    let slot = TypedStackSlot::new(offset, size, alignment)?;
    *stack = offset + size; // checked by TypedStackSlot
    Ok(slot)
}

/// The claimed ranges can arrive out of address order (e.g. result slots).
fn disjoint_ranges(mut ranges: Vec<(u64, u64)>) -> bool {
    ranges.sort_unstable();
    ranges
        .array_windows()
        .all(|[first, second]| first.1 <= second.0)
}

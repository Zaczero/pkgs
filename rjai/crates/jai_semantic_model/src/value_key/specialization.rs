use crate::{NormalizedValueKey, ProcedureSpecializationSlot};

/// An original formal slot and its complete normalized value, before naming.
/// The selected semantic/execution owner retains the value's resource custody.
#[derive(Clone, Copy, Debug)]
pub struct NormalizedSpecialization<'a> {
    pub slot: ProcedureSpecializationSlot,
    pub value: &'a NormalizedValueKey,
}

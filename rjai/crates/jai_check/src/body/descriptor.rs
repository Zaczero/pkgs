//! Builtin descriptor members, shared by projection and descriptor initialization.

use super::{InternPool, PlaceStep, SymId, TypeId, TypeView};

// Order is the initializer ordinal, not an offset into backing storage.
// Fixed arrays share the read names but have no descriptor initializer slots.
static SLOTS: [(PlaceStep, &[SymId]); 4] = [
    (PlaceStep::Count, &[SymId::COUNT]),
    (PlaceStep::Data, &[SymId::DATA]),
    (PlaceStep::Capacity, &[SymId::CAPACITY, SymId::ALLOCATED]),
    (PlaceStep::Allocator, &[SymId::ALLOCATOR]),
];

pub(super) const DYNAMIC_SLOTS: usize = SLOTS.len();

pub(super) fn slot_count(dynamic: bool) -> usize {
    slots(dynamic).len()
}

pub(super) fn element(view: TypeView) -> Option<TypeId> {
    match view {
        TypeView::String => Some(TypeId::U8),
        TypeView::Slice { elem }
        | TypeView::DynArray { elem }
        | TypeView::FixedArray { elem, .. } => Some(elem),
        _ => None,
    }
}

fn slots(dynamic: bool) -> &'static [(PlaceStep, &'static [SymId])] {
    if dynamic { &SLOTS } else { &SLOTS[..2] }
}

pub(super) fn ordinal(dynamic: bool, name: SymId) -> Option<usize> {
    slots(dynamic)
        .iter()
        .position(|(_, names)| names.contains(&name))
}

pub(super) fn step(ordinal: usize) -> PlaceStep {
    SLOTS[ordinal].0
}

pub(super) fn field_type<E>(
    pool: &InternPool,
    elem: TypeId,
    step: PlaceStep,
    allocator: impl FnOnce() -> Result<TypeId, E>,
) -> Result<TypeId, E> {
    Ok(match step {
        PlaceStep::Count | PlaceStep::Capacity => TypeId::S64,
        PlaceStep::Data => pool.intern_type(TypeView::Pointer { pointee: elem }),
        PlaceStep::Allocator => return allocator(),
        _ => unreachable!("descriptor storage step"),
    })
}

/// Advise from the same structural slots without requesting an Allocator fact
/// or checking an alternative expression. The caller has established a read.
pub(super) fn read_help(
    view: TypeView,
    name: SymId,
    expected: Option<TypeId>,
) -> Option<jai_core::DiagNote> {
    element(view)?;
    let inferred = expected.is_none_or(|ty| ty == TypeId::ANY);
    let numeric = inferred || expected == Some(TypeId::S64);
    let mut candidates = slots(matches!(view, TypeView::DynArray { .. }))
        .iter()
        .filter(|(step, _)| match step {
            PlaceStep::Count => {
                numeric
                    && !matches!(view, TypeView::FixedArray { len, .. } if len > i64::MAX as u64)
            },
            PlaceStep::Capacity => numeric,
            PlaceStep::Data => inferred,
            _ => false,
        });
    if name.as_str() == "length" {
        return candidates
            .any(|(step, _)| *step == PlaceStep::Count)
            .then(|| {
                jai_core::DiagNote::help(if view == TypeView::String {
                    "use `.count` for the number of bytes"
                } else {
                    "use `.count` for the number of elements"
                })
            });
    }
    super::diagnostics::member_spelling(
        name,
        candidates.flat_map(|(_, names)| names.iter().map(|name| name.as_str())),
    )
}

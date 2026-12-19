//! Target-aware semantic rules that neither resolve names nor execute effects.

use jai_intern::{ConstId, ConstView, ProcFlags, ProcId, ProcSigId, TypeId, TypeView};

use crate::{CheckWorld, Fact};

pub mod const_eval;
pub mod conversions;
pub mod generics;
pub mod ranking;

fn is_expansion(world: &dyn CheckWorld, proc: ProcId) -> bool {
    world
        .procedure_target(proc, None)
        .is_some_and(|(def, _)| world.expansion_modifier(def) == Some(true))
}

/// Bind the declaration's direct-only flag along with its constant identity.
/// Apply this to both the body slot and its lexical parameter scope: defaults
/// and detached type queries can read the latter without visiting the body.
/// The annotated interface (names and defaults) still belongs to the formal.
pub fn captured_parameter_type(world: &dyn CheckWorld, value: ConstId, ty: TypeId) -> TypeId {
    let pool = world.pool();
    if let TypeView::Procedure(sig) = pool.type_view(ty)
        && let ConstView::Proc(proc) = pool.const_view(value)
        && !pool.proc_sig(sig).flags.contains(ProcFlags::EXPAND)
        && is_expansion(world, proc)
    {
        let mut signature = pool.proc_sig(sig).clone();
        signature.flags |= ProcFlags::EXPAND;
        return pool.intern_type(TypeView::Procedure(pool.intern_proc_sig(&signature)));
    }
    ty
}

/// Direct dispatch can use a declaration even when storing a pointer cannot.
pub(crate) fn procedure_address_error(
    world: &dyn CheckWorld,
    signature: ProcSigId,
    proc: Option<ProcId>,
) -> Fact<Option<&'static str>> {
    let flags = world.pool().proc_sig(signature).flags;
    let expands =
        flags.contains(ProcFlags::EXPAND) || proc.is_some_and(|id| is_expansion(world, id));
    Ok(if expands {
        Some("#expand requires a direct call; it has no procedure address")
    } else if flags.contains(ProcFlags::INTRINSIC) {
        Some("#intrinsic requires a direct call; it has no procedure address")
    } else if flags.contains(ProcFlags::COMPILER) {
        if let Some(proc) = proc
            && world.compiler_output_has_body(proc)?
        {
            return Ok(None);
        }
        Some("#compiler operation has no callable body")
    } else {
        None
    })
}

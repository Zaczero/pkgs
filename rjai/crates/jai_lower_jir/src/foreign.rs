//! Adapt source-issued library authority without resolving by linker spelling.

use std::sync::Arc;

use jai_check::{DefId, FacetKey, HeaderKey};
use jai_semantic_model::{SelectedForeignLibrary, SelectedForeignProvider};

use crate::bridge::Bridge;
use crate::{Callable, ForeignProcedure, LowerError};

pub(crate) fn select(
    bridge: &mut Bridge<'_, '_>,
    def: DefId,
) -> Result<(ForeignProcedure, Option<Arc<SelectedForeignProvider>>), LowerError> {
    let facts = bridge.inputs.facts;
    let Some(Callable::Foreign(foreign)) = facts.callable(def) else {
        return Err(LowerError::MissingReadyFacet(FacetKey::Header(
            HeaderKey::Decl(def),
        )));
    };
    let Some(library) = &foreign.library else {
        return Ok((foreign, None));
    };
    let authority = facts
        .foreign_authority(def)
        .ok_or(LowerError::InvalidInput(
            "selected foreign library lacks source authority",
        ))?;
    let universe = bridge.universe();
    let library = SelectedForeignLibrary::select(
        universe,
        authority.library_provider,
        Arc::clone(authority.library_source),
        authority.specification.cloned(),
        library.clone(),
    )
    .map_err(|error| LowerError::Foreign(Box::new(error)))?;
    let signature = bridge.signature(foreign.signature)?;
    let provider = SelectedForeignProvider::select(
        universe,
        foreign.provider,
        authority.procedure_definition,
        Arc::clone(authority.procedure_source),
        signature,
        library,
        foreign.symbol.as_str(),
    )
    .map_err(|error| LowerError::Foreign(Box::new(error)))?;
    Ok((foreign, Some(provider)))
}

/// Recover only an explicit library reference issued for this declaration.
/// The workspace interns each source capture. A slot or link name alone is
/// not evidence that the checked header and library still own this address.
pub(crate) fn retained(
    bridge: &mut Bridge<'_, '_>,
    issued: &SelectedForeignProvider,
) -> Result<(jai_jir::NativeFunctionTarget, jai_semantic_model::TypeId), LowerError> {
    let stale =
        || LowerError::InvalidInput("retained foreign provider is not the selected declaration");
    let slot = issued.declaration().declaration_slot;
    if slot == u32::MAX {
        return Err(stale());
    }
    let (foreign, selected) = select(bridge, DefId::from_u32(slot))?;
    let selected = selected.ok_or_else(stale)?;
    if selected.definition() != issued.definition()
        || selected.callable_identity() != issued.callable_identity()
        || !Arc::ptr_eq(selected.source(), issued.source())
        || selected.symbol() != issued.symbol()
        || selected.library().declaration() != issued.library().declaration()
        || !Arc::ptr_eq(selected.library().source(), issued.library().source())
        || selected.library().identity() != issued.library().identity()
        || selected.library().specification() != issued.library().specification()
    {
        return Err(stale());
    }
    // Neither the compiler's loaded address nor its local signature IDs
    // belong in the native image. Both types come from the selected header.
    let ty = bridge.ty(bridge
        .inputs
        .pool
        .intern_type(jai_intern::TypeView::Procedure(foreign.signature)))?;
    let address = jai_jir::NativeForeignAddress {
        provider: foreign.provider,
        library: foreign.library,
        symbol: foreign.symbol,
        signature: selected.signature().clone(),
    };
    Ok((
        jai_jir::NativeFunctionTarget::External(Box::new(address)),
        ty,
    ))
}

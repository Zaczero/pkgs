//! Retained nominal Type meaning, independent of descriptor construction.

mod origin;

use jai_semantic_model::{
    SemanticInputError, SemanticInputReceipt, SemanticStoresImage, SemanticTypeReference,
    TargetSpec, TypeId,
};
pub use origin::{ExecutedTypeCall, ExecutedTypeValueOrigin};

/// A checked construction occurrence qualified by its actual producing family.
/// Neither a Type handle nor a storage offset identifies such a use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CheckedTypeLeaf {
    pub issuer: jai_semantic_model::OriginalResultIdentity,
    pub store_owner: jai_semantic_model::SemanticStoreOwnerId,
    pub source: jai_codetree::CodeSemanticOwner,
    /// Original expression slot within this bound source; opaque to the VM.
    pub expression_slot: u32,
}

/// The original immutable meaning of an executed Type value.
///
/// This retains the selected type/argument records and nominal identities, not
/// aggregate member content or a reflection graph. It grants no readable native
/// descriptor address. Execution and reflection placement retain that separate
/// capability at their memory owner.
#[derive(Clone, Debug)]
pub struct RetainedTypeValue {
    source: SemanticStoresImage,
    reference: SemanticTypeReference,
    selected: SemanticInputReceipt,
    target: TargetSpec,
    pub(crate) checked_leaf: Option<std::sync::Arc<CheckedTypeLeaf>>,
    origin: Option<std::sync::Arc<ExecutedTypeValueOrigin>>,
}

impl RetainedTypeValue {
    pub(crate) fn select(
        source: &SemanticStoresImage,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<Self, SemanticInputError> {
        let records = source.records();
        let reference = records
            .type_reference(ty)
            .ok_or(SemanticInputError::MissingType(ty))?;
        let mut selected = records.selected_values([ty], [])?;
        // Retain the canonical nominal associations of argument Types too.
        // `type_reference` reads identity only; it never reads member content.
        for selected_type in selected.type_ids() {
            records
                .type_reference(selected_type)
                .ok_or(SemanticInputError::MissingType(selected_type))?;
        }
        selected.merge_selected(&records.input_receipt())?;
        Ok(Self {
            source: source.clone(),
            reference,
            selected,
            target: *target,
            origin: None,
            checked_leaf: None,
        })
    }

    /// Owner-issued meaning, including the canonical aggregate association.
    pub fn reference(&self) -> SemanticTypeReference {
        self.reference
    }

    /// Actual executed input provenance, separate from nominal equality.
    ///
    /// Values without certified emitted provenance have no source association.
    /// In particular, descriptor placement is not evidence of an original use.
    pub fn execution_origin(&self) -> Option<&std::sync::Arc<ExecutedTypeValueOrigin>> {
        self.origin.as_ref()
    }

    /// Present only on the complete copied reference issued at checked placement.
    pub fn checked_leaf(&self) -> Option<CheckedTypeLeaf> {
        self.checked_leaf.as_deref().copied()
    }

    pub(crate) fn retain_execution_origin(
        &mut self,
        origin: std::sync::Arc<ExecutedTypeValueOrigin>,
    ) {
        self.origin.get_or_insert(origin);
    }

    pub fn described_type(&self) -> TypeId {
        self.reference.type_id()
    }

    /// Immutable backing for the selected own/enclosing argument closure.
    pub fn source_stores(&self) -> &SemanticStoresImage {
        &self.source
    }

    /// Nominal/value input admission; this does not claim reflection readiness.
    pub fn selected_inputs(&self) -> &SemanticInputReceipt {
        &self.selected
    }

    pub fn target(&self) -> &TargetSpec {
        &self.target
    }

    pub fn universe_id(&self) -> jai_semantic_model::SemanticUniverseId {
        self.source.universe_id()
    }
}

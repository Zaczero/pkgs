//! Type identity helpers shared by the verifiers.

use jai_semantic_model::{SemanticFingerprint, SemanticStoreOwnerId};

use super::*;

/// Type domain for one side of a callable boundary. A frozen image may
/// retain nominal records without selecting their physical definitions.
#[derive(Clone, Copy)]
pub enum CallableTypes<'a> {
    Frozen(&'a FrozenSemanticImage),
    /// An executable provider without a frozen image. The tables and all
    /// type IDs must come from the indicated store owner.
    Local {
        owner: SemanticStoreOwnerId,
        types: &'a TypeInterner,
        aggregates: &'a AggregateStore,
    },
}

impl<'a> CallableTypes<'a> {
    fn records(self) -> (SemanticStoreOwnerId, &'a TypeInterner) {
        match self {
            Self::Frozen(image) => (image.semantic_store_owner(), image.types()),
            Self::Local { owner, types, .. } => (owner, types),
        }
    }

    fn fingerprint(self, id: TypeId) -> Option<SemanticFingerprint> {
        match self {
            Self::Frozen(image) => image
                .source_stores()
                .image_records()
                .stable_type_fingerprint(id),
            Self::Local {
                types, aggregates, ..
            } => types.stable_fingerprint_with_aggregates(id, aggregates),
        }
    }

    /// Published IDs are immutable within one owner. A fork has its own ID
    /// namespace even when it inherits the same universe. Private types with
    /// no portable identity cannot establish a match between owners.
    pub fn matches(self, id: TypeId, other: Self, other_id: TypeId) -> bool {
        if id == other_id {
            let (owner, types) = self.records();
            let (other_owner, other_types) = other.records();
            if owner == other_owner {
                return types.get(id).is_some() && other_types.get(other_id).is_some();
            }
        }
        self.fingerprint(id)
            .is_some_and(|ty| other.fingerprint(other_id) == Some(ty))
    }
}

pub(crate) fn strip_distinct(types: &TypeInterner, mut ty: TypeId) -> Result<TypeId, VerifyError> {
    let mut seen = BTreeSet::new();
    while let Some(Type::Distinct { underlying, .. }) = types.get(ty) {
        if !seen.insert(ty) {
            return Err(type_shape(ty, None, VerifyTypeShapeReason::CyclicDistinct));
        }
        ty = *underlying;
    }
    Ok(ty)
}

pub(crate) fn same_type_or_distinct(types: &TypeInterner, left: TypeId, right: TypeId) -> bool {
    left == right
        || matches!((strip_distinct(types, left), strip_distinct(types, right)), (Ok(left), Ok(right)) if left == right)
}

/// Compare types by their persistent nominal identity rather than by the
/// interner handle used in one analysis universe.
pub fn same_semantic_type(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    left: TypeId,
    right: TypeId,
) -> bool {
    left == right
        || types
            .stable_fingerprint_with_aggregates(left, aggregates)
            .zip(types.stable_fingerprint_with_aggregates(right, aggregates))
            .is_some_and(|(left, right)| left == right)
}

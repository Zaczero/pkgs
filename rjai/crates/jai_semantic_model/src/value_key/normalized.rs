use super::{ReferenceValueKey, StorageValueKey};
use crate::{SemanticUniverseId, TargetSpec, TypeId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ValueKeyDomain {
    pub universe: SemanticUniverseId,
    pub target: TargetSpec,
}

/// Specialization compares complete destination storage after the
/// selected pure conversion, including copied padding and reference partitions.
/// The demand target does not change the original execution layout or custody.
/// Equal keys guarantee equal normalized value storage, not correlation with
/// reference objects in other values or formals. Cross-value fragment assembly
/// remains subject to the memory owner's conservative Mixed/Incomplete rules;
/// it is not part of specialization identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NormalizedValueKey<T = TypeId, R = ReferenceValueKey> {
    pub domain: ValueKeyDomain,
    pub ty: T,
    pub storage: StorageValueKey<R>,
}

impl<T, R> NormalizedValueKey<T, R> {
    /// Map inert semantic leaves without interpreting storage or recapturing it.
    /// The reference owner maps types nested in its capability identities.
    pub fn try_map<U, S, E>(
        &self,
        mut map_type: impl FnMut(&T) -> Result<U, E>,
        map_reference: impl FnMut(&R) -> Result<S, E>,
    ) -> Result<NormalizedValueKey<U, S>, E> {
        Ok(NormalizedValueKey {
            domain: self.domain,
            ty: map_type(&self.ty)?,
            storage: self.storage.try_map_references(map_reference)?,
        })
    }
}

impl<T: std::hash::Hash, R: std::hash::Hash> NormalizedValueKey<T, R> {
    /// A local lookup digest. Allocation and universe identities in this key
    /// are deliberately not portable artifact or linker identities.
    pub fn local_fingerprint(&self) -> crate::SemanticFingerprint {
        crate::fingerprint::local_fingerprint(b"jai-local-normalized-value-v1\0", self)
    }
}

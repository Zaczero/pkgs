use std::collections::BTreeMap;

use crate::{SemanticFingerprint, Type, TypeId, TypeInterner};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SignatureId(pub u32);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcedureSignature {
    pub id: SignatureId,
    pub type_id: TypeId,
    pub fingerprint: SemanticFingerprint,
}

/// Canonical session-local arena for callable signatures. The type interner
/// remains the owner of recursive type structure; this store gives procedure
/// analysis and later ABI/codegen passes a dedicated identity domain without
/// duplicating the signature representation.
#[derive(Clone, Debug, Default)]
pub struct SignatureStore {
    signatures: Vec<ProcedureSignature>,
    candidates: BTreeMap<[u8; 32], Vec<SignatureId>>,
}

impl SignatureStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_types(types: &TypeInterner) -> Self {
        let mut store = Self::new();
        for (id, ty) in types.iter() {
            if matches!(ty, Type::Procedure { .. }) {
                let _ = store.intern(types, id);
            }
        }
        store
    }

    pub fn intern(&mut self, types: &TypeInterner, type_id: TypeId) -> Option<SignatureId> {
        if !matches!(types.get(type_id), Some(Type::Procedure { .. })) {
            return None;
        }
        let fingerprint = types.stable_fingerprint(type_id)?;
        if let Some(candidates) = self.candidates.get(&fingerprint.0) {
            for candidate in candidates {
                let signature = &self.signatures[candidate.0 as usize];
                if types.get(signature.type_id) == types.get(type_id) {
                    return Some(*candidate);
                }
            }
        }
        let id = SignatureId(self.signatures.len() as u32);
        self.signatures.push(ProcedureSignature {
            id,
            type_id,
            fingerprint,
        });
        self.candidates.entry(fingerprint.0).or_default().push(id);
        Some(id)
    }

    pub fn get(&self, id: SignatureId) -> Option<&ProcedureSignature> {
        self.signatures.get(id.0 as usize)
    }
    pub fn len(&self) -> usize {
        self.signatures.len()
    }
    pub fn is_empty(&self) -> bool {
        self.signatures.is_empty()
    }

    /// Remove signatures interned after `len`, preserving the existing
    /// signature identity domain.
    pub fn truncate(&mut self, len: usize) {
        self.signatures.truncate(len);
        self.candidates.retain(|_, candidates| {
            candidates.retain(|id| id.0 < len as u32);
            !candidates.is_empty()
        });
    }

    pub fn find(&self, fingerprint: SemanticFingerprint) -> impl Iterator<Item = SignatureId> + '_ {
        self.candidates
            .get(&fingerprint.0)
            .into_iter()
            .flatten()
            .copied()
    }

    pub fn verify(&self, types: &TypeInterner) -> Result<(), String> {
        for (index, signature) in self.signatures.iter().enumerate() {
            let id = SignatureId(index as u32);
            if signature.id != id {
                return Err(format!("signature {index} has a non-canonical id"));
            }
            if !matches!(types.get(signature.type_id), Some(Type::Procedure { .. })) {
                return Err(format!(
                    "signature {index} does not reference a procedure type"
                ));
            }
            if types.stable_fingerprint(signature.type_id) != Some(signature.fingerprint) {
                return Err(format!("signature {index} fingerprint is stale"));
            }
            if !self
                .candidates
                .get(&signature.fingerprint.0)
                .is_some_and(|candidates| candidates.contains(&id))
            {
                return Err(format!(
                    "signature {index} is missing from its fingerprint bucket"
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PrimitiveType;

    #[test]
    fn signatures_are_deduplicated_by_structural_fingerprint() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let first = crate::test_support::procedure_type(
                &mut types,
                Some(("value", PrimitiveType::S32)),
                PrimitiveType::S64,
            );
            let second = crate::test_support::procedure_type(
                &mut types,
                Some(("value", PrimitiveType::S32)),
                PrimitiveType::S64,
            );
            let primitive = types.intern(Type::Primitive(PrimitiveType::U8));
            let mut signatures = SignatureStore::new();
            assert_eq!(
                signatures.intern(&types, first),
                signatures.intern(&types, second)
            );
            assert!(signatures.intern(&types, primitive).is_none());
            assert_eq!(signatures.len(), 1);
            signatures.verify(&types).unwrap();
        });
    }

    #[test]
    fn equivalent_signature_stores_publish_equal_persistent_identity() {
        jai_base::run_on_compiler_stack(|| {
            let mut first_types = TypeInterner::new();
            let first_type =
                crate::test_support::procedure_type(&mut first_types, None, PrimitiveType::Bool);
            let first = SignatureStore::from_types(&first_types);
            let mut second_types = TypeInterner::new();
            second_types.intern(Type::Primitive(PrimitiveType::U128));
            let second_type =
                crate::test_support::procedure_type(&mut second_types, None, PrimitiveType::Bool);
            let second = SignatureStore::from_types(&second_types);
            let first_id = first
                .find(first_types.stable_fingerprint(first_type).unwrap())
                .next()
                .unwrap();
            let second_id = second
                .find(second_types.stable_fingerprint(second_type).unwrap())
                .next()
                .unwrap();
            assert_eq!(
                first.get(first_id).unwrap().fingerprint,
                second.get(second_id).unwrap().fingerprint
            );
        });
    }
}

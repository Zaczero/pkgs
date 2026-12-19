use std::collections::BTreeSet;
use std::sync::Arc;

use crate::{ConstId, GenericParameterId, NormalizedValueKey, SemanticFingerprint, TypeId};

/// The semantic owner of one substitution entry. Generic parameters are
/// identified by their declaration identity; baked parameters additionally
/// carry the procedure owner because their ordinal is only meaningful there.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SubstitutionKey {
    Generic(GenericParameterId),
    Baked {
        owner: SemanticFingerprint,
        ordinal: u32,
    },
}

/// Type inference binds templates without demanding a value representation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SubstitutionValue {
    Type(TypeId),
    Value(NormalizedSubstitutionValue),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubstitutionRepresentation {
    Type(TypeId),
    Constant(ConstId),
    ProcedureLiteral(SemanticFingerprint),
    Retained,
}

impl SubstitutionValue {
    pub fn representation(&self) -> SubstitutionRepresentation {
        match self {
            Self::Type(ty) => SubstitutionRepresentation::Type(*ty),
            Self::Value(value) => value.representation(),
        }
    }

    pub fn constant(&self) -> Option<ConstId> {
        match self.representation() {
            SubstitutionRepresentation::Constant(value) => Some(value),
            _ => None,
        }
    }

    pub fn type_value(&self) -> Option<TypeId> {
        match self.representation() {
            SubstitutionRepresentation::Type(ty) => Some(ty),
            _ => None,
        }
    }

    pub fn local_types(&self) -> impl Iterator<Item = TypeId> {
        match self {
            Self::Type(ty) => [Some(*ty), None],
            Self::Value(value) => [Some(value.identity().ty), self.type_value()],
        }
        .into_iter()
        .flatten()
    }
}

/// Value arguments carry the original source owner's normalized
/// identity through aggregate defaults, nested applications and substitution.
/// A local projection never supplies or replaces that identity.
#[derive(Clone, Debug)]
pub struct NormalizedSubstitutionValue {
    identity: Arc<NormalizedValueKey>,
    representation: SubstitutionRepresentation,
}

impl NormalizedSubstitutionValue {
    /// The source value owner supplies the projection after its selected
    /// normalization. This boundary does not normalize or interpret constants.
    pub fn from_normalized_input(
        identity: Arc<NormalizedValueKey>,
        representation: SubstitutionRepresentation,
    ) -> Self {
        Self {
            identity,
            representation,
        }
    }

    pub fn identity(&self) -> &Arc<NormalizedValueKey> {
        &self.identity
    }

    pub fn representation(&self) -> SubstitutionRepresentation {
        self.representation
    }

    pub fn local_types(&self) -> impl Iterator<Item = TypeId> {
        [Some(self.identity.ty), match self.representation {
            SubstitutionRepresentation::Type(ty) => Some(ty),
            _ => None,
        }]
        .into_iter()
        .flatten()
    }

    pub fn constant(&self) -> Option<ConstId> {
        match self.representation {
            SubstitutionRepresentation::Constant(value) => Some(value),
            _ => None,
        }
    }
}

impl PartialEq for NormalizedSubstitutionValue {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
    }
}

impl Eq for NormalizedSubstitutionValue {}

impl PartialOrd for NormalizedSubstitutionValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NormalizedSubstitutionValue {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.identity.cmp(&other.identity)
    }
}

impl std::hash::Hash for NormalizedSubstitutionValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.identity.hash(state);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubstitutionEntry<V = SubstitutionValue> {
    pub key: SubstitutionKey,
    pub value: V,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SubstitutionError {
    DuplicateKey(SubstitutionKey),
    /// Two selected environments bind the same parameter to different values.
    ConflictingValue(SubstitutionKey),
}

/// An immutable, canonical collection of typed generic bindings.
///
/// Construction consumes the candidate entries and sorts them by semantic
/// key. Callers can therefore compare substitutions without depending on the
/// order in which inference discovered their values, while the values still
/// retain the source interner IDs needed by semantic lowering.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Substitution<V = SubstitutionValue> {
    entries: Vec<SubstitutionEntry<V>>,
}

impl<V> Substitution<V> {
    pub fn new(mut entries: Vec<SubstitutionEntry<V>>) -> Result<Self, SubstitutionError> {
        Substitution::<SubstitutionValue>::validate_keys(
            &entries.iter().map(|entry| entry.key).collect::<Vec<_>>(),
        )?;
        entries.sort_by_key(|entry| entry.key);
        Ok(Self { entries })
    }

    pub fn entries(&self) -> &[SubstitutionEntry<V>] {
        &self.entries
    }
    pub fn iter(&self) -> impl Iterator<Item = &SubstitutionEntry<V>> {
        self.entries.iter()
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Compose selected environments without depending on their discovery order.
    ///
    /// Equal bindings occur once, retaining the left-hand value and its custody.
    /// A conflicting binding refuses the entire composition; neither input changes.
    pub fn merge(&self, other: &Self) -> Result<Self, SubstitutionError>
    where
        V: Clone + PartialEq,
    {
        let mut entries = self.entries.clone();
        for entry in &other.entries {
            match entries.binary_search_by_key(&entry.key, |entry| entry.key) {
                Ok(index) if entries[index].value != entry.value => {
                    return Err(SubstitutionError::ConflictingValue(entry.key));
                },
                Ok(_) => {},
                Err(index) => entries.insert(index, entry.clone()),
            }
        }
        Ok(Self { entries })
    }

    pub fn get(&self, key: &SubstitutionKey) -> Option<V>
    where
        V: Clone,
    {
        self.entries
            .binary_search_by_key(key, |entry| entry.key)
            .ok()
            .map(|index| self.entries[index].value.clone())
    }
}

impl<V> Default for Substitution<V> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl Substitution {
    /// Validate the only fallible part of substitution construction without
    /// sorting or inspecting interner-owned values.
    pub fn validate_keys(keys: &[SubstitutionKey]) -> Result<(), SubstitutionError> {
        let mut seen = BTreeSet::new();
        for key in keys {
            if !seen.insert(*key) {
                return Err(SubstitutionError::DuplicateKey(*key));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substitutions_are_typed_and_canonical() {
        jai_base::run_on_compiler_stack(|| {
            let generic = GenericParameterId([1; 32]);
            let owner = SemanticFingerprint([2; 32]);
            let mut types = crate::TypeInterner::new();
            let scalar = types.intern(crate::Type::Primitive(crate::PrimitiveType::U8));
            let domain = crate::ValueKeyDomain {
                universe: crate::SemanticUniverseId::fresh(),
                target: crate::TargetSpec::of(crate::Target::LinuxX64),
            };
            let constant_value = |value: u8| {
                SubstitutionValue::Value(NormalizedSubstitutionValue::from_normalized_input(
                    Arc::new(NormalizedValueKey {
                        domain,
                        ty: scalar,
                        storage: crate::StorageValueKey::new(
                            [crate::StorageKeyRun::Bytes(vec![value])],
                            &[],
                        )
                        .unwrap(),
                    }),
                    SubstitutionRepresentation::Constant(ConstId::Interned(value.into())),
                ))
            };
            let first = Substitution::new(vec![
                SubstitutionEntry {
                    key: SubstitutionKey::Baked { owner, ordinal: 3 },
                    value: constant_value(4),
                },
                SubstitutionEntry {
                    key: SubstitutionKey::Generic(generic),
                    value: SubstitutionValue::Type(TypeId(5)),
                },
            ])
            .unwrap();
            let second = Substitution::new(vec![
                SubstitutionEntry {
                    key: SubstitutionKey::Generic(generic),
                    value: SubstitutionValue::Type(TypeId(5)),
                },
                SubstitutionEntry {
                    key: SubstitutionKey::Baked { owner, ordinal: 3 },
                    value: constant_value(4),
                },
            ])
            .unwrap();
            assert_eq!(first, second);
            assert_eq!(first.merge(&second).unwrap(), first);
            let nested_key = SubstitutionKey::Generic(GenericParameterId([3; 32]));
            let nested = Substitution::new(vec![SubstitutionEntry {
                key: nested_key,
                value: SubstitutionValue::Type(TypeId(7)),
            }])
            .unwrap();
            let composed = first.merge(&nested).unwrap();
            assert_eq!(composed.len(), 3);
            assert_eq!(
                composed.get(&nested_key),
                Some(SubstitutionValue::Type(TypeId(7)))
            );
            assert_eq!(composed, nested.merge(&first).unwrap());
            assert_eq!(
                first.len(),
                2,
                "composition leaves the original selection immutable"
            );
            let conflicting = Substitution::new(vec![SubstitutionEntry {
                key: SubstitutionKey::Generic(generic),
                value: SubstitutionValue::Type(TypeId(6)),
            }])
            .unwrap();
            assert_eq!(
                first.merge(&conflicting),
                Err(SubstitutionError::ConflictingValue(
                    SubstitutionKey::Generic(generic)
                ))
            );
            assert_eq!(
                conflicting.merge(&first),
                Err(SubstitutionError::ConflictingValue(
                    SubstitutionKey::Generic(generic)
                ))
            );
            assert_eq!(
                first.get(&SubstitutionKey::Generic(generic)),
                Some(SubstitutionValue::Type(TypeId(5)))
            );
            assert_ne!(SubstitutionValue::Type(TypeId(5)), constant_value(5));
            assert!(matches!(
                Substitution::new(vec![
                    SubstitutionEntry {
                        key: SubstitutionKey::Generic(generic),
                        value: SubstitutionValue::Type(TypeId(5))
                    },
                    SubstitutionEntry {
                        key: SubstitutionKey::Generic(generic),
                        value: SubstitutionValue::Type(TypeId(6))
                    },
                ]),
                Err(SubstitutionError::DuplicateKey(SubstitutionKey::Generic(_)))
            ));
        });
    }
}

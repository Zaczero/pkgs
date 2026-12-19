//! Type identities derived from structure: the compact session fingerprint and the
//! persistent semantic fingerprint.

use std::collections::{BTreeMap, BTreeSet};

use jai_base::Fnv64;

use crate::{
    AggregateArgument, AggregateId, AggregateStore, ConstId, ConstantValue, MAX_TYPE_NESTING,
    ProcedureSpecializationSlot, ProcedureSpecializationValue, SemanticRecords, Type, TypeId,
    TypeInfoId, TypeInterner,
};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypeFingerprint(pub u64);

/// Persistent semantic identity. Unlike session-local `TypeId` or the legacy
/// compact `TypeFingerprint`, this digest is suitable for cache keys and
/// cross-unit publication because it contains canonical type structure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticFingerprint(pub [u8; 32]);

pub(crate) fn local_fingerprint<T: std::hash::Hash>(
    domain: &[u8],
    value: &T,
) -> SemanticFingerprint {
    struct KeyHasher(blake3::Hasher);

    impl std::hash::Hasher for KeyHasher {
        fn finish(&self) -> u64 {
            let hash = self.0.finalize();
            u64::from_le_bytes(hash.as_bytes()[..8].try_into().unwrap())
        }

        fn write(&mut self, bytes: &[u8]) {
            self.0.update(bytes);
        }
    }

    let mut hasher = KeyHasher(blake3::Hasher::new());
    hasher.0.update(domain);
    value.hash(&mut hasher);
    SemanticFingerprint(*hasher.0.finalize().as_bytes())
}

pub(crate) struct CountingHasher {
    hasher: blake3::Hasher,
    bytes: u64,
    enabled: bool,
}

impl CountingHasher {
    pub(crate) fn new() -> Self {
        Self {
            hasher: blake3::Hasher::new(),
            bytes: 0,
            enabled: jai_base::BuildCounters::is_active(),
        }
    }

    pub(crate) fn update(&mut self, bytes: &[u8]) {
        if self.enabled {
            self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        }
        self.hasher.update(bytes);
    }

    pub(crate) fn add_nested_bytes(&mut self, bytes: u64) {
        if self.enabled {
            self.bytes = self.bytes.saturating_add(bytes);
        }
    }

    pub(crate) fn finalize(self) -> ([u8; 32], u64) {
        (*self.hasher.finalize().as_bytes(), self.bytes)
    }
}

/// One encoder writes either ordinary naming hashes or complete exact material.
enum TypeIdentityWriter {
    Fingerprint(Box<CountingHasher>),
    Material(Vec<u8>),
}

enum TypeIdentityProjection {
    Fingerprint { digest: [u8; 32], hashed_bytes: u64 },
    Material(Vec<u8>),
}

impl TypeIdentityWriter {
    fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Fingerprint(hasher) => hasher.update(bytes),
            Self::Material(material) => material.extend_from_slice(bytes),
        }
    }

    fn length_prefixed(&mut self, bytes: &[u8]) {
        self.update(&(bytes.len() as u64).to_le_bytes());
        self.update(bytes);
    }

    fn add_nested_bytes(&mut self, bytes: u64) {
        if let Self::Fingerprint(hasher) = self {
            hasher.add_nested_bytes(bytes);
        }
    }

    fn finish(self) -> TypeIdentityProjection {
        match self {
            Self::Fingerprint(hasher) => {
                let (digest, hashed_bytes) = hasher.finalize();
                TypeIdentityProjection::Fingerprint {
                    digest,
                    hashed_bytes,
                }
            },
            Self::Material(material) => TypeIdentityProjection::Material(material),
        }
    }
}

/// An owner-projected leaf in structural type identity.
pub enum TypeIdentityLeaf<'a> {
    /// An actual normalized generic or baked value in this type.
    Value(TypeValueLeaf<'a>),
    /// Actual nominal authority selected for an aggregate or distinct type.
    Nominal(TypeNominalLeaf<'a>),
    /// A legacy aggregate constant whose selected source must project it.
    Constant(AggregateConstantLeaf<'a>),
}

/// A nominal source and its structural route in the selected type image.
#[derive(Clone, Copy, Debug)]
pub struct TypeNominalLeaf<'a> {
    /// The actual source-issued nominal identity.
    pub identity: crate::NominalDefinitionIdentity,
    /// Ordinary type edges traversed within this selected type.
    pub type_path: &'a [TypeProjectionStep],
}

/// A structural aggregate argument in the retained selected type image.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateArgumentSite {
    /// Aggregate definition whose formal owns this argument.
    pub definition: AggregateId,
    /// Position in that definition's selected argument list.
    pub argument: usize,
}

/// The selected-image site of a normalized value nested in a type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypeValueSite {
    /// An aggregate's value argument.
    Aggregate(AggregateArgumentSite),
    /// A procedure's specialized value slot.
    Procedure {
        /// Procedure type in the retained selected image.
        ty: TypeId,
        /// Source-selected specialization slot.
        slot: ProcedureSpecializationSlot,
    },
}

/// A structural type edge in the selected image.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypeChildRole {
    /// The base application of a dependent member.
    DependentApplication,
    /// A pointer's pointee.
    PointerPointee,
    /// An array's element.
    ArrayElement,
    /// Position of a type-valued aggregate argument within the selected parent.
    /// The parent selection carries nominal authority; its template/instance
    /// identity is not part of the structural route through that selection.
    AggregateArgument(usize),
    /// Element of a declaration's variadic Type argument.
    AggregatePackElement { argument: usize, element: usize },
    /// A distinct type's underlying type.
    DistinctUnderlying,
    /// A procedure parameter type.
    ProcedureParameter(usize),
    /// A procedure result type.
    ProcedureReturn(usize),
    /// A generic parameter's own type.
    GenericParameter(usize),
    /// A member of a generic parameter's type-set restriction.
    GenericTypeSet { parameter: usize, member: usize },
    /// A type-valued procedure specialization.
    ProcedureSpecialization(ProcedureSpecializationSlot),
}

/// One structural step on the way from a selected root to a nested value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypeProjectionStep {
    /// An ordinary type child, interpreted in the retained image.
    Child { parent: TypeId, role: TypeChildRole },
    /// A value contained by the current type.
    Value(TypeValueSite),
}

/// A normalized value and the actual structural site selecting it.
#[derive(Clone, Copy, Debug)]
pub struct TypeValueLeaf<'a> {
    /// Ordinary type edges traversed within this selected type.
    pub type_path: &'a [TypeProjectionStep],
    /// Position in the retained selected type image.
    pub site: TypeValueSite,
    /// Actual normalized value at that position.
    pub value: &'a std::sync::Arc<crate::NormalizedValueKey>,
}

/// A nested value and its complete path from the selected root type.
#[derive(Clone, Copy, Debug)]
pub struct SelectedTypeValue<'a> {
    /// Structural route through selected type-value occurrences.
    pub path: &'a [TypeProjectionStep],
    /// Actual normalized value at the end of that route.
    pub value: &'a std::sync::Arc<crate::NormalizedValueKey>,
}

/// An aggregate's actual constant argument in its selected semantic image.
#[derive(Clone, Copy, Debug)]
pub struct AggregateConstantLeaf<'a> {
    /// Ordinary type edges traversed within this selected type.
    pub type_path: &'a [TypeProjectionStep],
    /// Structural site of the selected argument.
    pub site: AggregateArgumentSite,
    /// Original value, before any owner-side normalization.
    pub value: &'a ConstantValue,
}

enum TypeProjectionMode<'a> {
    Fingerprint(&'a mut dyn FnMut(&crate::NormalizedValueKey) -> Option<Vec<u8>>),
    Exact {
        project: &'a mut dyn for<'value> FnMut(TypeIdentityLeaf<'value>) -> Option<Vec<u8>>,
        path: Vec<TypeProjectionStep>,
    },
}

impl TypeProjectionMode<'_> {
    #[cfg(test)]
    fn exact_with<'a>(
        project: &'a mut dyn for<'value> FnMut(TypeIdentityLeaf<'value>) -> Option<Vec<u8>>,
    ) -> TypeProjectionMode<'a> {
        TypeProjectionMode::Exact {
            project,
            path: Vec::new(),
        }
    }

    fn exact(&self) -> bool {
        matches!(self, Self::Exact { .. })
    }

    fn value(
        &mut self,
        site: TypeValueSite,
        value: &std::sync::Arc<crate::NormalizedValueKey>,
    ) -> Option<Vec<u8>> {
        match self {
            Self::Fingerprint(project) => project(value.as_ref()),
            Self::Exact { project, path } => project(TypeIdentityLeaf::Value(TypeValueLeaf {
                type_path: path,
                site,
                value,
            })),
        }
    }

    fn nominal(&mut self, source: crate::NominalDefinitionIdentity) -> Option<Vec<u8>> {
        match self {
            Self::Exact { project, path } => project(TypeIdentityLeaf::Nominal(TypeNominalLeaf {
                identity: source,
                type_path: path,
            })),
            Self::Fingerprint(_) => {
                unreachable!("ordinary fingerprints use their established naming leaf")
            },
        }
    }

    fn constant(&mut self, site: AggregateArgumentSite, value: &ConstantValue) -> Option<Vec<u8>> {
        match self {
            Self::Exact { project, path } => {
                project(TypeIdentityLeaf::Constant(AggregateConstantLeaf {
                    type_path: path,
                    site,
                    value,
                }))
            },
            Self::Fingerprint(_) => {
                unreachable!("ordinary fingerprints use their established constant encoder")
            },
        }
    }
}

impl SemanticFingerprint {
    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    pub fn to_hex(&self) -> jai_base::Hex<'_> {
        jai_base::Hex::new(&self.0)
    }
}

impl TypeInterner {
    pub fn fingerprint(&self, id: TypeId) -> Option<TypeFingerprint> {
        self.get(id)?;
        Some(TypeFingerprint(self.fingerprint_inner(
            id,
            &mut BTreeSet::new(),
            0,
        )?))
    }

    fn fingerprint_inner(
        &self,
        id: TypeId,
        visiting: &mut BTreeSet<TypeId>,
        depth: usize,
    ) -> Option<u64> {
        if depth > MAX_TYPE_NESTING {
            return None;
        }
        // Pointer knots fingerprint their nominal birth without recurring. Keep
        // the digest total for malformed structural edges from other sources.
        const CYCLE: u64 = 0x6379_636C_655F_7479;
        if !visiting.insert(id) {
            return Some(CYCLE);
        }
        let mut exceeded = false;
        let result = self.get(id).map(|ty| {
            fingerprint_type(ty, |child| {
                let _ = self.get(child)?;
                let result = self.fingerprint_inner(child, visiting, depth + 1);
                exceeded |= result.is_none();
                result
            })
        });
        visiting.remove(&id);
        if exceeded { None } else { result }
    }

    pub fn stable_fingerprint(&self, id: TypeId) -> Option<SemanticFingerprint> {
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintCalls, 1);
        let mut visiting = BTreeMap::new();
        let result = TypeFingerprintGraph::Interner(self).stable_fingerprint_inner(
            id,
            &mut visiting,
            0,
            None,
        );
        if let Some((_, hashed_bytes)) = result {
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::FingerprintBytesHashed,
                hashed_bytes,
            );
        }
        result.map(|(fingerprint, _)| SemanticFingerprint(fingerprint))
    }

    /// Compute a persistent type identity using definition provenance from the
    /// aggregate store. Aggregate types deliberately fail through
    /// `stable_fingerprint`; semantic boundaries must use this variant so a
    /// local AggregateId never becomes durable identity.
    pub fn stable_fingerprint_with_aggregates(
        &self,
        id: TypeId,
        aggregates: &AggregateStore,
    ) -> Option<SemanticFingerprint> {
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintCalls, 1);
        let mut visiting = BTreeMap::new();
        let result = TypeFingerprintGraph::Interner(self).stable_fingerprint_inner(
            id,
            &mut visiting,
            0,
            Some(aggregates),
        );
        if let Some((_, hashed_bytes)) = result {
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::FingerprintBytesHashed,
                hashed_bytes,
            );
        }
        result.map(|(fingerprint, _)| SemanticFingerprint(fingerprint))
    }
}

enum TypeFingerprintGraph<'a> {
    Interner(&'a TypeInterner),
    Records(&'a SemanticRecords<'a>),
    Image(&'a crate::SemanticImageRecords<'a>),
}

impl crate::OutputProjectionBuilder {
    /// Project a selected type and its nested values through this output owner.
    ///
    /// Nominal and reference leaves are interpreted by their actual selected
    /// owners. Nested values share this graph correspondence. A refusal keeps
    /// its payload and rolls back all tentative output and correspondences.
    /// The nominal callback receives its complete structural route from the
    /// selected root. The reference callback receives the particular nested
    /// normalized value and route that contain that reference. These routes
    /// are selectors in `records`, not portable identities.
    ///
    /// # Errors
    ///
    /// Returns the original leaf refusal, a missing selected type or allocation,
    /// or a target mismatch without changing this output.
    pub fn type_identity_bytes<E>(
        &mut self,
        records: &crate::SemanticImageRecords<'_>,
        ty: TypeId,
        nominal: &impl Fn(
            &mut crate::OutputProjectionBuilder,
            crate::NominalDefinitionIdentity,
            &[TypeProjectionStep],
        ) -> Result<Vec<u8>, E>,
        constant: &impl for<'value, 'constant> Fn(
            Option<SelectedTypeValue<'value>>,
            &mut crate::OutputProjectionBuilder,
            AggregateConstantLeaf<'constant>,
        ) -> Result<Vec<u8>, E>,
        reference: &impl for<'value> Fn(
            SelectedTypeValue<'value>,
            &mut crate::OutputProjectionBuilder,
            usize,
            &crate::ReferenceValueKey,
        ) -> Result<crate::OutputReference, E>,
    ) -> Result<Vec<u8>, TypeOutputProjectionError<E>> {
        self.transaction(|output| {
            records.project_output_type_inner(output, ty, None, nominal, constant, reference)
        })
    }
}

impl crate::SemanticImageRecords<'_> {
    fn project_output_type_inner<E>(
        &self,
        output: &mut crate::OutputProjectionBuilder,
        ty: TypeId,
        selected_value: Option<SelectedTypeValue<'_>>,
        nominal: &impl Fn(
            &mut crate::OutputProjectionBuilder,
            crate::NominalDefinitionIdentity,
            &[TypeProjectionStep],
        ) -> Result<Vec<u8>, E>,
        constant: &impl for<'value, 'constant> Fn(
            Option<SelectedTypeValue<'value>>,
            &mut crate::OutputProjectionBuilder,
            AggregateConstantLeaf<'constant>,
        ) -> Result<Vec<u8>, E>,
        reference: &impl for<'value> Fn(
            SelectedTypeValue<'value>,
            &mut crate::OutputProjectionBuilder,
            usize,
            &crate::ReferenceValueKey,
        ) -> Result<crate::OutputReference, E>,
    ) -> Result<Vec<u8>, TypeOutputProjectionError<E>> {
        let mut refusal = None;
        let material = self.type_identity_material(ty, |leaf| match leaf {
            TypeIdentityLeaf::Nominal(leaf) => {
                let mut path =
                    selected_value.map_or_else(Vec::new, |selected| selected.path.to_vec());
                path.extend_from_slice(leaf.type_path);
                nominal(output, leaf.identity, &path)
                    .map_err(|cause| {
                        refusal = Some(TypeOutputProjectionError::Nominal {
                            value: selected_value
                                .map(|selected| std::sync::Arc::clone(selected.value)),
                            path,
                            cause,
                        });
                    })
                    .ok()
            },
            TypeIdentityLeaf::Constant(value) => constant(selected_value, output, value)
                .map_err(|cause| {
                    let mut path =
                        selected_value.map_or_else(Vec::new, |selected| selected.path.to_vec());
                    path.extend_from_slice(value.type_path);
                    refusal = Some(TypeOutputProjectionError::Constant {
                        value: selected_value.map(|selected| std::sync::Arc::clone(selected.value)),
                        path,
                        cause,
                    });
                })
                .ok(),
            TypeIdentityLeaf::Value(leaf) => {
                let mut path =
                    selected_value.map_or_else(Vec::new, |selected| selected.path.to_vec());
                path.extend_from_slice(leaf.type_path);
                path.push(TypeProjectionStep::Value(leaf.site));
                let value_key = leaf.value;
                let selected = SelectedTypeValue {
                    path: &path,
                    value: value_key,
                };
                output
                    .value_identity_bytes(
                        value_key,
                        |output, ty| {
                            self.project_output_type_inner(
                                output,
                                *ty,
                                Some(selected),
                                nominal,
                                constant,
                                reference,
                            )
                        },
                        |output, group, value| {
                            reference(selected, output, group, value)
                                .map_err(TypeOutputProjectionError::Leaf)
                        },
                    )
                    .map_err(|cause| {
                        refusal = Some(match cause {
                            crate::ValueProjectionError::Type(
                                TypeOutputProjectionError::MissingType(ty),
                            ) => TypeOutputProjectionError::MissingNestedType {
                                value: std::sync::Arc::clone(value_key),
                                path: path.clone(),
                                ty,
                            },
                            crate::ValueProjectionError::Type(cause)
                            | crate::ValueProjectionError::Reference(cause) => cause,
                            crate::ValueProjectionError::UnpreparedAllocation(allocation) => {
                                TypeOutputProjectionError::UnpreparedAllocation {
                                    value: std::sync::Arc::clone(value_key),
                                    path: path.clone(),
                                    allocation,
                                }
                            },
                            crate::ValueProjectionError::Target { expected, actual } => {
                                TypeOutputProjectionError::Target { expected, actual }
                            },
                        });
                    })
                    .ok()
            },
        });
        material.ok_or_else(|| refusal.unwrap_or(TypeOutputProjectionError::MissingType(ty)))
    }

    /// Encode a type structurally through its selected nominal source owner.
    ///
    /// A single leaf callback shares the enclosing output's reference namespace
    /// for normalized values, aggregate constants, and actual source-issued
    /// portable or relative nominal leaves. It must not substitute a local
    /// nominal token or treat an unconverted constant as its selected value.
    /// Unresolved inputs remain with their original projection owner.
    pub fn type_identity_material(
        &self,
        id: TypeId,
        mut leaf_identity: impl for<'value> FnMut(TypeIdentityLeaf<'value>) -> Option<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        TypeFingerprintGraph::Image(self)
            .project_inner(
                id,
                &mut BTreeMap::new(),
                0,
                None,
                &mut TypeProjectionMode::Exact {
                    project: &mut leaf_identity,
                    path: Vec::new(),
                },
            )
            .map(|projection| match projection {
                TypeIdentityProjection::Material(material) => material,
                TypeIdentityProjection::Fingerprint { .. } => {
                    unreachable!("exact type encoder selected material output")
                },
            })
    }

    /// Project value-bearing type arguments through their selected output owner.
    /// Standalone identities deliberately provide no value projection.
    pub fn type_fingerprint_with_values(
        &self,
        id: TypeId,
        mut value_identity: impl FnMut(&crate::NormalizedValueKey) -> Option<Vec<u8>>,
    ) -> Option<SemanticFingerprint> {
        TypeFingerprintGraph::Image(self).fingerprint_with_values(id, &mut value_identity)
    }

    pub fn stable_type_fingerprint(&self, id: TypeId) -> Option<SemanticFingerprint> {
        self.type_fingerprint_with_values(id, |_| None)
    }
}

/// A selected type or nested value could not be projected into the output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeOutputProjectionError<E> {
    /// The selected image cannot resolve the structural type.
    MissingType(TypeId),
    /// A reference leaf retained its owning refusal.
    Leaf(E),
    /// A nominal leaf retained its refusal and the nested value selecting it.
    Nominal {
        /// Exact nested value, absent for a nominal in the root type.
        value: Option<std::sync::Arc<crate::NormalizedValueKey>>,
        /// Structural path to the nested value, empty for the root type.
        path: Vec<TypeProjectionStep>,
        /// Original nominal-owner refusal.
        cause: E,
    },
    /// A selected aggregate constant retained its owning refusal.
    Constant {
        /// Exact nested value, absent for a constant in the root type.
        value: Option<std::sync::Arc<crate::NormalizedValueKey>>,
        /// Structural path to the nested value, empty for the root type.
        path: Vec<TypeProjectionStep>,
        /// Original constant-owner refusal.
        cause: E,
    },
    /// A nested normalized value's selected type is unavailable.
    MissingNestedType {
        /// Exact nested value whose type was requested.
        value: std::sync::Arc<crate::NormalizedValueKey>,
        /// Structural path selecting this nested value.
        path: Vec<TypeProjectionStep>,
        /// The missing type in that selected value.
        ty: TypeId,
    },
    /// An output allocation has not been prepared in the shared transaction.
    UnpreparedAllocation {
        /// Exact nested normalized value that contains the allocation.
        value: std::sync::Arc<crate::NormalizedValueKey>,
        /// Structural path selecting this nested value.
        path: Vec<TypeProjectionStep>,
        /// Original allocation requiring output preparation.
        allocation: crate::AllocationIdentity,
    },
    /// A nested value belongs to a different target.
    Target {
        /// Target of the selected output.
        expected: Box<crate::TargetSpec>,
        /// Target retained by the nested value.
        actual: Box<crate::TargetSpec>,
    },
}

impl SemanticRecords<'_> {
    /// Project value-bearing type arguments through their selected output owner.
    /// The callback shares allocation identity with the enclosing output.
    pub fn type_fingerprint_with_values(
        &self,
        id: TypeId,
        mut value_identity: impl FnMut(&crate::NormalizedValueKey) -> Option<Vec<u8>>,
    ) -> Option<SemanticFingerprint> {
        TypeFingerprintGraph::Records(self).fingerprint_with_values(id, &mut value_identity)
    }

    pub fn stable_type_fingerprint(&self, id: TypeId) -> Option<SemanticFingerprint> {
        self.type_fingerprint_with_values(id, |_| None)
    }
}

impl TypeFingerprintGraph<'_> {
    fn fingerprint_with_values(
        &self,
        id: TypeId,
        value_identity: &mut dyn FnMut(&crate::NormalizedValueKey) -> Option<Vec<u8>>,
    ) -> Option<SemanticFingerprint> {
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintCalls, 1);
        let result =
            self.fingerprint_inner_with_values(id, &mut BTreeMap::new(), 0, None, value_identity);
        if let Some((_, hashed_bytes)) = result {
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::FingerprintBytesHashed,
                hashed_bytes,
            );
        }
        result.map(|(fingerprint, _)| SemanticFingerprint(fingerprint))
    }

    fn type_record(&self, id: TypeId) -> Option<std::sync::Arc<Type>> {
        match self {
            Self::Interner(types) => types.get_shared(id),
            Self::Records(records) => records.type_record(id),
            Self::Image(records) => records.type_record(id),
        }
    }

    fn aggregate_source(
        &self,
        id: AggregateId,
        aggregates: Option<&AggregateStore>,
    ) -> Option<crate::AggregateSourceId> {
        match self {
            Self::Interner(_) => aggregates?.get(id)?.source,
            Self::Records(records) => records.aggregate_identity(id)?.1,
            Self::Image(records) => records.aggregate_identity(id)?.1,
        }
    }

    fn stable_fingerprint_inner(
        &self,
        id: TypeId,
        visiting: &mut BTreeMap<TypeId, ()>,
        depth: usize,
        aggregates: Option<&AggregateStore>,
    ) -> Option<([u8; 32], u64)> {
        self.fingerprint_inner_with_values(id, visiting, depth, aggregates, &mut |_| None)
    }

    fn fingerprint_inner_with_values(
        &self,
        id: TypeId,
        visiting: &mut BTreeMap<TypeId, ()>,
        depth: usize,
        aggregates: Option<&AggregateStore>,
        value_identity: &mut dyn FnMut(&crate::NormalizedValueKey) -> Option<Vec<u8>>,
    ) -> Option<([u8; 32], u64)> {
        self.project_inner(
            id,
            visiting,
            depth,
            aggregates,
            &mut TypeProjectionMode::Fingerprint(value_identity),
        )
        .map(|projection| match projection {
            TypeIdentityProjection::Fingerprint {
                digest,
                hashed_bytes,
            } => (digest, hashed_bytes),
            TypeIdentityProjection::Material(_) => {
                unreachable!("ordinary fingerprint selected hash output")
            },
        })
    }

    fn project_inner(
        &self,
        id: TypeId,
        visiting: &mut BTreeMap<TypeId, ()>,
        depth: usize,
        aggregates: Option<&AggregateStore>,
        mode: &mut TypeProjectionMode<'_>,
    ) -> Option<TypeIdentityProjection> {
        let exact = mode.exact();
        let mut frames = Vec::new();
        let mut enter = Some((id, true));
        let mut delivery = None;
        let mut path_entry = false;
        loop {
            if let Some((id, allow_values)) = enter.take() {
                if depth + frames.len() > MAX_TYPE_NESTING || visiting.insert(id, ()).is_some() {
                    return None;
                }
                let record = self.type_record(id)?;
                let recipe = self.projection_recipe(id, &record, aggregates, exact)?;
                frames.push(ProjectionFrame {
                    id,
                    record,
                    allow_values,
                    path_entry,
                    encoded: recipe.encoded,
                    actions: recipe.actions.into_iter(),
                    offset: 0,
                    writer: if exact {
                        TypeIdentityWriter::Material(Vec::new())
                    } else {
                        TypeIdentityWriter::Fingerprint(Box::new(CountingHasher::new()))
                    },
                    constant: None,
                });
                path_entry = false;
            }
            let frame = frames.last_mut()?;
            let delivered = delivery.take();
            if let Some(mut constant) = frame.constant.take() {
                if let Some(TypeIdentityProjection::Fingerprint {
                    digest,
                    hashed_bytes,
                }) = delivered
                {
                    constant.projected.push((digest, hashed_bytes));
                }
                if let Some(ty) = constant.types.next() {
                    enter = Some((ty, false));
                    frame.constant = Some(constant);
                    continue;
                }
                let mut projected = constant.projected.iter().copied();
                let mut delivered_types = constant.delivered_types.into_iter();
                let value = frame.constant_value(constant.site)?;
                let (identity, count) = aggregate_constant_identity(value, |expected| {
                    (delivered_types.next()? == expected)
                        .then(|| projected.next())
                        .flatten()
                })?;
                if delivered_types.next().is_some() {
                    return None;
                }
                frame.writer.add_nested_bytes(count);
                frame.writer.length_prefixed(&identity);
                frame.constant = None;
            } else if let Some(child) = delivered {
                match child {
                    TypeIdentityProjection::Fingerprint {
                        digest,
                        hashed_bytes,
                    } => {
                        frame.writer.add_nested_bytes(hashed_bytes);
                        frame.writer.update(&digest);
                    },
                    TypeIdentityProjection::Material(bytes) => frame.writer.length_prefixed(&bytes),
                }
            }
            match frame.actions.next() {
                Some((end, action)) => {
                    frame.writer.update(&frame.encoded[frame.offset..end]);
                    frame.offset = end;
                    match action {
                        ProjectionAction::Child(role, ty) => {
                            if let TypeProjectionMode::Exact { path, .. } = mode {
                                path.push(TypeProjectionStep::Child {
                                    parent: frame.id,
                                    role,
                                });
                                path_entry = true;
                            }
                            enter = Some((ty, frame.allow_values));
                        },
                        ProjectionAction::Value(site, value) => {
                            if !frame.allow_values {
                                return None;
                            }
                            frame.writer.length_prefixed(&mode.value(site, &value)?);
                        },
                        ProjectionAction::Nominal(identity) => {
                            frame.writer.length_prefixed(&mode.nominal(identity)?);
                        },
                        ProjectionAction::Constant(site) => {
                            let value = frame.constant_value(site)?;
                            if exact {
                                let selected = mode.constant(site, value)?;
                                frame.writer.length_prefixed(&selected);
                            } else {
                                let types = aggregate_constant_type_children(value);
                                frame.constant = Some(ConstantProjection {
                                    site,
                                    delivered_types: types.clone(),
                                    types: types.into_iter(),
                                    projected: Vec::new(),
                                });
                            }
                        },
                        ProjectionAction::Extent => {
                            let Type::FixedArraySymbolic { extent, .. } = frame.record.as_ref()
                            else {
                                unreachable!()
                            };
                            let TypeIdentityWriter::Fingerprint(counter) = &mut frame.writer else {
                                unreachable!()
                            };
                            if jai_base::stack_floor_is_configured() && jai_base::stack_exhausted()
                            {
                                return None;
                            }
                            let extent_bytes = extent.feed_fingerprint_counted(&mut counter.hasher);
                            counter.add_nested_bytes(extent_bytes);
                        },
                    }
                },
                None => {
                    frame.writer.update(&frame.encoded[frame.offset..]);
                    let frame = frames.pop().expect("visited projection frame");
                    visiting.remove(&frame.id);
                    if frame.path_entry
                        && let TypeProjectionMode::Exact { path, .. } = mode
                    {
                        path.pop();
                    }
                    let projection = frame.writer.finish();
                    if frames.is_empty() {
                        return Some(projection);
                    }
                    delivery = Some(projection);
                },
            }
        }
    }

    fn projection_recipe(
        &self,
        id: TypeId,
        ty: &Type,
        aggregates: Option<&AggregateStore>,
        exact: bool,
    ) -> Option<ProjectionRecipe> {
        if exact
            && matches!(
                ty,
                Type::Error
                    | Type::Parameter { .. }
                    | Type::Unknown { .. }
                    | Type::DependentMember(_)
                    | Type::FixedArraySymbolic { .. }
                    | Type::Distinct { .. }
            )
        {
            return None;
        }
        let mut hasher = ProjectionRecipe::default();
        hasher.update(b"jai-type-fingerprint-v1\0");
        fn bytes(hasher: &mut ProjectionRecipe, value: &[u8]) {
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value);
        }
        let result = match ty {
            Type::Error => {
                hasher.update(b"error");
                Some(())
            },
            Type::Null => {
                // Preserve the former unknown-name fingerprint payload for null.
                hasher.update(b"unknown");
                bytes(&mut hasher, b"null");
                hasher.update(&[0]);
                Some(())
            },
            Type::RecursiveAlias {
                declaration: crate::RecursivePointerAlias { identity, .. },
                ..
            } => {
                hasher.update(b"recursive-alias");
                let nominal = crate::NominalDefinitionIdentity::Source(*identity);
                if exact {
                    hasher.step(ProjectionAction::Nominal(nominal));
                } else {
                    bytes(&mut hasher, &nominal.naming_projection_bytes()?);
                }
                Some(())
            },
            Type::Parameter { identity, .. } => {
                hasher.update(b"parameter");
                hasher.update(&identity.0);
                Some(())
            },
            Type::Unknown { name } => {
                hasher.update(b"unknown");
                bytes(&mut hasher, name.as_bytes());
                Some(())
            },
            Type::DependentMember(member) => {
                hasher.update(b"dependent-member");
                match member.base() {
                    crate::DependentTypeMemberBase::Generic(generic) => {
                        hasher.update(&[0]);
                        hasher.update(&generic.0);
                    },
                    crate::DependentTypeMemberBase::Application(application) => {
                        hasher.update(&[1]);
                        hasher.child(TypeChildRole::DependentApplication, *application)?;
                    },
                }
                bytes(&mut hasher, member.base_name().as_bytes());
                for name in member.members() {
                    bytes(&mut hasher, name.as_bytes());
                }
                Some(())
            },
            Type::UntypedInteger => {
                hasher.update(b"untyped-integer");
                Some(())
            },
            Type::UntypedFloat => {
                hasher.update(b"untyped-float");
                Some(())
            },
            Type::Primitive(primitive) => {
                hasher.update(b"primitive");
                hasher.update(&[*primitive as u8]);
                Some(())
            },
            Type::Pointer { pointee, typed } => {
                hasher.update(b"pointer");
                hasher.update(&[*typed as u8]);
                hasher.child(TypeChildRole::PointerPointee, *pointee)
            },
            Type::FixedArray { element, length } => {
                hasher.update(b"fixed-array");
                hasher.update(&length.to_le_bytes());
                hasher.child(TypeChildRole::ArrayElement, *element)
            },
            Type::FixedArraySymbolic {
                element,
                length,
                generic,
                ..
            } => {
                hasher.update(b"fixed-array-symbolic");
                bytes(&mut hasher, length.as_bytes());
                hasher.update(&[generic.is_some() as u8]);
                if let Some(generic) = generic {
                    hasher.update(&generic.0);
                }
                hasher.step(ProjectionAction::Extent);
                hasher.child(TypeChildRole::ArrayElement, *element)
            },
            Type::ArrayView { element } => {
                hasher.update(b"array-view");
                hasher.child(TypeChildRole::ArrayElement, *element)
            },
            Type::ResizableArray { element } => {
                hasher.update(b"resizable-array");
                hasher.child(TypeChildRole::ArrayElement, *element)
            },
            Type::Aggregate {
                definition,
                arguments,
            } => {
                hasher.update(b"aggregate-definition");
                let source = self.aggregate_source(*definition, aggregates)?;
                hasher.update(b"source");
                if exact {
                    hasher.step(ProjectionAction::Nominal(source.identity));
                } else {
                    hasher.update(&source.identity.naming_projection_bytes()?);
                }
                hasher.update(&(arguments.len() as u64).to_le_bytes());
                for (argument_index, argument) in arguments.iter().enumerate() {
                    match argument {
                        AggregateArgument::Type(child_id) => {
                            hasher.update(b"type-argument");
                            hasher.child(
                                TypeChildRole::AggregateArgument(argument_index),
                                *child_id,
                            )?;
                        },
                        AggregateArgument::TypePack(elements) => {
                            if exact {
                                return None;
                            }
                            hasher.update(b"type-pack");
                            hasher.update(&(elements.len() as u64).to_le_bytes());
                            for (element, &ty) in elements.iter().enumerate() {
                                hasher.child(
                                    TypeChildRole::AggregatePackElement {
                                        argument: argument_index,
                                        element,
                                    },
                                    ty,
                                )?;
                            }
                        },
                        AggregateArgument::Value(value) => {
                            hasher.update(b"value-argument");
                            hasher.step(ProjectionAction::Value(
                                TypeValueSite::Aggregate(AggregateArgumentSite {
                                    definition: *definition,
                                    argument: argument_index,
                                }),
                                std::sync::Arc::clone(value.identity()),
                            ));
                        },
                        AggregateArgument::Unfilled { identity, ordinal } => {
                            if exact {
                                return None;
                            }
                            hasher.update(b"unfilled-argument");
                            hasher.update(&identity.0);
                            hasher.update(&ordinal.to_le_bytes());
                        },
                        AggregateArgument::Constant(_) => {
                            hasher.update(b"constant-argument");
                            hasher.step(ProjectionAction::Constant(AggregateArgumentSite {
                                definition: *definition,
                                argument: argument_index,
                            }));
                        },
                    }
                }
                Some(())
            },
            Type::Distinct {
                nominal_identity,
                underlying,
                variant_flags,
                ..
            } => {
                hasher.update(b"distinct");
                hasher.update(&variant_flags.to_le_bytes());
                if exact {
                    hasher.step(ProjectionAction::Nominal(*nominal_identity));
                } else {
                    bytes(&mut hasher, &nominal_identity.naming_projection_bytes()?);
                }
                hasher.child(TypeChildRole::DistinctUnderlying, *underlying)
            },
            Type::Procedure {
                parameters,
                returns,
                return_names,
                directives,
                must_returns,
                generic_parameters,
                calling_convention,
                context,
                variadic_parameter,
                specialization_key,
            } => {
                hasher.update(b"procedure");
                if exact
                    && (!generic_parameters.is_empty()
                        || parameters.iter().any(|parameter| parameter.has_default()))
                {
                    return None;
                }
                hasher.update(&[
                    *calling_convention as u8,
                    directives.identity_flags(*context),
                ]);
                if let Some(index) = variadic_parameter {
                    hasher.update(&[1]);
                    hasher.update(&(*index as u64).to_le_bytes());
                } else {
                    hasher.update(&[0]);
                }
                hasher.update(&(parameters.len() as u64).to_le_bytes());
                for (index, parameter) in parameters.iter().enumerate() {
                    hasher.update(&[parameter.name.is_some() as u8]);
                    if let Some(name) = &parameter.name {
                        bytes(&mut hasher, name.as_bytes());
                    }
                    hasher.update(&[
                        parameter.has_default() as u8,
                        parameter.using as u8,
                        parameter.policy as u8,
                    ]);
                    if let Some(source) = parameter.default_source {
                        bytes(&mut hasher, &source.persistent_identity_bytes()?);
                    }
                    hasher.child(TypeChildRole::ProcedureParameter(index), parameter.ty)?;
                }
                hasher.update(&(returns.len() as u64).to_le_bytes());
                for (index, return_type) in returns.iter().enumerate() {
                    let name = return_names.get(index).and_then(Option::as_ref);
                    hasher.update(&[name.is_some() as u8]);
                    if let Some(name) = name {
                        bytes(&mut hasher, name.as_bytes());
                    }
                    hasher.child(TypeChildRole::ProcedureReturn(index), *return_type)?;
                    hasher.update(&[must_returns.get(index).copied().unwrap_or(false) as u8]);
                }
                for (parameter_index, parameter) in generic_parameters.iter().enumerate() {
                    bytes(&mut hasher, parameter.name.as_bytes());
                    hasher.update(&[parameter.compile_time as u8]);
                    hasher.update(&[parameter.identity.is_some() as u8]);
                    if let Some(identity) = parameter.identity {
                        hasher.update(&identity.0);
                    }
                    if let Some(type_id) = parameter.ty {
                        hasher.child(TypeChildRole::GenericParameter(parameter_index), type_id)?;
                    } else {
                        hasher.update(b"no-type");
                    }
                    match &parameter.restriction {
                        Some(crate::GenericRestriction::Subtype { name }) => {
                            hasher.update(b"subtype-restriction");
                            bytes(&mut hasher, name.as_bytes());
                        },
                        Some(crate::GenericRestriction::Interface { name }) => {
                            hasher.update(b"interface-restriction");
                            bytes(&mut hasher, name.as_bytes());
                        },
                        Some(crate::GenericRestriction::AnonymousStruct { name }) => {
                            hasher.update(b"anonymous-struct-restriction");
                            bytes(&mut hasher, name.as_bytes());
                        },
                        Some(crate::GenericRestriction::TypeSet { name, types }) => {
                            hasher.update(b"type-set-restriction");
                            bytes(&mut hasher, name.as_bytes());
                            hasher.update(&(types.len() as u64).to_le_bytes());
                            for (member, type_id) in types.iter().enumerate() {
                                hasher.child(
                                    TypeChildRole::GenericTypeSet {
                                        parameter: parameter_index,
                                        member,
                                    },
                                    *type_id,
                                )?;
                            }
                        },
                        None => {
                            hasher.update(b"no-restriction");
                        },
                    }
                }
                for key in specialization_key {
                    hasher.update(b"specialization-slot");
                    match key.slot {
                        ProcedureSpecializationSlot::Generic(slot) => {
                            hasher.update(b"generic");
                            hasher.update(&slot.to_le_bytes());
                        },
                        ProcedureSpecializationSlot::Baked(slot) => {
                            hasher.update(b"baked");
                            hasher.update(&slot.to_le_bytes());
                        },
                    }
                    match &key.value {
                        ProcedureSpecializationValue::Type(ty) => {
                            hasher.update(b"type");
                            hasher.child(TypeChildRole::ProcedureSpecialization(key.slot), *ty)?;
                        },
                        ProcedureSpecializationValue::Value(value) => {
                            hasher.update(b"value");
                            hasher.step(ProjectionAction::Value(
                                TypeValueSite::Procedure {
                                    ty: id,
                                    slot: key.slot,
                                },
                                std::sync::Arc::clone(value),
                            ));
                        },
                    }
                }
                Some(())
            },
        };
        result?;
        Some(hasher)
    }
}

/// Bytes and suspension points in their exact serialization order. The
/// driver delivers each child before advancing its parent or observing a leaf.
#[derive(Default)]
struct ProjectionRecipe {
    encoded: Vec<u8>,
    actions: Vec<(usize, ProjectionAction)>,
}

impl ProjectionRecipe {
    fn update(&mut self, bytes: &[u8]) {
        self.encoded.extend_from_slice(bytes);
    }
    fn step(&mut self, action: ProjectionAction) {
        self.actions.push((self.encoded.len(), action));
    }
    fn child(&mut self, role: TypeChildRole, ty: TypeId) -> Option<()> {
        self.update(b"child\0");
        self.step(ProjectionAction::Child(role, ty));
        Some(())
    }
}

enum ProjectionAction {
    Child(TypeChildRole, TypeId),
    Nominal(crate::NominalDefinitionIdentity),
    Value(TypeValueSite, std::sync::Arc<crate::NormalizedValueKey>),
    Constant(AggregateArgumentSite),
    Extent,
}

struct ConstantProjection {
    site: AggregateArgumentSite,
    types: std::vec::IntoIter<TypeId>,
    delivered_types: Vec<TypeId>,
    projected: Vec<([u8; 32], u64)>,
}

struct ProjectionFrame {
    id: TypeId,
    record: std::sync::Arc<Type>,
    allow_values: bool,
    path_entry: bool,
    encoded: Vec<u8>,
    actions: std::vec::IntoIter<(usize, ProjectionAction)>,
    offset: usize,
    writer: TypeIdentityWriter,
    constant: Option<ConstantProjection>,
}

impl ProjectionFrame {
    fn constant_value(&self, site: AggregateArgumentSite) -> Option<&ConstantValue> {
        let Type::Aggregate { arguments, .. } = self.record.as_ref() else {
            return None;
        };
        let AggregateArgument::Constant(value) = arguments.get(site.argument)? else {
            return None;
        };
        Some(value)
    }
}

fn aggregate_constant_type_children(value: &ConstantValue) -> Vec<TypeId> {
    let (ty, signature, callable) = match value {
        ConstantValue::Type(ty) | ConstantValue::AbsolutePointer { ty, .. } => return vec![*ty],
        ConstantValue::Procedure { ty, callable, .. } => (*ty, None, callable),
        ConstantValue::ProcedureAddress {
            ty,
            callable_signature,
            callable,
            ..
        } => (*ty, *callable_signature, callable),
        _ => return Vec::new(),
    };
    let mut children = vec![ty];
    children.extend(signature);
    if let Some(specialization) = &callable.specialization {
        children.extend(specialization.substitution.iter().filter_map(
            |entry| match &entry.value {
                crate::SubstitutionValue::Type(ty) => Some(*ty),
                crate::SubstitutionValue::Value(_) => None,
            },
        ));
        children.extend(specialization.specialization.iter().filter_map(
            |part| match &part.value {
                ProcedureSpecializationValue::Type(ty) => Some(*ty),
                ProcedureSpecializationValue::Value(_) => None,
            },
        ));
    }
    children
}

fn aggregate_constant_identity(
    value: &ConstantValue,
    mut project: impl FnMut(TypeId) -> Option<([u8; 32], u64)>,
) -> Option<(Vec<u8>, u64)> {
    jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintCalls, 1);
    let mut hasher = CountingHasher::new();
    hasher.update(b"jai-aggregate-constant-identity-v2\0");
    let bytes = |hasher: &mut CountingHasher, value: &[u8]| {
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value);
    };
    let type_child = |project: &mut dyn FnMut(TypeId) -> Option<([u8; 32], u64)>,
                      hasher: &mut CountingHasher,
                      type_id: TypeId| {
        let (fingerprint, hashed_bytes) = project(type_id)?;
        hasher.add_nested_bytes(hashed_bytes);
        hasher.update(&fingerprint);
        Some(())
    };
    let callable_identity =
        |project: &mut dyn FnMut(TypeId) -> Option<([u8; 32], u64)>,
         hasher: &mut CountingHasher,
         identity: &crate::ExecutableCallableIdentity| {
            identity.stable_fingerprint_bytes(
                |type_id| {
                    let (fingerprint, hashed_bytes) = project(type_id)?;
                    hasher.add_nested_bytes(hashed_bytes);
                    Some(fingerprint.to_vec())
                },
                |_| None,
            )
        };
    match value {
        ConstantValue::Error => {
            hasher.update(b"error");
        },

        ConstantValue::Bool(value) => {
            hasher.update(b"bool");
            hasher.update(&[*value as u8]);
        },
        ConstantValue::Integer(value) => {
            hasher.update(b"integer");
            bytes(&mut hasher, &value.to_signed_bytes_le());
        },
        ConstantValue::Float(value) => {
            hasher.update(b"float");
            bytes(&mut hasher, &value.value_identity()?);
        },
        ConstantValue::String(value) => {
            hasher.update(b"string");
            bytes(&mut hasher, value);
        },
        ConstantValue::Character(value) => {
            hasher.update(b"character");
            hasher.update(&value.to_le_bytes());
        },
        ConstantValue::Null => {
            hasher.update(b"null");
        },
        ConstantValue::Type(type_id) => {
            hasher.update(b"type");
            type_child(&mut project, &mut hasher, *type_id)?;
        },
        ConstantValue::DataPointer { target, addend } => {
            hasher.update(b"data-pointer");
            bytes(&mut hasher, target.as_bytes());
            bytes(&mut hasher, &addend.as_bigint().to_signed_bytes_le());
        },
        ConstantValue::AbsolutePointer { ty, address } => {
            hasher.update(b"absolute-pointer");
            type_child(&mut project, &mut hasher, *ty)?;
            bytes(&mut hasher, &address.to_signed_bytes_le());
        },
        ConstantValue::Procedure {
            symbol,
            ty,
            callable,
        } => {
            hasher.update(b"procedure");
            bytes(&mut hasher, symbol.as_bytes());
            type_child(&mut project, &mut hasher, *ty)?;
            let identity = callable_identity(&mut project, &mut hasher, callable)?;
            bytes(&mut hasher, &identity);
        },
        ConstantValue::ProcedureAddress {
            symbol,
            ty,
            callable,
            callable_signature,
        } => {
            hasher.update(b"procedure-address");
            bytes(&mut hasher, symbol.as_bytes());
            type_child(&mut project, &mut hasher, *ty)?;
            if let Some(signature) = callable_signature {
                hasher.update(&[1]);
                type_child(&mut project, &mut hasher, *signature)?;
            } else {
                hasher.update(&[0]);
            }
            let identity = callable_identity(&mut project, &mut hasher, callable)?;
            bytes(&mut hasher, &identity);
        },
        ConstantValue::Any { .. }
        | ConstantValue::ArrayDescriptor { .. }
        | ConstantValue::ArrayStorage { .. }
        | ConstantValue::Storage { .. }
        | ConstantValue::Aggregate { .. }
        | ConstantValue::TypeInfo { .. }
        | ConstantValue::Code { .. }
        | ConstantValue::CodeNode { .. } => return None,
    }
    let (fingerprint, hashed_bytes) = hasher.finalize();
    Some((fingerprint.to_vec(), hashed_bytes))
}

fn feed_constant_value(hash: &mut Fnv64, value: &ConstantValue) {
    let feed = |hash: &mut Fnv64, bytes: &[u8]| {
        hash.bytes(bytes);
    };
    let feed_u64 = |hash: &mut Fnv64, value: u64| feed(hash, &value.to_le_bytes());
    let feed_bytes = |hash: &mut Fnv64, value: &[u8]| {
        feed_u64(hash, value.len() as u64);
        feed(hash, value);
    };
    let callable_bytes = |identity: &crate::ExecutableCallableIdentity| {
        let mut hash = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(identity, &mut hash);
        std::hash::Hasher::finish(&hash).to_le_bytes()
    };
    match value {
        ConstantValue::Error => feed(hash, b"error"),

        ConstantValue::Bool(value) => {
            feed(hash, b"bool");
            feed(hash, &[*value as u8]);
        },
        ConstantValue::Integer(value) => {
            feed(hash, b"integer");
            feed_bytes(hash, &value.to_signed_bytes_le());
        },
        ConstantValue::Float(value) => {
            feed(hash, b"float");
            if let Some(identity) = value.value_identity() {
                feed_bytes(hash, &identity);
            }
        },
        ConstantValue::String(value) => {
            feed(hash, b"string");
            feed_bytes(hash, value);
        },
        ConstantValue::Character(value) => {
            feed(hash, b"character");
            feed_u64(hash, u64::from(*value));
        },
        ConstantValue::Null => feed(hash, b"null"),
        ConstantValue::Type(type_id) => {
            feed(hash, b"type");
            feed_u64(hash, u64::from(type_id.0));
        },
        ConstantValue::DataPointer { target, addend } => {
            feed(hash, b"data-pointer");
            feed_bytes(hash, target.as_bytes());
            feed_bytes(hash, &addend.as_bigint().to_signed_bytes_le());
        },
        ConstantValue::AbsolutePointer { ty, address } => {
            feed(hash, b"absolute-pointer");
            feed_u64(hash, u64::from(ty.0));
            feed_bytes(hash, &address.to_signed_bytes_le());
        },
        ConstantValue::Procedure {
            symbol,
            ty,
            callable,
        } => {
            feed(hash, b"procedure");
            feed_bytes(hash, symbol.as_bytes());
            feed_u64(hash, u64::from(ty.0));
            feed_bytes(hash, &callable_bytes(callable));
        },
        ConstantValue::ProcedureAddress {
            symbol,
            ty,
            callable,
            callable_signature,
        } => {
            feed(hash, b"procedure-address");
            feed_bytes(hash, symbol.as_bytes());
            feed_u64(hash, u64::from(ty.0));
            if let Some(signature) = callable_signature {
                feed(hash, &[1]);
                feed_u64(hash, u64::from(signature.0));
            } else {
                feed(hash, &[0]);
            }
            feed_bytes(hash, &callable_bytes(callable));
        },
        ConstantValue::Any { witness, payload } => {
            feed(hash, b"any");
            feed_u64(hash, u64::from(witness.0));
            feed_const_id(hash, *payload);
        },
        ConstantValue::ArrayDescriptor {
            ty,
            data,
            count,
            capacity,
        } => {
            feed(hash, b"array-descriptor");
            feed_u64(hash, u64::from(ty.0));
            feed_const_id(hash, *data);
            feed_bytes(hash, &count.to_signed_bytes_le());
            if let Some(capacity) = capacity {
                feed(hash, &[1]);
                feed_bytes(hash, &capacity.to_signed_bytes_le());
            } else {
                feed(hash, &[0]);
            }
        },
        ConstantValue::ArrayStorage {
            ty,
            fields,
            trailing_bytes,
        } => {
            feed(hash, b"array-storage");
            feed_u64(hash, u64::from(ty.0));
            feed_u64(hash, fields.len() as u64);
            for (name, value) in fields {
                if let Some(name) = name {
                    feed(hash, &[1]);
                    feed_bytes(hash, name.as_bytes());
                } else {
                    feed(hash, &[0]);
                }
                feed_const_id(hash, *value);
            }
            feed_bytes(hash, trailing_bytes);
        },
        ConstantValue::Storage { ty, storage } => {
            feed(hash, b"storage");
            feed_u64(hash, u64::from(ty.0));
            feed_u64(hash, storage.pieces().len() as u64);
            for piece in storage.pieces() {
                feed_u64(hash, piece.destination());
                feed_u64(hash, u64::from(piece.source_type().0));
                feed_const_id(hash, piece.source());
                feed_u64(hash, piece.source_offset());
                feed_u64(hash, piece.size());
            }
        },
        ConstantValue::Aggregate { ty, fields } => {
            feed(hash, b"aggregate");
            feed_u64(hash, u64::from(ty.0));
            feed_u64(hash, fields.len() as u64);
            for (name, value) in fields {
                if let Some(name) = name {
                    feed(hash, &[1]);
                    feed_bytes(hash, name.as_bytes());
                } else {
                    feed(hash, &[0]);
                }
                feed_const_id(hash, *value);
            }
        },
        ConstantValue::TypeInfo { id, .. } => {
            feed(hash, b"type-info");
            feed_type_info_id(hash, *id);
        },
        ConstantValue::Code { handle, .. } => {
            feed(hash, b"code");
            feed_u64(hash, handle.version.0);
            feed_u64(hash, u64::from(handle.root.0));
        },
        ConstantValue::CodeNode { handle, .. } => {
            feed(hash, b"code-node");
            feed_u64(hash, handle.version.0);
            feed_u64(hash, u64::from(handle.node.0));
        },
    }
}

fn feed_const_id(hash: &mut Fnv64, id: ConstId) {
    match id {
        ConstId::Interned(index) => {
            hash.bytes(b"interned-constant")
                .bytes(&u64::from(index).to_le_bytes());
        },
        ConstId::PublishedImage(index) => {
            hash.bytes(b"published-image-constant")
                .bytes(&u64::from(index).to_le_bytes());
        },
    }
}

fn feed_type_info_id(hash: &mut Fnv64, id: TypeInfoId) {
    match id {
        TypeInfoId::Interned(index) => {
            hash.bytes(b"interned-type-info")
                .bytes(&u64::from(index).to_le_bytes());
        },
        TypeInfoId::PublishedImage(index) => {
            hash.bytes(b"published-image-type-info")
                .bytes(&u64::from(index).to_le_bytes());
        },
    }
}

fn fingerprint_type<F>(ty: &Type, mut child: F) -> u64
where
    F: FnMut(TypeId) -> Option<u64>,
{
    let mut hash = Fnv64::new();
    let feed = |hash: &mut Fnv64, bytes: &[u8]| {
        hash.bytes(bytes);
    };
    let feed_u64 = |hash: &mut Fnv64, value: u64| feed(hash, &value.to_le_bytes());
    let feed_bytes = |hash: &mut Fnv64, value: &[u8]| {
        feed_u64(hash, value.len() as u64);
        feed(hash, value);
    };
    let feed_string = |hash: &mut Fnv64, value: &str| feed_bytes(hash, value.as_bytes());
    let mut feed_child = |hash: &mut Fnv64, id: TypeId| match child(id) {
        Some(value) => {
            feed(hash, &[1]);
            feed_u64(hash, value);
        },
        None => feed(hash, &[0]),
    };
    let tag = match ty {
        Type::Error => 0,
        Type::Null => 1,
        Type::Parameter { .. } => 15,
        Type::Unknown { .. } => 1,
        Type::DependentMember(_) => 13,
        Type::RecursiveAlias { .. } => 14,
        Type::UntypedInteger => 2,
        Type::UntypedFloat => 3,
        Type::Primitive(_) => 4,
        Type::Pointer { .. } => 5,
        Type::FixedArray { .. } => 6,
        Type::ArrayView { .. } => 7,
        Type::ResizableArray { .. } => 8,
        Type::Procedure { .. } => 9,
        Type::Aggregate { .. } => 10,
        Type::Distinct { .. } => 11,
        Type::FixedArraySymbolic { .. } => 12,
    };
    feed(&mut hash, &[tag]);
    match ty {
        Type::Null => {
            feed_string(&mut hash, "null");
            feed(&mut hash, &[0]);
        },
        Type::Parameter { identity, .. } => feed(&mut hash, &identity.0),
        Type::Unknown { name } => feed_string(&mut hash, name),
        Type::DependentMember(member) => {
            match member.base() {
                crate::DependentTypeMemberBase::Generic(generic) => {
                    feed(&mut hash, &[0]);
                    feed(&mut hash, &generic.0);
                },
                crate::DependentTypeMemberBase::Application(application) => {
                    feed(&mut hash, &[1]);
                    feed_child(&mut hash, *application);
                },
            }
            feed_string(&mut hash, member.base_name());
            let members = member.members().collect::<Vec<_>>();
            feed_u64(&mut hash, members.len() as u64);
            for name in members {
                feed_string(&mut hash, name);
            }
        },
        Type::Aggregate {
            definition,
            arguments,
        } => {
            feed_u64(&mut hash, u64::from(definition.0));
            feed_u64(&mut hash, arguments.len() as u64);
            for argument in arguments {
                match argument {
                    AggregateArgument::Type(id) => {
                        feed(&mut hash, &[0]);
                        feed_child(&mut hash, *id);
                    },
                    AggregateArgument::TypePack(elements) => {
                        feed(&mut hash, &[4]);
                        feed_u64(&mut hash, elements.len() as u64);
                        for &ty in elements {
                            feed_child(&mut hash, ty);
                        }
                    },
                    AggregateArgument::Value(value) => {
                        feed(&mut hash, &[3]);
                        feed(&mut hash, &value.identity().local_fingerprint().0);
                    },
                    AggregateArgument::Unfilled { identity, ordinal } => {
                        feed(&mut hash, &[1]);
                        feed(&mut hash, &identity.0);
                        feed_u64(&mut hash, u64::from(*ordinal));
                    },
                    AggregateArgument::Constant(value) => {
                        feed(&mut hash, &[2]);
                        feed_constant_value(&mut hash, value);
                    },
                }
            }
        },
        Type::Primitive(p) => feed(&mut hash, &[*p as u8]),
        Type::Pointer { pointee, typed } => {
            feed(&mut hash, &[*typed as u8]);
            feed_child(&mut hash, *pointee);
        },
        Type::FixedArray { element, length } => {
            feed_child(&mut hash, *element);
            feed_u64(&mut hash, *length);
        },
        Type::FixedArraySymbolic {
            element,
            length,
            generic,
            extent,
        } => {
            feed_child(&mut hash, *element);
            feed_string(&mut hash, length);
            feed(&mut hash, &[generic.is_some() as u8]);
            if let Some(generic) = generic {
                feed(&mut hash, &generic.0);
            }
            let mut extent_hash = blake3::Hasher::new();
            extent.feed_fingerprint(&mut extent_hash);
            feed_bytes(&mut hash, extent_hash.finalize().as_bytes());
        },
        Type::ArrayView { element } | Type::ResizableArray { element } => {
            feed_child(&mut hash, *element)
        },
        Type::Procedure {
            parameters,
            returns,
            return_names,
            directives,
            must_returns,
            generic_parameters,
            calling_convention,
            context,
            variadic_parameter,
            specialization_key,
        } => {
            feed(&mut hash, &[
                *calling_convention as u8,
                directives.identity_flags(*context),
            ]);
            if let Some(index) = variadic_parameter {
                feed(&mut hash, &[1]);
                feed_u64(&mut hash, *index as u64);
            } else {
                feed(&mut hash, &[0]);
            }
            feed_u64(&mut hash, parameters.len() as u64);
            for parameter in parameters {
                match &parameter.name {
                    Some(name) => {
                        feed(&mut hash, &[1]);
                        feed_string(&mut hash, name);
                    },
                    None => feed(&mut hash, &[0]),
                }
                feed(&mut hash, &[
                    parameter.has_default() as u8,
                    parameter.using as u8,
                    parameter.policy as u8,
                ]);
                if let Some(source) = parameter.default_source {
                    feed_bytes(&mut hash, &source.local_identity_bytes());
                }
                feed_child(&mut hash, parameter.ty);
            }
            feed_u64(&mut hash, returns.len() as u64);
            for (index, id) in returns.iter().enumerate() {
                match return_names.get(index).and_then(Option::as_ref) {
                    Some(name) => {
                        feed(&mut hash, &[1]);
                        feed_string(&mut hash, name);
                    },
                    None => feed(&mut hash, &[0]),
                }
                feed_child(&mut hash, *id);
                feed(&mut hash, &[
                    must_returns.get(index).copied().unwrap_or(false) as u8,
                ]);
            }
            feed_u64(&mut hash, generic_parameters.len() as u64);
            for parameter in generic_parameters {
                feed_string(&mut hash, &parameter.name);
                feed(&mut hash, &[parameter.compile_time as u8]);
                feed(&mut hash, &[parameter.identity.is_some() as u8]);
                if let Some(identity) = parameter.identity {
                    feed(&mut hash, &identity.0);
                }
                match parameter.ty {
                    Some(id) => {
                        feed(&mut hash, &[1]);
                        feed_child(&mut hash, id);
                    },
                    None => feed(&mut hash, &[0]),
                }
                match &parameter.restriction {
                    Some(crate::GenericRestriction::Subtype { name }) => {
                        feed(&mut hash, b"subtype-restriction");
                        feed_string(&mut hash, name);
                    },
                    Some(crate::GenericRestriction::Interface { name }) => {
                        feed(&mut hash, b"interface-restriction");
                        feed_string(&mut hash, name);
                    },
                    Some(crate::GenericRestriction::AnonymousStruct { name }) => {
                        feed(&mut hash, b"anonymous-struct-restriction");
                        feed_string(&mut hash, name);
                    },
                    Some(crate::GenericRestriction::TypeSet { name, types }) => {
                        feed(&mut hash, b"type-set-restriction");
                        feed_string(&mut hash, name);
                        feed_u64(&mut hash, types.len() as u64);
                        for type_id in types {
                            feed_child(&mut hash, *type_id);
                        }
                    },
                    None => feed(&mut hash, b"no-restriction"),
                }
            }
            feed_u64(&mut hash, specialization_key.len() as u64);
            for value in specialization_key {
                match value.slot {
                    ProcedureSpecializationSlot::Generic(slot) => {
                        feed(&mut hash, &[0]);
                        feed_u64(&mut hash, u64::from(slot));
                    },
                    ProcedureSpecializationSlot::Baked(slot) => {
                        feed(&mut hash, &[1]);
                        feed_u64(&mut hash, u64::from(slot));
                    },
                }
                match &value.value {
                    ProcedureSpecializationValue::Type(ty) => {
                        feed(&mut hash, &[0]);
                        feed_child(&mut hash, *ty);
                    },
                    ProcedureSpecializationValue::Value(value) => {
                        feed(&mut hash, &[1]);
                        feed(&mut hash, &value.local_fingerprint().0);
                    },
                }
            }
        },
        Type::Distinct {
            nominal_identity,
            underlying,
            variant_flags,
            ..
        } => {
            feed(&mut hash, &nominal_identity.local_identity_bytes());
            feed_u64(&mut hash, *variant_flags);
            feed_child(&mut hash, *underlying);
        },
        Type::RecursiveAlias {
            declaration: crate::RecursivePointerAlias { identity, .. },
            ..
        } => feed(
            &mut hash,
            &crate::NominalDefinitionIdentity::Source(*identity).local_identity_bytes(),
        ),
        Type::Error | Type::UntypedInteger | Type::UntypedFloat => {},
    }
    hash.finish()
}

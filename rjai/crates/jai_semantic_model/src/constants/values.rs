use std::collections::{BTreeMap, BTreeSet};

pub use jai_base::ConstId;
use jai_parse::NumberKind;
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::{
    AggregateStore, ExecutableCallableIdentity, SemanticConstruction, SemanticFingerprint,
    SemanticRecords, Type, TypeId, TypeInterner,
};

/// A signed byte displacement from a named target allocation.
///
/// Element indexes are converted to this representation where pointer
/// arithmetic is produced, using that pointer's then-current pointee stride.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteAddend(BigInt);

impl ByteAddend {
    pub fn zero() -> Self {
        Self::from_bytes(BigInt::default())
    }

    pub fn from_bytes(bytes: BigInt) -> Self {
        Self(bytes)
    }

    pub fn from_elements(index: &BigInt, stride: u64) -> Self {
        let delta = index * BigInt::from(stride);
        Self::zero().plus_bytes(&delta)
    }

    pub fn plus_bytes(&self, delta: &BigInt) -> Self {
        Self::from_bytes(&self.0 + delta)
    }

    /// Static relocation formats in this workspace carry signed i64 byte
    /// addends. Publication reports an unrepresentable value rather than
    /// truncating its displacement.
    pub fn checked_to_i64(&self) -> Option<i64> {
        self.0.to_i64()
    }

    pub(crate) fn as_bigint(&self) -> &BigInt {
        &self.0
    }
}

/// Opaque analysis-lifetime owner for local reflection and CodeTree handles.
/// It participates in constant interning but never in durable fingerprints.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MetadataOwnerId(pub u64);

impl From<MetadataOwnerId> for jai_codetree::CodeTreeOwnerId {
    fn from(owner: MetadataOwnerId) -> Self {
        Self(owner.0)
    }
}

impl From<jai_codetree::CodeTreeOwnerId> for MetadataOwnerId {
    fn from(owner: jai_codetree::CodeTreeOwnerId) -> Self {
        Self(owner.0)
    }
}

impl std::fmt::Debug for MetadataOwnerId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MetadataOwnerId(<opaque>)")
    }
}

/// A float remains an exact source-level literal until the target/profile float
/// evaluator is selected. Keeping the spelling here avoids host-float rounding
/// becoming part of semantic identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FloatLiteral {
    pub lexeme: String,
    pub kind: NumberKind,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConstantValue {
    Error,
    Bool(bool),
    Integer(BigInt),
    Float(FloatLiteral),
    String(Vec<u8>),
    Character(u32),
    Null,
    Type(TypeId),
    TypeInfo {
        owner: MetadataOwnerId,
        id: crate::TypeInfoId,
    },
    /// A durable erased value. The witness is the source-level payload type;
    /// runtime TypeInfoId values are deliberately not stored here.
    Any {
        witness: TypeId,
        payload: ConstId,
    },
    Code {
        owner: MetadataOwnerId,
        handle: jai_codetree::CodeHandle,
    },
    CodeNode {
        owner: MetadataOwnerId,
        handle: jai_codetree::CodeNodeHandle,
    },
    /// A target-visible address at a named allocation plus a signed byte
    /// displacement, represented by a linker relocation rather than a host address.
    DataPointer {
        target: String,
        addend: ByteAddend,
    },
    /// Integer-to-pointer constant casts retain their exact pointer
    /// type and unsigned target-width bits. Unlike `DataPointer`, they name an
    /// address without a storage owner or relocation.
    AbsolutePointer {
        ty: TypeId,
        address: BigInt,
    },
    /// A durable source procedure reference. The symbol is its native linkage
    /// identity, which names exactly one procedure in every unit that can see
    /// it.
    Procedure {
        symbol: String,
        ty: TypeId,
        callable: crate::ExecutableCallableIdentity,
    },
    /// An opaque address of a procedure, usable as `*void` metadata without
    /// turning it into a callable value of some unrelated signature.
    ProcedureAddress {
        symbol: String,
        ty: TypeId,
        callable: crate::ExecutableCallableIdentity,
        callable_signature: Option<TypeId>,
    },
    ArrayDescriptor {
        ty: TypeId,
        data: ConstId,
        count: BigInt,
        capacity: Option<BigInt>,
    },
    /// Allocation-backed element storage behind a compile-time array descriptor.
    /// `trailing_bytes` preserves allocation-owned bytes after its logical
    /// elements for native materialization, and this variant retains the
    /// allocation-backed distinction even when the tail is empty.
    ArrayStorage {
        ty: TypeId,
        fields: Vec<(Option<String>, ConstId)>,
        trailing_bytes: Vec<u8>,
    },
    Aggregate {
        ty: TypeId,
        fields: Vec<(Option<String>, ConstId)>,
    },
    Storage {
        ty: TypeId,
        storage: super::ConstantStorage,
    },
}

/// A store-local semantic dependency of a constant, including callable identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConstantReference {
    Type(TypeId),
    Constant(ConstId),
}

impl ConstantValue {
    /// Enumerate the type and constant records needed to retain this value.
    ///
    /// Consumers close these edges transitively. Reflection and Code handles
    /// still require their metadata owners; named data targets require linkage.
    pub fn visit_semantic_references(&self, mut visit: impl FnMut(ConstantReference)) {
        use ConstantReference::{Constant, Type as ReferencedType};

        match self {
            Self::Type(ty)
            | Self::Any { witness: ty, .. }
            | Self::AbsolutePointer { ty, .. }
            | Self::Procedure { ty, .. }
            | Self::ProcedureAddress { ty, .. }
            | Self::ArrayDescriptor { ty, .. }
            | Self::ArrayStorage { ty, .. }
            | Self::Aggregate { ty, .. }
            | Self::Storage { ty, .. } => visit(ReferencedType(*ty)),
            Self::Error
            | Self::Bool(_)
            | Self::Integer(_)
            | Self::Float(_)
            | Self::String(_)
            | Self::Character(_)
            | Self::Null
            | Self::TypeInfo { .. }
            | Self::Code { .. }
            | Self::CodeNode { .. }
            // DataPointer has no embedded pointee type; the typed use supplies it.
            | Self::DataPointer { .. } => {}
        }
        if let Self::Storage { storage, .. } = self {
            for piece in storage.pieces() {
                visit(ReferencedType(piece.source_type()));
            }
        }
        if let Self::ProcedureAddress {
            callable_signature: Some(signature),
            ..
        } = self
        {
            visit(ReferencedType(*signature));
        }
        if let Self::Procedure { callable, .. } | Self::ProcedureAddress { callable, .. } = self {
            if let crate::ExecutableCallableOrigin::GeneratedInitializer { target, .. } =
                &callable.origin
            {
                visit(ReferencedType(*target));
            }
            if let Some(specialization) = &callable.specialization {
                for entry in specialization.substitution.iter() {
                    for ty in entry.value.local_types() {
                        visit(ReferencedType(ty));
                    }
                    if let Some(constant) = entry.value.constant() {
                        visit(Constant(constant));
                    }
                }
                for entry in &specialization.specialization {
                    match &entry.value {
                        crate::ProcedureSpecializationValue::Type(ty) => visit(ReferencedType(*ty)),
                        crate::ProcedureSpecializationValue::Value(value) => {
                            visit(ReferencedType(value.ty))
                        },
                    }
                }
            }
        }
        for child in self.child_constants() {
            visit(Constant(child));
        }
    }

    /// Physical payload constant-ID children of this value.
    ///
    /// Callable specialization constants identify executable dependencies rather
    /// than payload storage; semantic closure uses
    /// [`Self::visit_semantic_references`] instead. Metadata handles, symbols and
    /// relocation targets remain separate edges.
    pub fn child_constants(&self) -> impl Iterator<Item = ConstId> + '_ {
        let fields = match self {
            Self::Aggregate { fields, .. } | Self::ArrayStorage { fields, .. } => {
                Some(fields.as_slice())
            },
            Self::Storage { .. } => None,
            Self::Error
            | Self::Bool(_)
            | Self::Integer(_)
            | Self::Float(_)
            | Self::String(_)
            | Self::Character(_)
            | Self::Null
            | Self::Type(_)
            | Self::TypeInfo { .. }
            | Self::Any { .. }
            | Self::Code { .. }
            | Self::CodeNode { .. }
            | Self::DataPointer { .. }
            | Self::AbsolutePointer { .. }
            | Self::Procedure { .. }
            | Self::ProcedureAddress { .. }
            | Self::ArrayDescriptor { .. } => None,
        };
        let direct = match self {
            Self::Any { payload, .. } => Some(*payload),
            Self::ArrayDescriptor { data, .. } => Some(*data),
            Self::Storage { .. } => None,
            Self::Error
            | Self::Bool(_)
            | Self::Integer(_)
            | Self::Float(_)
            | Self::String(_)
            | Self::Character(_)
            | Self::Null
            | Self::Type(_)
            | Self::TypeInfo { .. }
            | Self::Code { .. }
            | Self::CodeNode { .. }
            | Self::DataPointer { .. }
            | Self::AbsolutePointer { .. }
            | Self::Procedure { .. }
            | Self::ProcedureAddress { .. }
            | Self::ArrayStorage { .. }
            | Self::Aggregate { .. } => None,
        };
        fields
            .into_iter()
            .flatten()
            .map(|(_, child)| *child)
            .chain(direct)
            .chain(
                match self {
                    Self::Storage { storage, .. } => Some(storage.pieces()),
                    _ => None,
                }
                .into_iter()
                .flatten()
                .map(|piece| piece.source()),
            )
    }
}

/// Whether encoding this logical projection can require original storage or
/// executable interpretations. Missing records are not reference-free values.
pub fn constant_requires_original_storage<V: std::ops::Deref<Target = ConstantValue>>(
    constant: ConstId,
    mut lookup: impl FnMut(ConstId) -> Option<V>,
) -> Option<bool> {
    fn visit<V: std::ops::Deref<Target = ConstantValue>>(
        constant: ConstId,
        lookup: &mut impl FnMut(ConstId) -> Option<V>,
        depth: usize,
    ) -> Option<bool> {
        if depth > crate::MAX_TYPE_NESTING {
            return None;
        }
        let value = lookup(constant)?;
        match &*value {
            ConstantValue::Error => return None,
            ConstantValue::String(_)
            | ConstantValue::TypeInfo { .. }
            | ConstantValue::Any { .. }
            | ConstantValue::Code { .. }
            | ConstantValue::CodeNode { .. }
            | ConstantValue::DataPointer { .. }
            | ConstantValue::ProcedureAddress { .. }
            | ConstantValue::ArrayDescriptor { .. }
            | ConstantValue::ArrayStorage { .. } => return Some(true),
            // A callable value has no storage identity to preserve; emitting
            // it as a constant keeps its function edge, so a folded aggregate
            // of callables need not execute to materialize original storage.
            _ => {},
        }
        for child in value.child_constants() {
            if visit(child, lookup, depth + 1)? {
                return Some(true);
            }
        }
        Some(false)
    }
    visit(constant, &mut lookup, 0)
}

/// The length of a fixed array that can back a view without converting its
/// elements.
pub fn fixed_array_to_view_length_if_compatible(
    source: TypeId,
    target: TypeId,
    types: &TypeInterner,
) -> Option<u64> {
    let (
        Some(Type::FixedArray {
            element: source_element,
            length,
        }),
        Some(Type::ArrayView {
            element: target_element,
        }),
    ) = (types.get(source), types.get(target))
    else {
        return None;
    };
    (source_element == target_element).then_some(*length)
}

pub fn fixed_array_to_view_length_if_compatible_with_records(
    source: TypeId,
    target: TypeId,
    records: &SemanticRecords<'_>,
) -> Option<u64> {
    let source_type = records.type_record(source)?;
    let target_type = records.type_record(target)?;
    let (
        Type::FixedArray {
            element: source_element,
            length,
        },
        Type::ArrayView {
            element: target_element,
        },
    ) = (source_type.as_ref(), target_type.as_ref())
    else {
        return None;
    };
    (source_element == target_element).then_some(*length)
}

/// Convert a fixed-array constant to a view. Empty arrays have null data;
/// nonempty arrays retain their backing value.
pub fn fixed_array_constant_to_view(
    value: &ConstantValue,
    source: TypeId,
    target: TypeId,
    types: &TypeInterner,
    constants: &mut ConstantInterner,
) -> Option<ConstantValue> {
    let length = fixed_array_to_view_length_if_compatible(source, target, types)?;
    fixed_array_view_value(value, source, target, length, |data| constants.intern(data))
}

pub fn fixed_array_constant_to_view_with_construction(
    value: &ConstantValue,
    source: TypeId,
    target: TypeId,
    records: &SemanticRecords<'_>,
    construction: &mut SemanticConstruction<'_>,
) -> Option<ConstantValue> {
    let length = fixed_array_to_view_length_if_compatible_with_records(source, target, records)?;
    fixed_array_view_value(value, source, target, length, |data| {
        construction.intern_constant(data)
    })
}

/// The selected fixed array supplies data only if it has a first element.
/// A zero-length slice of a nonempty allocation is a different operation.
pub(crate) fn fixed_array_view_value(
    value: &ConstantValue,
    source: TypeId,
    target: TypeId,
    length: u64,
    mut intern: impl FnMut(ConstantValue) -> ConstId,
) -> Option<ConstantValue> {
    let ConstantValue::Aggregate {
        ty: backing_type, ..
    } = value
    else {
        return None;
    };
    if *backing_type != source {
        return None;
    }
    let data = intern(if length == 0 {
        ConstantValue::Null
    } else {
        value.clone()
    });
    Some(ConstantValue::ArrayDescriptor {
        ty: target,
        data,
        count: length.into(),
        capacity: None,
    })
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProcedureConstantReferences {
    /// Callable references in root and constant-child traversal order.
    references: Vec<ProcedureConstantReference>,
}

/// How a constant retains an executable callable.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ProcedureConstantReference {
    /// A callable procedure value.
    Procedure(ExecutableCallableIdentity),
    /// An opaque address retaining its exact callable.
    Address(ExecutableCallableIdentity),
}

impl ProcedureConstantReferences {
    /// References in their selected root and edge order.
    pub fn iter(&self) -> impl Iterator<Item = &ProcedureConstantReference> {
        self.references.iter()
    }

    /// Distinct callable owners in first-reference order.
    pub fn into_ordered_callables(self) -> Vec<ExecutableCallableIdentity> {
        let mut seen = BTreeSet::new();
        self.references
            .into_iter()
            .filter_map(|reference| {
                let callable = match reference {
                    ProcedureConstantReference::Procedure(callable)
                    | ProcedureConstantReference::Address(callable) => callable,
                };
                seen.insert(callable.clone()).then_some(callable)
            })
            .collect()
    }

    pub fn into_callables(self) -> BTreeSet<ExecutableCallableIdentity> {
        self.into_ordered_callables().into_iter().collect()
    }
}

pub(crate) fn procedure_references_from<V: std::borrow::Borrow<ConstantValue>>(
    roots: impl IntoIterator<Item = ConstId>,
    mut constant: impl FnMut(ConstId) -> Option<V>,
) -> ProcedureConstantReferences {
    fn visit<V: std::borrow::Borrow<ConstantValue>>(
        id: ConstId,
        seen: &mut BTreeSet<ConstId>,
        seen_references: &mut BTreeSet<ProcedureConstantReference>,
        references: &mut ProcedureConstantReferences,
        constant: &mut impl FnMut(ConstId) -> Option<V>,
    ) {
        if !seen.insert(id) {
            return;
        }
        let Some(value) = constant(id) else {
            return;
        };
        let value = value.borrow();
        match value {
            ConstantValue::Procedure { callable, .. } => {
                let reference = ProcedureConstantReference::Procedure(callable.clone());
                if seen_references.insert(reference.clone()) {
                    references.references.push(reference);
                }
            },
            ConstantValue::ProcedureAddress { callable, .. } => {
                let reference = ProcedureConstantReference::Address(callable.clone());
                if seen_references.insert(reference.clone()) {
                    references.references.push(reference);
                }
            },
            ConstantValue::Error
            | ConstantValue::Bool(_)
            | ConstantValue::Integer(_)
            | ConstantValue::Float(_)
            | ConstantValue::String(_)
            | ConstantValue::Character(_)
            | ConstantValue::Null
            | ConstantValue::Type(_)
            | ConstantValue::TypeInfo { .. }
            | ConstantValue::Any { .. }
            | ConstantValue::Code { .. }
            | ConstantValue::CodeNode { .. }
            | ConstantValue::DataPointer { .. }
            | ConstantValue::AbsolutePointer { .. }
            | ConstantValue::ArrayDescriptor { .. }
            | ConstantValue::ArrayStorage { .. }
            | ConstantValue::Aggregate { .. } => {},
            ConstantValue::Storage { .. } => {},
        }
        for child in value.child_constants() {
            visit(child, seen, seen_references, references, constant);
        }
    }

    let mut references = ProcedureConstantReferences::default();
    let mut seen = BTreeSet::new();
    let mut seen_references = BTreeSet::new();
    for root in roots {
        visit(
            root,
            &mut seen,
            &mut seen_references,
            &mut references,
            &mut constant,
        );
    }
    references
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ArrayConstantFieldError {
    #[error("array constant of `{array}` has non-index field `{name}`")]
    NonIndex { array: String, name: String },
    #[error("array constant of `{array}` initializes index {index} more than once")]
    DuplicateIndex { array: String, index: u64 },
    #[error("array constant of `{array}` has out-of-range index {index} for length {length}")]
    OutOfRange {
        array: String,
        index: u64,
        length: u64,
    },
    #[error("array constant of `{array}` has too many positional fields for length {length}")]
    TooManyPositional { array: String, length: u64 },
}

/// Resolve explicit array indexes and positional values without treating a
/// malformed name as an array position.
pub fn resolve_array_constant_fields(
    fields: &[(Option<String>, ConstId)],
    length: Option<u64>,
    array: &str,
) -> Result<Vec<(u64, ConstId)>, ArrayConstantFieldError> {
    let mut initialized = BTreeSet::new();
    let mut next_positional = 0u64;
    let mut resolved = Vec::with_capacity(fields.len());
    for (name, value) in fields {
        let positional = name.is_none();
        let index = match name {
            Some(name) => name
                .parse::<u64>()
                .map_err(|_| ArrayConstantFieldError::NonIndex {
                    array: array.to_owned(),
                    name: name.clone(),
                })?,
            None => {
                while initialized.contains(&next_positional) {
                    next_positional = next_positional.saturating_add(1);
                }
                let index = next_positional;
                next_positional = next_positional.saturating_add(1);
                index
            },
        };
        if let Some(length) = length
            && index >= length
        {
            if positional {
                return Err(ArrayConstantFieldError::TooManyPositional {
                    array: array.to_owned(),
                    length,
                });
            }
            return Err(ArrayConstantFieldError::OutOfRange {
                array: array.to_owned(),
                index,
                length,
            });
        }
        if !initialized.insert(index) {
            return Err(ArrayConstantFieldError::DuplicateIndex {
                array: array.to_owned(),
                index,
            });
        }
        resolved.push((index, *value));
    }
    Ok(resolved)
}

#[derive(Clone, Debug, Default)]
pub struct ConstantInterner {
    values: crate::record_slots::RecordSlots<ConstantValue>,
    domain: crate::record_slots::ValueRecordDomain,
    ids: crate::interner_index::InternerIndex<std::sync::Arc<ConstantValue>, ConstId>,
}

#[derive(Clone, Copy)]
enum ConstantFingerprintRecords<'a, 'records> {
    Stores {
        constants: &'a ConstantInterner,
        types: &'a TypeInterner,
        aggregates: Option<&'a AggregateStore>,
    },
    Records(&'a SemanticRecords<'records>),
}

impl ConstantFingerprintRecords<'_, '_> {
    fn constant_record(&self, id: ConstId) -> Option<std::sync::Arc<ConstantValue>> {
        match self {
            Self::Stores { constants, .. } => constants.get_shared(id),
            Self::Records(records) => records.constant_record(id),
        }
    }

    fn type_record(&self, id: TypeId) -> Option<std::sync::Arc<crate::Type>> {
        match self {
            Self::Stores { types, .. } => types.get_shared(id),
            Self::Records(records) => records.type_record(id),
        }
    }

    fn contains_float(&self, root: ConstId) -> Option<bool> {
        let mut pending = vec![root];
        let mut seen = std::collections::BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !seen.insert(id) {
                continue;
            }
            let value = self.constant_record(id)?;
            if matches!(value.as_ref(), ConstantValue::Float(_)) {
                return Some(true);
            }
            pending.extend(value.child_constants());
        }
        Some(false)
    }

    fn aggregate_record(
        &self,
        id: crate::AggregateId,
    ) -> Option<std::sync::Arc<crate::AggregateDef>> {
        match self {
            Self::Stores {
                aggregates: Some(store),
                ..
            } => store.get(id).cloned(),
            Self::Stores {
                aggregates: None, ..
            } => None,
            Self::Records(records) => records.aggregate_record(id),
        }
    }

    fn underlying_type(&self, mut id: TypeId) -> Option<std::sync::Arc<crate::Type>> {
        loop {
            let ty = self.type_record(id)?;
            if let crate::Type::Distinct { underlying, .. } = ty.as_ref() {
                id = *underlying;
            } else {
                return Some(ty);
            }
        }
    }

    fn type_fingerprint(&self, id: TypeId) -> Option<SemanticFingerprint> {
        match self {
            Self::Stores {
                types,
                aggregates: Some(aggregates),
                ..
            } => types.stable_fingerprint_with_aggregates(id, aggregates),
            Self::Stores {
                types,
                aggregates: None,
                ..
            } => types.stable_fingerprint(id),
            Self::Records(records) => records.stable_type_fingerprint(id),
        }
    }

    fn stable_fingerprint(&self, id: ConstId) -> Option<SemanticFingerprint> {
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintCalls, 1);
        let result = self.stable_fingerprint_inner(id, &mut BTreeMap::new(), None);
        if let Some((_, bytes)) = result {
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::FingerprintBytesHashed,
                bytes,
            );
        }
        result.map(|(fingerprint, _)| SemanticFingerprint(fingerprint))
    }

    fn stable_fingerprint_inner(
        &self,
        id: ConstId,
        visiting: &mut BTreeMap<ConstId, ()>,
        selected: Option<(TypeId, &crate::TargetSpec)>,
    ) -> Option<([u8; 32], u64)> {
        if visiting.insert(id, ()).is_some() {
            return None;
        }
        let value = self.constant_record(id)?;
        let result = self.stable_fingerprint_value_inner(value.as_ref(), visiting, selected);
        visiting.remove(&id);
        result
    }

    fn stable_fingerprint_value(&self, value: &ConstantValue) -> Option<SemanticFingerprint> {
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintCalls, 1);
        let result = self.stable_fingerprint_value_inner(value, &mut BTreeMap::new(), None);
        if let Some((_, bytes)) = result {
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::FingerprintBytesHashed,
                bytes,
            );
        }
        result.map(|(fingerprint, _)| SemanticFingerprint(fingerprint))
    }
}

/// Lend read-and-append access to an existing constant interner. The borrow
/// can cross to the compiler stack without moving a live owner's lock guard.
pub trait ConstantAppendTarget {
    fn append_constants(&mut self) -> ConstantAppend<'_>;
}

/// An append capability, not a mutable reference to the interner itself.
pub struct ConstantAppend<'a>(&'a mut ConstantInterner);

impl ConstantAppendTarget for ConstantInterner {
    fn append_constants(&mut self) -> ConstantAppend<'_> {
        ConstantAppend(self)
    }
}

impl ConstantAppendTarget for ConstantAppend<'_> {
    fn append_constants(&mut self) -> ConstantAppend<'_> {
        ConstantAppend(self.0)
    }
}

impl std::ops::Deref for ConstantAppend<'_> {
    type Target = ConstantInterner;

    fn deref(&self) -> &Self::Target {
        self.0
    }
}

impl ConstantAppend<'_> {
    pub fn intern(&mut self, value: ConstantValue) -> ConstId {
        self.0.intern(value)
    }
}

impl ConstantInterner {
    pub(crate) fn from_selected_records(
        records: BTreeMap<ConstId, std::sync::Arc<ConstantValue>>,
    ) -> Self {
        let values =
            crate::record_slots::RecordSlots::selected(records.into_iter().map(|(id, record)| {
                (
                    id.interned_index().expect("selected interned constant") as usize,
                    record,
                )
            }));
        Self {
            domain: crate::record_slots::ValueRecordDomain::for_projection(&values),
            values,
            ids: crate::interner_index::InternerIndex::projected(),
        }
    }

    pub fn new() -> Self {
        Self::default()
    }
    pub fn intern(&mut self, value: ConstantValue) -> ConstId {
        if let Some(id) = self.find(&value) {
            return id;
        }
        let index = self.domain.next(self.values.len(), 1);
        let id = ConstId::Interned(index);
        let value = std::sync::Arc::new(value);
        self.values
            .insert(index as usize, std::sync::Arc::clone(&value));
        self.ids.insert(value, id);
        id
    }
    pub fn get(&self, id: ConstId) -> Option<&ConstantValue> {
        self.values
            .get(id.interned_index()? as usize)
            .map(std::sync::Arc::as_ref)
    }
    /// Return the immutable interned value without retaining an interner
    /// borrow. Large strings and aggregate constants are shared with images.
    pub fn get_shared(&self, id: ConstId) -> Option<std::sync::Arc<ConstantValue>> {
        self.values.get(id.interned_index()? as usize).cloned()
    }
    pub(crate) fn interned_records(
        &self,
    ) -> impl Iterator<Item = (ConstId, &std::sync::Arc<ConstantValue>)> {
        self.values
            .indexed()
            .map(|(index, record)| (ConstId::Interned(index as u32), record))
    }
    pub fn find(&self, value: &ConstantValue) -> Option<ConstId> {
        self.ids
            .get(value, || {
                self.interned_records()
                    .map(|(id, record)| (std::sync::Arc::clone(record), id))
                    .collect()
            })
            .copied()
    }
    pub fn len(&self) -> usize {
        self.domain.logical_end(self.values.len())
    }

    pub(crate) fn begin_private_records(&mut self) {
        self.domain.begin_private(self.values.len());
    }

    pub(crate) fn record_cut(&self) -> usize {
        self.values.len()
    }

    pub(crate) fn snapshot_entry_count(&self) -> usize {
        self.len() + self.ids.len()
    }
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn procedure_references(
        &self,
        roots: impl IntoIterator<Item = ConstId>,
    ) -> ProcedureConstantReferences {
        procedure_references_from(roots, |id| self.get_shared(id))
    }

    /// Remove constants interned after `len`, preserving the existing identity
    /// domain. Interning is append-only, so this is the rollback primitive for
    /// fallible remapping transactions.
    pub(crate) fn truncate(&mut self, len: usize) {
        while self.values.len() > len {
            let value = self.values.pop().expect("constant length checked");
            self.ids.remove(value.as_ref());
        }
    }

    /// Return a persistent identity for constants whose value is independent
    /// of the current compiler session. Reflection handles, CodeTree handles,
    /// and foreign capabilities deliberately return `None`: their numeric
    /// IDs or capabilities are not semantic content and must never enter a
    /// reusable cache key. Constants whose types contain nominal aggregates
    /// require `stable_fingerprint_with_aggregates`.
    pub fn stable_fingerprint(
        &self,
        id: ConstId,
        types: &TypeInterner,
    ) -> Option<SemanticFingerprint> {
        ConstantFingerprintRecords::Stores {
            constants: self,
            types,
            aggregates: None,
        }
        .stable_fingerprint(id)
    }

    /// Return a persistent identity using aggregate definition provenance for
    /// types nested in the constant.
    pub fn stable_fingerprint_with_aggregates(
        &self,
        id: ConstId,
        types: &TypeInterner,
        aggregates: &AggregateStore,
    ) -> Option<SemanticFingerprint> {
        ConstantFingerprintRecords::Stores {
            constants: self,
            types,
            aggregates: Some(aggregates),
        }
        .stable_fingerprint(id)
    }

    pub fn stable_fingerprint_value(
        &self,
        value: &ConstantValue,
        types: &TypeInterner,
    ) -> Option<SemanticFingerprint> {
        ConstantFingerprintRecords::Stores {
            constants: self,
            types,
            aggregates: None,
        }
        .stable_fingerprint_value(value)
    }

    pub fn stable_fingerprint_value_with_aggregates(
        &self,
        value: &ConstantValue,
        types: &TypeInterner,
        aggregates: &AggregateStore,
    ) -> Option<SemanticFingerprint> {
        ConstantFingerprintRecords::Stores {
            constants: self,
            types,
            aggregates: Some(aggregates),
        }
        .stable_fingerprint_value(value)
    }

    pub fn verify(&self) -> Result<(), String> {
        for (index, value) in self.values.indexed() {
            if self.find(value) != Some(ConstId::Interned(index as u32)) {
                return Err(format!("constant {index} is not canonical"));
            }
        }
        Ok(())
    }
}

impl SemanticRecords<'_> {
    /// Return a persistent identity for a constant and its records in this
    /// operation's semantic source.
    ///
    /// Reflection and CodeTree handles are session-bound, so constants
    /// containing them have no persistent fingerprint.
    pub fn stable_constant_fingerprint(&self, id: ConstId) -> Option<SemanticFingerprint> {
        ConstantFingerprintRecords::Records(self).stable_fingerprint(id)
    }

    /// Fingerprint a value at its selected type, including selected field
    /// widths for nested floating-point constants.
    pub fn stable_typed_constant_fingerprint(
        &self,
        id: ConstId,
        ty: TypeId,
        target: &crate::TargetSpec,
    ) -> Option<SemanticFingerprint> {
        let records = ConstantFingerprintRecords::Records(self);
        if !records.contains_float(id)? {
            return records.stable_fingerprint(id);
        }
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintCalls, 1);
        let (fingerprint, bytes) =
            records.stable_fingerprint_inner(id, &mut BTreeMap::new(), Some((ty, target)))?;
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::FingerprintBytesHashed, bytes);
        Some(SemanticFingerprint(fingerprint))
    }
}

impl ConstantFingerprintRecords<'_, '_> {
    fn stable_fingerprint_value_inner(
        &self,
        value: &ConstantValue,
        visiting: &mut BTreeMap<ConstId, ()>,
        selected: Option<(TypeId, &crate::TargetSpec)>,
    ) -> Option<([u8; 32], u64)> {
        let mut hasher = crate::CountingHasher::new();
        hasher.update(b"jai-constant-fingerprint-v1\0");
        fn bytes(hasher: &mut crate::CountingHasher, value: &[u8]) {
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value);
        }
        fn type_child(
            hasher: &mut crate::CountingHasher,
            records: &ConstantFingerprintRecords<'_, '_>,
            id: TypeId,
        ) -> Option<()> {
            hasher.update(b"type\0");
            let fingerprint = records.type_fingerprint(id)?;
            bytes(hasher, &fingerprint.0);
            Some(())
        }
        fn constant_child(
            hasher: &mut crate::CountingHasher,
            records: &ConstantFingerprintRecords<'_, '_>,
            visiting: &mut BTreeMap<ConstId, ()>,
            id: ConstId,
            selected: Option<(TypeId, &crate::TargetSpec)>,
        ) -> Option<()> {
            hasher.update(b"constant\0");
            let (fingerprint, hashed_bytes) =
                records.stable_fingerprint_inner(id, visiting, selected)?;
            hasher.add_nested_bytes(hashed_bytes);
            bytes(hasher, &fingerprint);
            Some(())
        }
        fn callable_child(
            hasher: &mut crate::CountingHasher,
            records: &ConstantFingerprintRecords<'_, '_>,
            identity: &ExecutableCallableIdentity,
        ) -> Option<()> {
            hasher.update(b"callable-owner");
            let nested_constant_bytes = std::cell::Cell::new(0u64);
            let identity = identity.stable_fingerprint_bytes(
                |id| {
                    records
                        .type_fingerprint(id)
                        .map(|fingerprint| fingerprint.0.to_vec())
                },
                |_| None,
            )?;
            hasher.add_nested_bytes(nested_constant_bytes.get());
            bytes(hasher, &identity);
            Some(())
        }
        let result = match value {
            ConstantValue::Error => {
                hasher.update(b"error");
                Some(())
            },

            ConstantValue::Bool(value) => {
                hasher.update(b"bool");
                hasher.update(&[*value as u8]);
                Some(())
            },
            ConstantValue::Integer(value) => {
                hasher.update(b"integer");
                bytes(&mut hasher, &value.to_signed_bytes_le());
                Some(())
            },
            ConstantValue::Float(value) => {
                hasher.update(b"float");
                let identity = if let Some((ty, _)) = selected {
                    let width = match self.underlying_type(ty)?.as_ref() {
                        crate::Type::Primitive(crate::PrimitiveType::F32) => crate::FloatWidth::F32,
                        crate::Type::Primitive(crate::PrimitiveType::F64) => crate::FloatWidth::F64,
                        _ => return None,
                    };
                    crate::FloatLiteral::from_bit_pattern(value.bits_at_width(width).ok()?)
                        .value_identity()?
                } else {
                    value.value_identity()?
                };
                bytes(&mut hasher, &identity);
                Some(())
            },
            ConstantValue::String(value) => {
                hasher.update(b"string");
                bytes(&mut hasher, value);
                Some(())
            },
            ConstantValue::Character(value) => {
                hasher.update(b"character");
                hasher.update(&value.to_le_bytes());
                Some(())
            },
            ConstantValue::Null => {
                hasher.update(b"null");
                Some(())
            },
            ConstantValue::Type(id) => {
                hasher.update(b"type-value");
                type_child(&mut hasher, self, *id)
            },
            ConstantValue::TypeInfo { .. }
            | ConstantValue::Code { .. }
            | ConstantValue::CodeNode { .. } => None,
            ConstantValue::Any { witness, payload } => {
                hasher.update(b"any");
                if type_child(&mut hasher, self, *witness).is_none()
                    || constant_child(
                        &mut hasher,
                        self,
                        visiting,
                        *payload,
                        selected.map(|(_, target)| (*witness, target)),
                    )
                    .is_none()
                {
                    return None;
                }
                Some(())
            },
            ConstantValue::DataPointer { target, addend } => {
                hasher.update(b"data-pointer");
                bytes(&mut hasher, target.as_bytes());
                bytes(&mut hasher, &addend.as_bigint().to_signed_bytes_le());
                Some(())
            },
            ConstantValue::AbsolutePointer { ty, address } => {
                hasher.update(b"absolute-pointer");
                type_child(&mut hasher, self, *ty)?;
                bytes(&mut hasher, &address.to_signed_bytes_le());
                Some(())
            },
            ConstantValue::Procedure {
                symbol,
                ty,
                callable,
            } => {
                hasher.update(b"procedure");
                bytes(&mut hasher, symbol.as_bytes());
                if type_child(&mut hasher, self, *ty).is_none()
                    || callable_child(&mut hasher, self, callable).is_none()
                {
                    None
                } else {
                    Some(())
                }
            },
            ConstantValue::ProcedureAddress {
                symbol,
                ty,
                callable,
                callable_signature,
            } => {
                hasher.update(b"procedure-address");
                bytes(&mut hasher, symbol.as_bytes());
                if type_child(&mut hasher, self, *ty).is_none()
                    || callable_signature
                        .is_some_and(|signature| type_child(&mut hasher, self, signature).is_none())
                    || callable_child(&mut hasher, self, callable).is_none()
                {
                    None
                } else {
                    Some(())
                }
            },
            ConstantValue::ArrayDescriptor {
                ty,
                data,
                count,
                capacity,
            } => {
                hasher.update(b"array-descriptor");
                if type_child(&mut hasher, self, *ty).is_none()
                    || constant_child(
                        &mut hasher,
                        self,
                        visiting,
                        *data,
                        selected.map(|(_, target)| (*ty, target)),
                    )
                    .is_none()
                {
                    return None;
                }
                bytes(&mut hasher, &count.to_signed_bytes_le());
                if let Some(capacity) = capacity {
                    hasher.update(&[1]);
                    bytes(&mut hasher, &capacity.to_signed_bytes_le());
                } else {
                    hasher.update(&[0]);
                }
                Some(())
            },
            ConstantValue::ArrayStorage {
                ty,
                fields,
                trailing_bytes,
            } => {
                hasher.update(b"array-storage");
                type_child(&mut hasher, self, *ty)?;
                hasher.update(&(fields.len() as u64).to_le_bytes());
                let element = if selected.is_some() {
                    Some(match self.underlying_type(*ty)?.as_ref() {
                        crate::Type::FixedArray { element, .. }
                        | crate::Type::FixedArraySymbolic { element, .. }
                        | crate::Type::ArrayView { element }
                        | crate::Type::ResizableArray { element } => *element,
                        _ => return None,
                    })
                } else {
                    None
                };
                for (name, value) in fields {
                    if let Some(name) = name {
                        hasher.update(&[1]);
                        bytes(&mut hasher, name.as_bytes());
                    } else {
                        hasher.update(&[0]);
                    }
                    constant_child(
                        &mut hasher,
                        self,
                        visiting,
                        *value,
                        element.zip(selected.map(|(_, target)| target)),
                    )?;
                }
                bytes(&mut hasher, trailing_bytes);
                Some(())
            },
            ConstantValue::Storage { ty, storage } => {
                hasher.update(b"storage");
                type_child(&mut hasher, self, *ty)?;
                hasher.update(&(storage.pieces().len() as u64).to_le_bytes());
                for piece in storage.pieces() {
                    hasher.update(&piece.destination().to_le_bytes());
                    type_child(&mut hasher, self, piece.source_type())?;
                    constant_child(
                        &mut hasher,
                        self,
                        visiting,
                        piece.source(),
                        selected.map(|(_, target)| (piece.source_type(), target)),
                    )?;
                    hasher.update(&piece.source_offset().to_le_bytes());
                    hasher.update(&piece.size().to_le_bytes());
                }
                Some(())
            },
            ConstantValue::Aggregate { ty, fields } => {
                hasher.update(b"aggregate");
                type_child(&mut hasher, self, *ty)?;
                hasher.update(&(fields.len() as u64).to_le_bytes());
                let selected_fields = if selected.is_some() {
                    let selected_types = match self.underlying_type(*ty)?.as_ref() {
                        crate::Type::FixedArray { element, .. }
                        | crate::Type::FixedArraySymbolic { element, .. } => {
                            vec![*element; fields.len()]
                        },
                        crate::Type::Aggregate { definition, .. } => {
                            let definition = self.aggregate_record(*definition)?;
                            definition
                                .resolve_constant_fields(fields)
                                .ok()?
                                .into_iter()
                                .map(|(field, _)| match field {
                                    crate::AggregateConstantField::Member(member) => member.ty(),
                                    crate::AggregateConstantField::UnionTag(tag) => Some(tag.ty),
                                })
                                .collect::<Option<Vec<_>>>()?
                        },
                        _ => return None,
                    };
                    Some(selected_types)
                } else {
                    None
                };
                for (index, (name, value)) in fields.iter().enumerate() {
                    if let Some(name) = name {
                        hasher.update(&[1]);
                        bytes(&mut hasher, name.as_bytes());
                    } else {
                        hasher.update(&[0]);
                    }
                    constant_child(
                        &mut hasher,
                        self,
                        visiting,
                        *value,
                        selected_fields
                            .as_ref()
                            .map(|types| types[index])
                            .zip(selected.map(|(_, target)| target)),
                    )?;
                }
                Some(())
            },
        };
        result.map(|()| hasher.finalize())
    }
}

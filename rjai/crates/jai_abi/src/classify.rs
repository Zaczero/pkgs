//! Target-specific classification of C values and Jai representations.

use jai_semantic_model::{
    AggregateDef, AggregateKind, AggregateStore, LayoutError, LayoutId, LayoutStore, PrimitiveType,
    SemanticRecords, TargetAbi, TargetSpec, Type, TypeId, TypeInterner,
};

use crate::AbiError;
use crate::plan::canonical::{TypedValue, ValueKind};
use crate::plan::{AbiScalar, Alignment, Extension, IntegerWidth, ValueLayout};

mod aapcs64;
mod payload;
mod sysv;
mod wasm;

pub(crate) use aapcs64::{Aapcs64Hfa, Aapcs64TypeClassification, Aapcs64ValueKind};
pub(crate) use sysv::{SysVDirectClassification, SysVPiece, SysVTypeClassification};
pub(crate) use wasm::{WasmPassing, WasmTypeClassification};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EightbyteClass {
    NoClass,
    Integer,
    Sse,
    Memory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeClassification {
    pub ty: TypeId,
    pub size: u64,
    pub align: u64,
    pub classes: Vec<EightbyteClass>,
}

enum AbiInput<'a> {
    Stores {
        types: &'a TypeInterner,
        aggregates: &'a AggregateStore,
    },
    Records(SemanticRecords<'a>),
}

impl AbiInput<'_> {
    fn type_record(&self, ty: TypeId) -> Option<std::sync::Arc<Type>> {
        match self {
            Self::Stores { types, .. } => types.get_shared(ty),
            Self::Records(records) => records.type_record(ty),
        }
    }

    fn aggregate_record(
        &self,
        aggregate: jai_semantic_model::AggregateId,
    ) -> Option<std::sync::Arc<AggregateDef>> {
        match self {
            Self::Stores { aggregates, .. } => aggregates.get_finalized(aggregate).cloned(),
            Self::Records(records) => records.finalized_aggregate_record(aggregate),
        }
    }

    fn layout_of(
        &self,
        layouts: &mut LayoutStore,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<jai_semantic_model::LayoutId, LayoutError> {
        match self {
            Self::Stores { types, aggregates } => layouts.layout_of(types, aggregates, ty, target),
            Self::Records(records) => layouts.layout_of_records(records, ty, target),
        }
    }

    fn at_demand(&self, error: LayoutError, ty: TypeId) -> LayoutError {
        match self {
            Self::Stores { types, aggregates } => error.at_demand(types, aggregates, ty),
            Self::Records(_) => error,
        }
    }
}

pub(super) struct Representation {
    pub(super) ty: TypeId,
    pub(super) record: std::sync::Arc<Type>,
    // Present for a terminal aggregate when enum representations were requested.
    aggregate: Option<AggregateKind>,
}

/// Follow only representation links, not aggregate payloads or recursive pointer knots.
/// Missing records are diagnosed at the missing ID; cycle diagnostics can name the
/// original Win64 value rather than the repeated representation.
pub(super) fn peel_representation<const ENUMS: bool>(
    root: TypeId,
    type_record: impl Fn(TypeId) -> Option<std::sync::Arc<Type>>,
    aggregate_record: impl Fn(jai_semantic_model::AggregateId) -> Option<std::sync::Arc<AggregateDef>>,
    missing_underlying: &str,
    cycle_at_root: bool,
) -> Result<Representation, AbiError> {
    let mut ty = root;
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let record = type_record(ty).ok_or(AbiError::MissingType(ty))?;
        let next = match record.as_ref() {
            Type::Distinct { underlying, .. } => *underlying,
            Type::Aggregate { definition, .. } if ENUMS => {
                let aggregate = aggregate_record(*definition).ok_or_else(|| {
                    AbiError::MissingAggregate(format!("definition {}", definition.0))
                })?;
                if !matches!(
                    aggregate.key.kind,
                    AggregateKind::Enum | AggregateKind::EnumFlags
                ) {
                    return Ok(Representation {
                        ty,
                        record,
                        aggregate: Some(aggregate.key.kind),
                    });
                }
                aggregate
                    .underlying
                    .ok_or_else(|| AbiError::UnsupportedType {
                        ty,
                        message: missing_underlying.into(),
                    })?
            },
            _ => {
                return Ok(Representation {
                    ty,
                    record,
                    aggregate: None,
                });
            },
        };
        if !seen.insert(ty) {
            return Err(AbiError::UnsupportedType {
                ty: if cycle_at_root { root } else { ty },
                message: "cyclic ABI representation".into(),
            });
        }
        ty = next;
    }
}

const SYSV_MAX_REGISTER_BYTES: u64 = 16;

pub struct AbiClassifier<'a> {
    input: AbiInput<'a>,
    pub(super) target: TargetSpec,
    pub(super) layouts: LayoutStore,
    #[cfg(test)]
    classification_visits: usize,
}

impl<'a> AbiClassifier<'a> {
    pub(super) fn c_default_promotion(
        &self,
        ty: TypeId,
    ) -> Result<crate::CDefaultPromotion, AbiError> {
        match &self.input {
            AbiInput::Stores { types, aggregates } => {
                crate::c_default_promotion(types, Some(aggregates), ty)
            },
            AbiInput::Records(records) => crate::c::c_default_promotion_from_records(records, ty),
        }
    }

    fn representation<const ENUMS: bool>(
        &self,
        ty: TypeId,
        cycle_at_root: bool,
    ) -> Result<Representation, AbiError> {
        peel_representation::<ENUMS>(
            ty,
            |id| self.input.type_record(id),
            |id| self.input.aggregate_record(id),
            "enum has no underlying type",
            cycle_at_root,
        )
    }

    fn storage_representation(
        &self,
        ty: TypeId,
        usage: ValueUse,
    ) -> Result<StorageRepresentation, AbiError> {
        self.storage_kind(self.representation::<true>(ty, false)?, usage)
    }

    fn storage_kind(
        &self,
        repr: Representation,
        usage: ValueUse,
    ) -> Result<StorageRepresentation, AbiError> {
        let Representation {
            ty,
            record,
            aggregate,
        } = repr;
        match record.as_ref() {
            Type::Distinct { .. } => unreachable!("representation walk peeled distinct types"),
            Type::Aggregate { .. } if aggregate == Some(AggregateKind::Interface) => {
                Err(AbiError::UnsupportedType {
                    ty,
                    message: "interface has no ABI layout".into(),
                })
            },
            Type::Aggregate { .. } => Ok(StorageRepresentation::Aggregate),
            // A void in a Jai tuple is a real ordinal, not an absent result.
            // It is not a standalone storage type for C classification.
            Type::Primitive(PrimitiveType::Void) if usage != ValueUse::Storage => {
                Ok(StorageRepresentation::Marker)
            },
            Type::ResizableArray { .. } => Ok(StorageRepresentation::ResizableArray),
            Type::FixedArray { .. }
            | Type::ArrayView { .. }
            | Type::Primitive(PrimitiveType::String | PrimitiveType::Any) => {
                Ok(StorageRepresentation::Aggregate)
            },
            // Only a private SSA result bypasses Jai's byte-sized bool storage.
            Type::Primitive(PrimitiveType::Bool) => Ok(StorageRepresentation::Scalar(
                AbiScalar::Integer(match usage {
                    ValueUse::DirectResult => IntegerWidth::W1,
                    ValueUse::JaiStorage | ValueUse::Storage => IntegerWidth::W8,
                }),
            )),
            Type::Primitive(primitive)
                if primitive.integer_representation(&self.target).is_some() =>
            {
                let width = primitive
                    .integer_representation(&self.target)
                    .and_then(|representation| IntegerWidth::from_bits(representation.bits))
                    .ok_or_else(|| AbiError::UnsupportedType {
                        ty,
                        message: "integer has no supported storage width".into(),
                    })?;
                Ok(StorageRepresentation::Scalar(AbiScalar::Integer(width)))
            },
            Type::Primitive(PrimitiveType::F32) => {
                Ok(StorageRepresentation::Scalar(AbiScalar::Float32))
            },
            Type::Primitive(PrimitiveType::F64) => {
                Ok(StorageRepresentation::Scalar(AbiScalar::Float64))
            },
            Type::RecursiveAlias { .. }
            | Type::Pointer { .. }
            | Type::Procedure { .. }
            | Type::Primitive(
                PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode,
            ) => Ok(StorageRepresentation::Scalar(AbiScalar::Pointer)),
            _ => Err(AbiError::UnsupportedType {
                ty,
                message: "type has no completed native representation".into(),
            }),
        }
    }

    pub(super) fn jai_value(
        &mut self,
        ty: TypeId,
        usage: ValueUse,
    ) -> Result<(TypedValue, StorageRepresentation, LayoutId), AbiError> {
        let representation = self.storage_representation(ty, usage)?;
        let id = self.layout_id(ty)?;
        let layout = self.layouts.get(id).expect("resolved Jai value");
        let kind = representation.kind();
        Ok((
            TypedValue {
                ty,
                layout: ValueLayout::new(layout.size, Alignment::new(layout.align)?),
                kind,
            },
            representation,
            id,
        ))
    }

    /// Exact storage lanes of a small snapshot. Do not combine bytes into an
    /// integer: one lane may be a pointer or be undefined independently.
    pub(super) fn dense_lanes(&mut self, mut id: LayoutId) -> Result<Option<DenseLanes>, AbiError> {
        // A singleton wrapper needs no stack. After one split, a further
        // split would require more than two lanes.
        let mut pending = None;
        let mut first = None;
        loop {
            match self.snapshot_node(id)? {
                None => return Ok(None),
                Some(SnapshotNode::Children(left, right)) => {
                    if let Some(right) = right {
                        if pending.is_some() || first.is_some() {
                            return Ok(None);
                        }
                        pending = Some(right);
                    }
                    id = left;
                },
                Some(SnapshotNode::Leaf(scalar)) => {
                    let Some(next) = pending.take() else {
                        return Ok(Some(match first {
                            Some(previous) => DenseLanes::Two([previous, scalar]),
                            None => DenseLanes::One(scalar),
                        }));
                    };
                    first = Some(scalar);
                    id = next;
                },
            }
        }
    }

    fn snapshot_node(&mut self, id: LayoutId) -> Result<Option<SnapshotNode>, AbiError> {
        use jai_semantic_model::LayoutIdentity;
        let layout = self.layouts.get(id).expect("resolved snapshot layout");
        let word = self.target.pointer_size();
        if layout.size == 0 || layout.size > 2 * word {
            return Ok(None);
        }
        let scalar = match layout.identity {
            LayoutIdentity::Pointer => AbiScalar::Pointer,
            LayoutIdentity::TargetInteger => {
                let Some(width) = IntegerWidth::from_bits((layout.size * 8) as u16) else {
                    return Ok(None);
                };
                AbiScalar::Integer(width)
            },
            LayoutIdentity::PhysicalAggregate(_) => return Ok(None),
            LayoutIdentity::Semantic(ty) => {
                let repr = self.representation::<true>(ty, false)?;
                match repr.record.as_ref() {
                    Type::FixedArray {
                        element,
                        length: length @ 1..=2,
                    } => {
                        let child = self.layout_id(*element)?;
                        return Ok(Some(SnapshotNode::Children(
                            child,
                            (*length == 2).then_some(child),
                        )));
                    },
                    Type::FixedArray { .. } | Type::ResizableArray { .. } => return Ok(None),
                    Type::Aggregate { .. } if repr.aggregate == Some(AggregateKind::Union) => {
                        return Ok(None);
                    },
                    _ => {},
                }
                match self.storage_kind(repr, ValueUse::Storage)? {
                    StorageRepresentation::Scalar(scalar) => scalar,
                    StorageRepresentation::Aggregate => {
                        return Ok(dense_fields(&self.layouts, layout));
                    },
                    StorageRepresentation::Marker | StorageRepresentation::ResizableArray => {
                        return Ok(None);
                    },
                }
            },
        };
        Ok(
            (layout.size <= word && layout.size == scalar.byte_size(word))
                .then_some(SnapshotNode::Leaf(scalar)),
        )
    }

    pub(crate) fn is_empty_record(&self, ty: TypeId) -> Result<bool, AbiError> {
        let Representation { record, .. } = self.representation::<false>(ty, false)?;
        match record.as_ref() {
            Type::Aggregate { definition, .. } => {
                let aggregate = self.input.aggregate_record(*definition).ok_or_else(|| {
                    AbiError::MissingAggregate(format!("definition {}", definition.0))
                })?;
                Ok(matches!(
                    aggregate.key.kind,
                    AggregateKind::Struct | AggregateKind::Union
                ) && aggregate
                    .field_records()
                    .map_err(|_| AbiError::MissingAggregate(aggregate.key.qualified_name.clone()))?
                    .is_empty())
            },
            _ => Ok(false),
        }
    }

    pub fn new(
        types: &'a TypeInterner,
        aggregates: &'a AggregateStore,
        target: TargetSpec,
    ) -> Self {
        Self {
            input: AbiInput::Stores { types, aggregates },
            target,
            layouts: LayoutStore::new(),
            #[cfg(test)]
            classification_visits: 0,
        }
    }

    /// Classify one live semantic operation through its owner-authenticated
    /// records, with a layout cache owned by this classifier.
    pub fn from_records(records: SemanticRecords<'a>, target: TargetSpec) -> Self {
        Self {
            input: AbiInput::Records(records),
            target,
            layouts: LayoutStore::new(),
            #[cfg(test)]
            classification_visits: 0,
        }
    }

    pub fn layouts(&self) -> &LayoutStore {
        &self.layouts
    }

    /// Transfer the layouts computed while planning to the consumer of this classifier.
    pub fn into_layouts(self) -> LayoutStore {
        self.layouts
    }

    pub fn classify_type(&mut self, ty: TypeId) -> Result<TypeClassification, AbiError> {
        let mut classification = self.classify_sysv(ty, false)?;
        // Preserve the public one-class-per-eightbyte view without imposing its
        // output size on typed classification and transport planning.
        if classification.size > SYSV_MAX_REGISTER_BYTES {
            let count = usize::try_from(classification.size.div_ceil(8)).map_err(|_| {
                AbiError::UnsupportedType {
                    ty,
                    message: "SysV classification size exceeds the host index range".into(),
                }
            })?;
            classification.classes.resize(count, EightbyteClass::Memory);
        }
        Ok(TypeClassification {
            ty,
            size: classification.size,
            align: classification.align,
            classes: classification.classes,
        })
    }

    // Only a top-level C scalar has an extension contract. A one-field
    // record still follows its target's aggregate coercion rules.
    fn narrow_c_integer(&self, ty: TypeId) -> Result<Option<(AbiScalar, Extension)>, AbiError> {
        let record = self.representation::<true>(ty, false)?.record;
        Ok(extended_c_integer(self.target.abi(), &record))
    }

    pub(crate) fn classify_sysv_type(
        &mut self,
        ty: TypeId,
    ) -> Result<SysVTypeClassification, AbiError> {
        self.classify_sysv(ty, true)
    }

    fn classify_sysv(
        &mut self,
        ty: TypeId,
        capture_sources: bool,
    ) -> Result<SysVTypeClassification, AbiError> {
        let (_, layout) = self.layout_of(ty)?;
        if capture_sources
            && layout.size <= 2
            && let Some((scalar, extension)) = self.narrow_c_integer(ty)?
        {
            return sysv::narrow_scalar(scalar, extension, layout.size, layout.align);
        }
        let kind = capture_sources
            .then(|| {
                self.storage_representation(ty, ValueUse::Storage)
                    .map(StorageRepresentation::kind)
            })
            .transpose()?;
        if layout.size > SYSV_MAX_REGISTER_BYTES {
            return Ok(SysVTypeClassification {
                size: layout.size,
                align: layout.align,
                kind,
                classes: vec![EightbyteClass::Memory],
                direct: None,
            });
        }
        let mut walk = sysv::SysVWalk::new(ty, layout.size, capture_sources)?;
        // SysV passes aggregates whose required alignment exceeds 16 bytes
        // indirectly, even when their payload would otherwise fit in two
        // eightbytes.  This is observable for explicit `#align 32` Jai
        // layouts and for C `__attribute__((aligned(32)))` records.
        if layout.align > 16 {
            walk.classes.fill(EightbyteClass::Memory);
        } else {
            self.classify_into(ty, 0, &mut walk)?;
        }
        let direct = if !capture_sources
            || walk.classes.contains(&EightbyteClass::Memory)
            || walk
                .classes
                .iter()
                .all(|class| *class == EightbyteClass::NoClass)
        {
            None
        } else {
            Some(sysv::direct_classification(&walk)?)
        };
        Ok(SysVTypeClassification {
            size: layout.size,
            align: layout.align,
            kind,
            classes: walk.classes,
            direct,
        })
    }

    pub(super) fn classify_win64_type(
        &mut self,
        ty: TypeId,
    ) -> Result<(TypedValue, EightbyteClass), AbiError> {
        let (_, layout) = self.layout_of(ty)?;
        // Clang's MS C empty struct extension has four bytes of storage. Neither
        // dropping it nor passing a pointer to zero bytes implements that ABI.
        if layout.size == 0 {
            return Err(AbiError::UnsupportedType {
                ty,
                message: "zero-sized values cannot cross the Win64 C ABI by value; use an explicit foreign layout".into(),
            });
        }
        let Representation { record, .. } = self.representation::<false>(ty, true)?;
        let class = match record.as_ref() {
            Type::Primitive(PrimitiveType::F32 | PrimitiveType::F64) => EightbyteClass::Sse,
            Type::Primitive(PrimitiveType::String | PrimitiveType::Any) => EightbyteClass::Memory,
            Type::Primitive(PrimitiveType::S128 | PrimitiveType::U128) => EightbyteClass::Memory,
            // A Jai fixed-array value uses Win64's indirect aggregate path.
            Type::FixedArray { .. } => EightbyteClass::Memory,
            Type::ArrayView { .. } | Type::ResizableArray { .. } => EightbyteClass::Memory,
            Type::Primitive(_) | Type::Pointer { .. } | Type::Procedure { .. } => {
                EightbyteClass::Integer
            },
            _ if matches!(layout.size, 1 | 2 | 4 | 8) => EightbyteClass::Integer,
            _ => EightbyteClass::Memory,
        };
        Ok((
            TypedValue {
                ty,
                layout: ValueLayout::new(layout.size, Alignment::new(layout.align)?),
                kind: if layout.size == 1
                    && let Some((scalar, _)) = self.narrow_c_integer(ty)?
                {
                    ValueKind::Scalar(scalar)
                } else {
                    self.storage_representation(ty, ValueUse::Storage)?.kind()
                },
            },
            class,
        ))
    }

    fn classify_into(
        &mut self,
        ty: TypeId,
        base: u64,
        walk: &mut sysv::SysVWalk,
    ) -> Result<(), AbiError> {
        #[cfg(test)]
        {
            self.classification_visits += 1;
        }
        let definition = self
            .input
            .type_record(ty)
            .ok_or(AbiError::MissingType(ty))?;
        match definition.as_ref() {
            Type::Aggregate { definition, .. } => {
                sysv::classify_aggregate(self, ty, *definition, base, walk)
            },
            definition => sysv::classify_scalar_or_array(self, ty, definition, base, walk),
        }
    }

    fn layout_id(&mut self, ty: TypeId) -> Result<LayoutId, AbiError> {
        self.input
            .layout_of(&mut self.layouts, ty, &self.target)
            .map_err(AbiError::Layout)
    }

    fn layout_of(
        &mut self,
        ty: TypeId,
    ) -> Result<(LayoutId, jai_semantic_model::Layout), AbiError> {
        let id = self.layout_id(ty)?;
        let Some(layout) = self.layouts.get(id) else {
            let error = LayoutError::UnsupportedType("missing published layout".into());
            return Err(AbiError::Layout(self.input.at_demand(error, ty)));
        };
        let layout = layout.clone();
        Ok((id, layout))
    }

    fn type_size(&mut self, ty: TypeId) -> Result<u64, AbiError> {
        Ok(self.layout_of(ty)?.1.size)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ValueUse {
    Storage,
    JaiStorage,
    DirectResult,
}

enum SnapshotNode {
    Leaf(AbiScalar),
    Children(LayoutId, Option<LayoutId>),
}

fn dense_fields(
    layouts: &LayoutStore,
    layout: &jai_semantic_model::Layout,
) -> Option<SnapshotNode> {
    let fields = &layout.fields;
    if !(1..=2).contains(&fields.len()) {
        return None;
    }
    let mut offset = 0;
    for field in fields {
        let size = layouts.get(field.layout)?.size;
        if size == 0 || field.role.overlay_group().is_some() || field.offset != offset {
            return None;
        }
        offset = offset.checked_add(size)?;
    }
    (offset == layout.size)
        .then(|| SnapshotNode::Children(fields[0].layout, fields.get(1).map(|field| field.layout)))
}

#[derive(Clone, Copy)]
pub(super) enum DenseLanes {
    One(AbiScalar),
    Two([AbiScalar; 2]),
}

impl DenseLanes {
    pub(super) fn as_slice(&self) -> &[AbiScalar] {
        match self {
            Self::One(lane) => std::slice::from_ref(lane),
            Self::Two(lanes) => lanes,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum StorageRepresentation {
    Marker,
    Scalar(AbiScalar),
    Aggregate,
    ResizableArray,
}

impl StorageRepresentation {
    fn kind(self) -> ValueKind {
        match self {
            Self::Scalar(scalar) => ValueKind::Scalar(scalar),
            Self::Marker => ValueKind::Marker,
            Self::Aggregate | Self::ResizableArray => ValueKind::Aggregate,
        }
    }
}

pub fn classify_type(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: TargetSpec,
    ty: TypeId,
) -> Result<TypeClassification, AbiError> {
    AbiClassifier::new(types, aggregates, target).classify_type(ty)
}

/// Top-level C parameter/result extension, never an aggregate coercion.
/// Compiler-inserted calls with fixed scalar signatures use this same policy.
pub fn extended_c_integer(abi: TargetAbi, record: &Type) -> Option<(AbiScalar, Extension)> {
    let Type::Primitive(primitive) = record else {
        return None;
    };
    match abi {
        TargetAbi::SysV | TargetAbi::DarwinArm64 | TargetAbi::Wasm => {},
        TargetAbi::Win64 if *primitive == PrimitiveType::Bool => {},
        TargetAbi::Win64 | TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 => return None,
    }
    let (width, extension) = match primitive {
        PrimitiveType::Bool => (IntegerWidth::W1, Extension::Zero),
        PrimitiveType::S8 => (IntegerWidth::W8, Extension::Sign),
        PrimitiveType::U8 => (IntegerWidth::W8, Extension::Zero),
        PrimitiveType::S16 => (IntegerWidth::W16, Extension::Sign),
        PrimitiveType::U16 => (IntegerWidth::W16, Extension::Zero),
        _ => return None,
    };
    Some((AbiScalar::Integer(width), extension))
}

#[cfg(test)]
mod tests;

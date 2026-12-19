use std::collections::BTreeSet;

use jai_semantic_model::{AggregateKind, LayoutIdentity, PrimitiveType, TargetAbi, Type, TypeId};

use super::AbiClassifier;
use crate::AbiError;
use crate::plan::canonical::{TypedValue, ValueKind};
use crate::plan::{AbiScalar, Alignment, CoercionShape, Extension, IntegerWidth, ValueLayout};

#[derive(Clone, Debug)]
pub(crate) struct WasmTypeClassification {
    pub value: TypedValue,
    pub passing: WasmPassing,
}

#[derive(Clone, Debug)]
pub(crate) enum WasmPassing {
    Ignore,
    Direct {
        shape: CoercionShape,
        scalar: AbiScalar,
        extension: Extension,
        source_offset: u64,
        source_size: u64,
    },
    Indirect,
}

#[derive(Clone, Copy, Debug)]
struct ScalarRepresentation {
    scalar: AbiScalar,
    extension: Extension,
}

#[derive(Clone, Copy, Debug)]
struct ScalarLeaf {
    scalar: AbiScalar,
    size: u64,
    natural_alignment: u64,
    offset: u64,
}

#[derive(Clone, Copy, Debug)]
enum LeafSet {
    Empty,
    One(ScalarLeaf),
    Many,
}

impl LeafSet {
    fn append(self, other: Self) -> Self {
        match (self, other) {
            (Self::Many, _) | (_, Self::Many) => Self::Many,
            (Self::Empty, other) => other,
            (this, Self::Empty) => this,
            (Self::One(_), Self::One(_)) => Self::Many,
        }
    }
}

impl AbiClassifier<'_> {
    pub(crate) fn classify_wasm_type(
        &mut self,
        ty: TypeId,
    ) -> Result<WasmTypeClassification, AbiError> {
        if self.target.abi() != TargetAbi::Wasm {
            return Err(AbiError::UnsupportedTargetAbi {
                target: self.target.target(),
                abi: self.target.abi(),
            });
        }
        let (_, layout) = self.layout_of(ty)?;
        if let Some(representation) = self.scalar_representation(ty)? {
            let value = TypedValue {
                ty,
                layout: ValueLayout::new(layout.size, Alignment::new(layout.align)?),
                kind: ValueKind::Scalar(representation.scalar),
            };
            return Ok(WasmTypeClassification {
                value,
                passing: WasmPassing::Direct {
                    shape: CoercionShape::Scalar(representation.scalar),
                    scalar: representation.scalar,
                    extension: representation.extension,
                    source_offset: 0,
                    source_size: layout.size,
                },
            });
        }

        let value = TypedValue {
            ty,
            layout: ValueLayout::new(layout.size, Alignment::new(layout.align)?),
            kind: ValueKind::Aggregate,
        };
        if self.is_empty_wasm_record(ty)? {
            return Ok(WasmTypeClassification {
                value,
                passing: WasmPassing::Ignore,
            });
        }

        let top_level_array = self.is_top_level_array(ty)?;
        let singleton = if top_level_array {
            None
        } else {
            self.singleton_leaf(ty)?
        };
        let passing = match singleton {
            Some(ScalarLeaf {
                scalar,
                size,
                natural_alignment,
                offset,
            }) if size == layout.size && layout.align <= natural_alignment => WasmPassing::Direct {
                shape: CoercionShape::SourceType(ty),
                scalar,
                extension: Extension::None,
                source_offset: offset,
                source_size: size,
            },
            _ => WasmPassing::Indirect,
        };
        Ok(WasmTypeClassification { value, passing })
    }

    fn scalar_representation(&self, ty: TypeId) -> Result<Option<ScalarRepresentation>, AbiError> {
        let super::Representation {
            ty,
            record,
            aggregate,
        } = self.representation::<true>(ty, false)?;
        if let Some((scalar, extension)) = super::extended_c_integer(self.target.abi(), &record) {
            return Ok(Some(ScalarRepresentation { scalar, extension }));
        }
        match record.as_ref() {
            Type::Distinct { .. } => unreachable!("representation walk peeled distinct types"),
            Type::Aggregate { .. } if aggregate == Some(AggregateKind::Interface) => {
                Err(unsupported(ty, "interface has no ABI layout"))
            },
            Type::Aggregate { .. } => Ok(None),
            Type::Primitive(PrimitiveType::F32) => Ok(Some(ScalarRepresentation {
                scalar: AbiScalar::Float32,
                extension: Extension::None,
            })),
            Type::Primitive(PrimitiveType::F64) => Ok(Some(ScalarRepresentation {
                scalar: AbiScalar::Float64,
                extension: Extension::None,
            })),
            Type::Primitive(
                PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode,
            )
            | Type::RecursiveAlias { .. }
            | Type::Pointer { .. }
            | Type::Procedure { .. } => Ok(Some(ScalarRepresentation {
                scalar: AbiScalar::Pointer,
                extension: Extension::None,
            })),
            Type::Primitive(PrimitiveType::Void) => {
                Err(unsupported(ty, "void has no ABI value representation"))
            },
            Type::Primitive(PrimitiveType::String | PrimitiveType::Any)
            | Type::FixedArray { .. }
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => Ok(None),
            Type::Primitive(primitive) => {
                let integer = primitive
                    .integer_representation(&self.target)
                    .ok_or_else(|| unsupported(ty, "primitive has no wasm C representation"))?;
                let width = IntegerWidth::from_bits(integer.bits)
                    .ok_or_else(|| unsupported(ty, "integer has no wasm ABI width"))?;
                Ok(Some(ScalarRepresentation {
                    scalar: AbiScalar::Integer(width),
                    extension: Extension::None,
                }))
            },
            Type::Null
            | Type::Error
            | Type::Parameter { .. }
            | Type::Unknown { .. }
            | Type::DependentMember(_)
            | Type::UntypedInteger
            | Type::UntypedFloat
            | Type::FixedArraySymbolic { .. } => Err(unsupported(ty, "unresolved type")),
        }
    }

    fn is_empty_wasm_record(&mut self, ty: TypeId) -> Result<bool, AbiError> {
        let super::Representation { ty, record, .. } = self.representation::<false>(ty, false)?;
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
                    .is_empty()
                    && aggregate.union_tag.is_none()
                    && self.layout_of(ty)?.1.size == 0)
            },
            _ => Ok(false),
        }
    }

    fn is_top_level_array(&self, ty: TypeId) -> Result<bool, AbiError> {
        let super::Representation { record, .. } = self.representation::<false>(ty, false)?;
        Ok(matches!(record.as_ref(), Type::FixedArray { .. }))
    }

    fn singleton_leaf(&mut self, ty: TypeId) -> Result<Option<ScalarLeaf>, AbiError> {
        match self.walk_type(ty, 0, &mut BTreeSet::new())? {
            LeafSet::One(leaf) => Ok(Some(leaf)),
            LeafSet::Empty | LeafSet::Many => Ok(None),
        }
    }

    fn walk_type(
        &mut self,
        ty: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<LeafSet, AbiError> {
        if !active.insert(ty) {
            return Err(unsupported(ty, "recursive aggregate has no ABI singleton"));
        }
        let result = self.walk_type_inner(ty, base, active);
        active.remove(&ty);
        result
    }

    fn walk_type_inner(
        &mut self,
        ty: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<LeafSet, AbiError> {
        if let Some(representation) = self.scalar_representation(ty)? {
            let layout = self.layout_of(ty)?.1;
            return Ok(LeafSet::One(ScalarLeaf {
                scalar: representation.scalar,
                size: layout.size,
                natural_alignment: layout.align,
                offset: base,
            }));
        }
        let record = self
            .input
            .type_record(ty)
            .ok_or(AbiError::MissingType(ty))?;
        match record.as_ref() {
            Type::Distinct { underlying, .. } => self.walk_type(*underlying, base, active),
            Type::FixedArray { element, length } => {
                if *length == 0 {
                    return Ok(LeafSet::Empty);
                }
                let element_leaves = self.walk_type(*element, base, active)?;
                if *length == 1 || matches!(element_leaves, LeafSet::Empty) {
                    return Ok(element_leaves);
                }
                Ok(LeafSet::Many)
            },
            Type::Aggregate { definition, .. } => {
                let aggregate = self.input.aggregate_record(*definition).ok_or_else(|| {
                    AbiError::MissingAggregate(format!("definition {}", definition.0))
                })?;
                if matches!(
                    aggregate.key.kind,
                    AggregateKind::Enum | AggregateKind::EnumFlags
                ) {
                    return self.walk_type(
                        aggregate
                            .underlying
                            .ok_or_else(|| unsupported(ty, "enum has no underlying type"))?,
                        base,
                        active,
                    );
                }
                let (_, layout) = self.layout_of(ty)?;
                if layout
                    .fields
                    .iter()
                    .any(|field| field.role.is_typed_alias())
                {
                    return Ok(LeafSet::Many);
                }
                let mut leaves = LeafSet::Empty;
                for field in layout.storage_fields() {
                    let offset = base
                        .checked_add(field.offset)
                        .ok_or_else(|| unsupported(ty, "aggregate field offset overflows"))?;
                    let field_leaves = self.walk_layout(field.layout, ty, offset, active)?;
                    leaves = leaves.append(field_leaves);
                    if matches!(leaves, LeafSet::Many) {
                        return Ok(LeafSet::Many);
                    }
                }
                Ok(leaves)
            },
            Type::Primitive(PrimitiveType::String | PrimitiveType::Any)
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => {
                let (_, layout) = self.layout_of(ty)?;
                self.walk_fields(
                    layout
                        .physical_fields()
                        .map(|field| (field.layout, field.offset))
                        .collect(),
                    ty,
                    base,
                    active,
                )
            },
            Type::Primitive(PrimitiveType::Void) => {
                Err(unsupported(ty, "void has no ABI value representation"))
            },
            // Only a pointer-only HIR alias can issue this nominal pointer knot.
            Type::RecursiveAlias { .. }
            | Type::Pointer { .. }
            | Type::Procedure { .. }
            | Type::Primitive(_)
            | Type::FixedArraySymbolic { .. }
            | Type::Null
            | Type::Error
            | Type::Parameter { .. }
            | Type::Unknown { .. }
            | Type::DependentMember(_)
            | Type::UntypedInteger
            | Type::UntypedFloat => Err(unsupported(ty, "type has no wasm C representation")),
        }
    }

    fn walk_fields(
        &mut self,
        fields: Vec<(jai_semantic_model::LayoutId, u64)>,
        owner: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<LeafSet, AbiError> {
        let mut leaves = LeafSet::Empty;
        for (layout, offset) in fields {
            let absolute = base
                .checked_add(offset)
                .ok_or_else(|| unsupported(owner, "physical field offset overflows"))?;
            leaves = leaves.append(self.walk_layout(layout, owner, absolute, active)?);
            if matches!(leaves, LeafSet::Many) {
                break;
            }
        }
        Ok(leaves)
    }

    fn walk_layout(
        &mut self,
        layout_id: jai_semantic_model::LayoutId,
        owner: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<LeafSet, AbiError> {
        let layout = self
            .layouts
            .get(layout_id)
            .cloned()
            .ok_or_else(|| AbiError::InvalidPlan("physical layout child is missing".into()))?;
        if layout.size == 0 {
            return Ok(LeafSet::Empty);
        }
        match layout.identity {
            LayoutIdentity::Semantic(ty) => self.walk_type(ty, base, active),
            LayoutIdentity::Pointer => Ok(LeafSet::One(ScalarLeaf {
                scalar: AbiScalar::Pointer,
                size: layout.size,
                natural_alignment: layout.align,
                offset: base,
            })),
            LayoutIdentity::TargetInteger => {
                let bits = layout
                    .size
                    .checked_mul(8)
                    .and_then(|bits| u16::try_from(bits).ok())
                    .and_then(IntegerWidth::from_bits)
                    .ok_or_else(|| unsupported(owner, "physical integer width is unsupported"))?;
                Ok(LeafSet::One(ScalarLeaf {
                    scalar: AbiScalar::Integer(bits),
                    size: layout.size,
                    natural_alignment: layout.align,
                    offset: base,
                }))
            },
            LayoutIdentity::PhysicalAggregate(_) => self.walk_fields(
                layout
                    .physical_fields()
                    .map(|field| (field.layout, field.offset))
                    .collect(),
                owner,
                base,
                active,
            ),
        }
    }
}

fn unsupported(ty: TypeId, message: &str) -> AbiError {
    AbiError::UnsupportedType {
        ty,
        message: message.into(),
    }
}

use std::collections::BTreeSet;

use jai_semantic_model::{
    AggregateKind, LayoutFieldRole, LayoutIdentity, PrimitiveType, Type, TypeId,
};

use super::AbiClassifier;
use crate::plan::canonical::{TypedValue, ValueKind};
use crate::plan::{AbiScalar, Alignment, Count, Extension, IntegerWidth, ValueLayout};
use crate::{AbiError, TargetAbi};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Aapcs64Hfa {
    pub element: AbiScalar,
    pub count: Count,
    pub argument_alignment: Alignment,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Aapcs64ValueKind {
    Ignore,
    Scalar(AbiScalar, Extension),
    Hfa(Aapcs64Hfa),
    Composite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Aapcs64TypeClassification {
    pub value: TypedValue,
    pub kind: Aapcs64ValueKind,
    pub argument_alignment: Alignment,
    pub pointer_only: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum HfaCandidate {
    Empty,
    Invalid,
    Floats {
        element: AbiScalar,
        offsets: Vec<u64>,
    },
}

impl HfaCandidate {
    fn append_struct(self, other: Self) -> Self {
        match (self, other) {
            (Self::Invalid, _) | (_, Self::Invalid) => Self::Invalid,
            (Self::Empty, other) => other,
            (this, Self::Empty) => this,
            (
                Self::Floats {
                    element: first_element,
                    mut offsets,
                },
                Self::Floats {
                    element: next_element,
                    offsets: next_offsets,
                },
            ) if first_element == next_element => {
                // A backing view and a sequential member can name the same
                // float. Count each occupied lane once, in storage order.
                let overlap = offsets.last() >= next_offsets.first();
                offsets.extend(next_offsets);
                if overlap {
                    offsets.sort_unstable();
                    offsets.dedup();
                }
                if offsets.len() > 4 {
                    return Self::Invalid;
                }
                Self::Floats {
                    element: first_element,
                    offsets,
                }
            },
            (Self::Floats { .. }, Self::Floats { .. }) => Self::Invalid,
        }
    }

    fn combine_union(candidates: impl IntoIterator<Item = Self>) -> Self {
        let mut element = None;
        let mut largest_count = 0_usize;
        for candidate in candidates {
            match candidate {
                Self::Invalid => return Self::Invalid,
                Self::Empty => {},
                Self::Floats {
                    element: candidate_element,
                    offsets,
                } => {
                    if element.is_some_and(|element| element != candidate_element) {
                        return Self::Invalid;
                    }
                    element = Some(candidate_element);
                    largest_count = largest_count.max(offsets.len());
                },
            }
        }
        match element {
            Some(element) => {
                let size = element.byte_size(8);
                let offsets = (0..largest_count)
                    .map(|index| u64::try_from(index).ok()?.checked_mul(size))
                    .collect::<Option<Vec<_>>>();
                offsets.map_or(Self::Invalid, |offsets| Self::Floats { element, offsets })
            },
            None => Self::Empty,
        }
    }
}

impl AbiClassifier<'_> {
    pub(crate) fn classify_aapcs64_type(
        &mut self,
        ty: TypeId,
        allow_hfa: bool,
    ) -> Result<Aapcs64TypeClassification, AbiError> {
        if !matches!(
            self.target.abi(),
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64
        ) {
            return Err(AbiError::UnsupportedTargetAbi {
                target: self.target.target(),
                abi: self.target.abi(),
            });
        }

        let (_, layout) = self.layout_of(ty)?;
        let scalar = self.aapcs64_scalar_representation(ty)?;
        let value = TypedValue {
            ty,
            layout: value_layout(&layout)?,
            kind: scalar.map_or(ValueKind::Aggregate, ValueKind::Scalar),
        };
        // Darwin and Windows use the declared record alignment (including explicit
        // over-alignment) for the argument carrier, not the AAPCS64 copy's.
        let darwin = self.target.abi() == TargetAbi::DarwinArm64;
        let argument_alignment = if darwin || self.target.abi() == TargetAbi::WindowsArm64 {
            value.layout().alignment()
        } else {
            Alignment::new(self.natural_alignment(ty, &mut BTreeSet::new())?)?
        };
        let kind = match scalar {
            Some(scalar) => {
                let extension = if darwin && layout.size < 4 {
                    self.narrow_c_integer(ty)?
                        .map_or(Extension::None, |(_, extension)| extension)
                } else {
                    Extension::None
                };
                Aapcs64ValueKind::Scalar(scalar, extension)
            },
            // Clang elides empty C parameters and results on ARM64, even on
            // Windows where an empty MS C struct occupies four bytes in memory.
            // This also applies to other zero-sized Jai composites.
            None if layout.size == 0 => Aapcs64ValueKind::Ignore,
            None if !allow_hfa => Aapcs64ValueKind::Composite,
            None => match self.hfa_candidate(ty, 0, &mut BTreeSet::new())? {
                HfaCandidate::Floats { element, offsets }
                    if valid_hfa_layout(element, &offsets, layout.size) =>
                {
                    Aapcs64ValueKind::Hfa(Aapcs64Hfa {
                        element,
                        count: Count::new(u32::try_from(offsets.len()).map_err(|_| {
                            unsupported(ty, "AAPCS64 HFA member count exceeds its range")
                        })?)?,
                        argument_alignment,
                    })
                },
                HfaCandidate::Empty | HfaCandidate::Invalid | HfaCandidate::Floats { .. } => {
                    Aapcs64ValueKind::Composite
                },
            },
        };
        let pointer_only = matches!(kind, Aapcs64ValueKind::Composite)
            && layout.size <= 16
            && self.contains_only_pointers(ty, &mut BTreeSet::new())?;
        Ok(Aapcs64TypeClassification {
            value,
            kind,
            argument_alignment,
            pointer_only,
        })
    }

    fn aapcs64_scalar_representation(&self, ty: TypeId) -> Result<Option<AbiScalar>, AbiError> {
        let super::Representation {
            ty,
            record,
            aggregate,
        } = self.representation::<true>(ty, false)?;
        match record.as_ref() {
            Type::Distinct { .. } => unreachable!("representation walk peeled distinct types"),
            Type::Aggregate { .. } if aggregate == Some(AggregateKind::Interface) => {
                Err(unsupported(ty, "interface has no ABI layout"))
            },
            Type::Aggregate { .. } => Ok(None),
            Type::Primitive(PrimitiveType::Bool) => Ok(Some(AbiScalar::Integer(IntegerWidth::W1))),
            Type::Primitive(PrimitiveType::F32) => Ok(Some(AbiScalar::Float32)),
            Type::Primitive(PrimitiveType::F64) => Ok(Some(AbiScalar::Float64)),
            Type::Primitive(
                PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode,
            )
            | Type::RecursiveAlias { .. }
            | Type::Pointer { .. }
            | Type::Procedure { .. } => Ok(Some(AbiScalar::Pointer)),
            Type::Primitive(PrimitiveType::String | PrimitiveType::Any)
            | Type::FixedArray { .. }
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => Ok(None),
            Type::Primitive(primitive) => {
                let integer = primitive
                    .integer_representation(&self.target)
                    .ok_or_else(|| unsupported(ty, "primitive has no AAPCS64 C representation"))?;
                let width = IntegerWidth::from_bits(integer.bits)
                    .ok_or_else(|| unsupported(ty, "integer has no AAPCS64 ABI width"))?;
                Ok(Some(AbiScalar::Integer(width)))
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

    fn hfa_candidate(
        &mut self,
        ty: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<HfaCandidate, AbiError> {
        if !active.insert(ty) {
            return Err(unsupported(ty, "recursive aggregate cannot be an HFA"));
        }
        let candidate = self.hfa_candidate_inner(ty, base, active);
        active.remove(&ty);
        candidate
    }

    fn hfa_candidate_inner(
        &mut self,
        ty: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<HfaCandidate, AbiError> {
        if let Some(scalar) = self.aapcs64_scalar_representation(ty)? {
            return match scalar {
                AbiScalar::Float32 | AbiScalar::Float64 => Ok(HfaCandidate::Floats {
                    element: scalar,
                    offsets: vec![base],
                }),
                _ => Ok(HfaCandidate::Invalid),
            };
        }
        let record = self
            .input
            .type_record(ty)
            .ok_or(AbiError::MissingType(ty))?;
        match record.as_ref() {
            Type::Distinct { underlying, .. } => self.hfa_candidate(*underlying, base, active),
            Type::FixedArray { element, length } => {
                if *length == 0 {
                    return Ok(HfaCandidate::Invalid);
                }
                let (_, element_layout) = self.layout_of(*element)?;
                let child = self.hfa_candidate(*element, 0, active)?;
                let (base_type, offsets) = match child {
                    HfaCandidate::Empty => return Ok(HfaCandidate::Empty),
                    HfaCandidate::Invalid => return Ok(HfaCandidate::Invalid),
                    HfaCandidate::Floats { element, offsets } => (element, offsets),
                };
                let count = u64::try_from(offsets.len())
                    .ok()
                    .and_then(|count| count.checked_mul(*length))
                    .ok_or_else(|| unsupported(ty, "AAPCS64 HFA array extent overflows"))?;
                if count > 4 {
                    return Ok(HfaCandidate::Invalid);
                }
                let mut leaves = Vec::with_capacity(count as usize);
                for index in 0..*length {
                    let element_base = index
                        .checked_mul(element_layout.size)
                        .and_then(|offset| base.checked_add(offset))
                        .ok_or_else(|| unsupported(ty, "AAPCS64 HFA array offset overflows"))?;
                    for &offset in &offsets {
                        leaves.push(
                            element_base.checked_add(offset).ok_or_else(|| {
                                unsupported(ty, "AAPCS64 HFA leaf offset overflows")
                            })?,
                        );
                    }
                }
                Ok(HfaCandidate::Floats {
                    element: base_type,
                    offsets: leaves,
                })
            },
            Type::Aggregate { definition, .. } => {
                let aggregate = self.input.aggregate_record(*definition).ok_or_else(|| {
                    AbiError::MissingAggregate(format!("definition {}", definition.0))
                })?;
                let (_, layout) = self.layout_of(ty)?;
                if layout
                    .fields
                    .iter()
                    .any(|field| field.role.is_typed_alias())
                {
                    return Ok(HfaCandidate::Invalid);
                }
                if aggregate.key.kind == AggregateKind::Union {
                    let mut alternatives = Vec::new();
                    for field in layout.physical_fields() {
                        let field_base = base
                            .checked_add(field.offset)
                            .ok_or_else(|| unsupported(ty, "AAPCS64 union offset overflows"))?;
                        alternatives.push(self.hfa_candidate_layout(
                            field.layout,
                            ty,
                            field_base,
                            active,
                        )?);
                    }
                    return Ok(HfaCandidate::combine_union(alternatives));
                }
                if aggregate.key.kind != AggregateKind::Struct {
                    return Err(unsupported(ty, "interface has no ABI layout"));
                }
                let mut candidate = HfaCandidate::Empty;
                for field in layout.storage_fields() {
                    let field_base = base
                        .checked_add(field.offset)
                        .ok_or_else(|| unsupported(ty, "AAPCS64 struct offset overflows"))?;
                    let next = self.hfa_candidate_layout(field.layout, ty, field_base, active)?;
                    candidate = candidate.append_struct(next);
                    if matches!(candidate, HfaCandidate::Invalid) {
                        break;
                    }
                }
                Ok(candidate)
            },
            Type::Primitive(PrimitiveType::String | PrimitiveType::Any)
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => {
                let (_, layout) = self.layout_of(ty)?;
                self.hfa_fields(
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
            | Type::UntypedFloat => Ok(HfaCandidate::Invalid),
        }
    }

    fn hfa_fields(
        &mut self,
        fields: Vec<(jai_semantic_model::LayoutId, u64)>,
        owner: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<HfaCandidate, AbiError> {
        let mut candidate = HfaCandidate::Empty;
        for (layout, offset) in fields {
            let field_base = base
                .checked_add(offset)
                .ok_or_else(|| unsupported(owner, "AAPCS64 field offset overflows"))?;
            let next = self.hfa_candidate_layout(layout, owner, field_base, active)?;
            candidate = candidate.append_struct(next);
            if matches!(candidate, HfaCandidate::Invalid) {
                break;
            }
        }
        Ok(candidate)
    }

    fn hfa_candidate_layout(
        &mut self,
        layout_id: jai_semantic_model::LayoutId,
        owner: TypeId,
        base: u64,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<HfaCandidate, AbiError> {
        let layout = self
            .layouts
            .get(layout_id)
            .cloned()
            .ok_or_else(|| AbiError::InvalidPlan("physical layout child is missing".into()))?;
        if layout.size == 0 {
            return Ok(HfaCandidate::Empty);
        }
        match layout.identity {
            LayoutIdentity::Semantic(ty) => self.hfa_candidate(ty, base, active),
            LayoutIdentity::Pointer | LayoutIdentity::TargetInteger => Ok(HfaCandidate::Invalid),
            LayoutIdentity::PhysicalAggregate(_) => self.hfa_fields(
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

    fn natural_alignment(
        &mut self,
        ty: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<u64, AbiError> {
        if !active.insert(ty) {
            return Err(unsupported(
                ty,
                "recursive aggregate has no natural alignment",
            ));
        }
        let result = self.natural_alignment_inner(ty, active);
        active.remove(&ty);
        result
    }

    fn natural_alignment_inner(
        &mut self,
        ty: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<u64, AbiError> {
        if self.aapcs64_scalar_representation(ty)?.is_some() {
            return Ok(self.layout_of(ty)?.1.align);
        }
        let record = self
            .input
            .type_record(ty)
            .ok_or(AbiError::MissingType(ty))?;
        match record.as_ref() {
            Type::Distinct { underlying, .. } => self.natural_alignment(*underlying, active),
            Type::FixedArray { element, .. } => self.natural_alignment(*element, active),
            Type::Aggregate { definition, .. } => {
                let aggregate = self.input.aggregate_record(*definition).ok_or_else(|| {
                    AbiError::MissingAggregate(format!("definition {}", definition.0))
                })?;
                if aggregate.key.kind == AggregateKind::Interface {
                    return Err(unsupported(ty, "interface has no ABI layout"));
                }
                let (_, layout) = self.layout_of(ty)?;
                let mut natural = 1_u64;
                for field in &layout.fields {
                    let child = self.natural_alignment_layout(field.layout, ty, active)?;
                    let field_alignment = if aggregate.key.kind == AggregateKind::Struct {
                        aggregate
                            .field_member_named(&field.name)
                            .map_err(|_| {
                                AbiError::MissingAggregate(aggregate.key.qualified_name.clone())
                            })?
                            .and_then(|member| member.layout().alignment)
                            .unwrap_or(if aggregate.no_padding { 1 } else { child })
                    } else {
                        child
                    };
                    natural = natural.max(field_alignment);
                }
                Ok(natural)
            },
            Type::Primitive(PrimitiveType::String | PrimitiveType::Any)
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => {
                let (_, layout) = self.layout_of(ty)?;
                self.natural_alignment_fields(
                    layout.physical_fields().map(|field| field.layout).collect(),
                    ty,
                    active,
                )
            },
            _ => Err(unsupported(ty, "type has no AAPCS64 storage alignment")),
        }
    }

    fn natural_alignment_fields(
        &mut self,
        fields: Vec<jai_semantic_model::LayoutId>,
        owner: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<u64, AbiError> {
        let mut natural = 1_u64;
        for field in fields {
            natural = natural.max(self.natural_alignment_layout(field, owner, active)?);
        }
        Ok(natural)
    }

    fn natural_alignment_layout(
        &mut self,
        layout_id: jai_semantic_model::LayoutId,
        owner: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<u64, AbiError> {
        let layout = self
            .layouts
            .get(layout_id)
            .cloned()
            .ok_or_else(|| AbiError::InvalidPlan("physical layout child is missing".into()))?;
        if layout.size == 0 {
            return Ok(layout.align);
        }
        match layout.identity {
            LayoutIdentity::Semantic(ty) => self.natural_alignment(ty, active),
            LayoutIdentity::Pointer | LayoutIdentity::TargetInteger => Ok(layout.align),
            LayoutIdentity::PhysicalAggregate(_) => self.natural_alignment_fields(
                layout.physical_fields().map(|field| field.layout).collect(),
                owner,
                active,
            ),
        }
    }

    fn contains_only_pointers(
        &mut self,
        ty: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<bool, AbiError> {
        if let Some(scalar) = self.aapcs64_scalar_representation(ty)? {
            return Ok(scalar == AbiScalar::Pointer);
        }
        if !active.insert(ty) {
            return Err(unsupported(
                ty,
                "recursive aggregate has no pointer-only layout",
            ));
        }
        let result = self.contains_only_pointers_inner(ty, active);
        active.remove(&ty);
        result
    }

    fn contains_only_pointers_inner(
        &mut self,
        ty: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<bool, AbiError> {
        let record = self
            .input
            .type_record(ty)
            .ok_or(AbiError::MissingType(ty))?;
        match record.as_ref() {
            Type::Distinct { underlying, .. } => self.contains_only_pointers(*underlying, active),
            Type::FixedArray { element, length } => {
                Ok(*length > 0 && self.contains_only_pointers(*element, active)?)
            },
            Type::Aggregate { .. } => {
                let (_, layout) = self.layout_of(ty)?;
                if layout
                    .fields
                    .iter()
                    .any(|field| matches!(&field.role, LayoutFieldRole::OverlayAlias { .. }))
                {
                    return Ok(false);
                }
                let fields = layout.physical_fields().map(|field| field.layout).collect();
                self.contains_only_pointer_fields(fields, ty, active)
            },
            Type::Primitive(PrimitiveType::String | PrimitiveType::Any)
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => {
                let (_, layout) = self.layout_of(ty)?;
                let fields = layout.physical_fields().map(|field| field.layout).collect();
                self.contains_only_pointer_fields(fields, ty, active)
            },
            _ => Ok(false),
        }
    }

    fn contains_only_pointer_fields(
        &mut self,
        fields: Vec<jai_semantic_model::LayoutId>,
        owner: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<bool, AbiError> {
        if fields.is_empty() {
            return Ok(false);
        }
        for field in fields {
            if !self.layout_contains_only_pointers(field, owner, active)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn layout_contains_only_pointers(
        &mut self,
        layout_id: jai_semantic_model::LayoutId,
        owner: TypeId,
        active: &mut BTreeSet<TypeId>,
    ) -> Result<bool, AbiError> {
        let layout = self
            .layouts
            .get(layout_id)
            .cloned()
            .ok_or_else(|| AbiError::InvalidPlan("physical layout child is missing".into()))?;
        match layout.identity {
            LayoutIdentity::Semantic(ty) => self.contains_only_pointers(ty, active),
            LayoutIdentity::Pointer => Ok(layout.size == 8),
            LayoutIdentity::TargetInteger => Ok(false),
            LayoutIdentity::PhysicalAggregate(_) => {
                let fields = layout.physical_fields().map(|field| field.layout).collect();
                self.contains_only_pointer_fields(fields, owner, active)
            },
        }
    }
}

fn valid_hfa_layout(element: AbiScalar, offsets: &[u64], size: u64) -> bool {
    let element_size = element.byte_size(8);
    !offsets.is_empty()
        && offsets.len() <= 4
        && offsets.iter().enumerate().all(|(index, offset)| {
            u64::try_from(index)
                .ok()
                .and_then(|index| index.checked_mul(element_size))
                == Some(*offset)
        })
        && u64::try_from(offsets.len())
            .ok()
            .and_then(|count| count.checked_mul(element_size))
            == Some(size)
}

fn value_layout(layout: &jai_semantic_model::Layout) -> Result<ValueLayout, AbiError> {
    Ok(ValueLayout::new(layout.size, Alignment::new(layout.align)?))
}

fn unsupported(ty: TypeId, message: &str) -> AbiError {
    AbiError::UnsupportedType {
        ty,
        message: message.into(),
    }
}

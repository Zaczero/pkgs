use jai_semantic_model::{AggregateKind, LayoutIdentity, PrimitiveType, Type, TypeId};

use super::{AbiClassifier, EightbyteClass};
use crate::AbiError;
use crate::plan::canonical::ValueKind;
use crate::plan::{
    AbiByteRange, AbiScalar, AbiSourceFragment, ByteOffset, CoercionField, CoercionPart,
    CoercionPath, CoercionShape, Extension, IntegerWidth,
};

#[derive(Clone, Debug)]
pub(crate) struct SysVTypeClassification {
    pub size: u64,
    pub align: u64,
    pub kind: Option<ValueKind>,
    pub classes: Vec<EightbyteClass>,
    pub direct: Option<SysVDirectClassification>,
}

#[derive(Clone, Debug)]
pub(crate) struct SysVDirectClassification {
    pub extension: Extension,
    pub shape: CoercionShape,
    pub pieces: Vec<SysVPiece>,
}

#[derive(Clone, Debug)]
pub(crate) struct SysVPiece {
    pub fragments: Vec<AbiSourceFragment>,
    pub carrier: AbiScalar,
    pub path: CoercionPath,
    pub part: CoercionPart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SysVSourceLeaf {
    pub offset: u64,
    pub size: u64,
    pub carrier: AbiScalar,
}

pub(super) struct SysVWalk {
    ty: TypeId,
    storage_size: u64,
    capture_sources: bool,
    pub classes: Vec<EightbyteClass>,
    pub leaves: Vec<SysVSourceLeaf>,
}

impl SysVWalk {
    pub fn new(ty: TypeId, storage_size: u64, capture_sources: bool) -> Result<Self, AbiError> {
        let count =
            usize::try_from(storage_size.div_ceil(8)).map_err(|_| AbiError::UnsupportedType {
                ty,
                message: "SysV classification size exceeds the host index range".into(),
            })?;
        Ok(Self {
            ty,
            storage_size,
            capture_sources,
            classes: vec![EightbyteClass::NoClass; count],
            leaves: Vec::new(),
        })
    }

    fn add_scalar(
        &mut self,
        ty: TypeId,
        offset: u64,
        size: u64,
        scalar: AbiScalar,
    ) -> Result<(), AbiError> {
        if size == 0 {
            return Ok(());
        }
        let end = offset
            .checked_add(size)
            .ok_or_else(|| AbiError::UnsupportedType {
                ty,
                message: "ABI source range overflow".into(),
            })?;
        if end > self.storage_size {
            return Err(AbiError::UnsupportedType {
                ty,
                message: "ABI source range exceeds its containing value".into(),
            });
        }
        let class = match scalar {
            AbiScalar::Float32 | AbiScalar::Float64 => EightbyteClass::Sse,
            AbiScalar::Integer(_) | AbiScalar::Pointer => EightbyteClass::Integer,
        };
        merge_range(&mut self.classes, offset, size, class);
        if self.capture_sources {
            self.leaves.push(SysVSourceLeaf {
                offset,
                size,
                carrier: scalar,
            });
        }
        Ok(())
    }
}

pub(super) fn classify_scalar_or_array(
    classifier: &mut AbiClassifier<'_>,
    ty: TypeId,
    definition: &Type,
    base: u64,
    walk: &mut SysVWalk,
) -> Result<(), AbiError> {
    match definition {
        Type::Distinct { underlying, .. } => classifier.classify_into(*underlying, base, walk),
        Type::Primitive(primitive) => match primitive {
            PrimitiveType::Void => Ok(()),
            PrimitiveType::F32 => {
                walk.add_scalar(ty, base, classifier.type_size(ty)?, AbiScalar::Float32)
            },
            PrimitiveType::F64 => {
                walk.add_scalar(ty, base, classifier.type_size(ty)?, AbiScalar::Float64)
            },
            PrimitiveType::String | PrimitiveType::Any => {
                classify_physical_fields(classifier, ty, base, walk)
            },
            PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode => {
                walk.add_scalar(ty, base, classifier.type_size(ty)?, AbiScalar::Pointer)
            },
            PrimitiveType::Bool
            | PrimitiveType::U8
            | PrimitiveType::U16
            | PrimitiveType::U32
            | PrimitiveType::U64
            | PrimitiveType::U128
            | PrimitiveType::S8
            | PrimitiveType::S16
            | PrimitiveType::S32
            | PrimitiveType::S64
            | PrimitiveType::S128 => {
                let size = classifier.type_size(ty)?;
                walk.add_scalar(ty, base, size, integer_scalar(ty, size)?)
            },
        },
        // Only a pointer-only HIR alias can issue this nominal pointer knot.
        Type::RecursiveAlias { .. } | Type::Pointer { .. } | Type::Procedure { .. } => {
            walk.add_scalar(ty, base, classifier.type_size(ty)?, AbiScalar::Pointer)
        },
        Type::FixedArray { element, length } => {
            let (_, element_layout) = classifier.layout_of(*element)?;
            if element_layout.size == 0 {
                return Ok(());
            }
            for index in 0..*length {
                classifier.classify_into(
                    *element,
                    index
                        .checked_mul(element_layout.size)
                        .and_then(|offset| base.checked_add(offset))
                        .ok_or_else(|| AbiError::UnsupportedType {
                            ty,
                            message: "array offset overflow".into(),
                        })?,
                    walk,
                )?;
            }
            Ok(())
        },
        Type::FixedArraySymbolic { .. } => Err(AbiError::UnsupportedType {
            ty,
            message: "symbolic fixed-array extent has not been instantiated".into(),
        }),
        Type::ArrayView { .. } | Type::ResizableArray { .. } => {
            classify_physical_fields(classifier, ty, base, walk)
        },
        Type::Null => Err(AbiError::UnsupportedType {
            ty,
            message: "null literal must be converted before ABI classification".into(),
        }),
        Type::Error
        | Type::Parameter { .. }
        | Type::Unknown { .. }
        | Type::DependentMember(_)
        | Type::UntypedInteger
        | Type::UntypedFloat => Err(AbiError::UnsupportedType {
            ty,
            message: "unresolved type".into(),
        }),
        Type::Aggregate { .. } => Err(AbiError::InvalidPlan(
            "SysV scalar classifier received an aggregate".into(),
        )),
    }
}

pub(super) fn classify_aggregate(
    classifier: &mut AbiClassifier<'_>,
    ty: TypeId,
    aggregate: jai_semantic_model::AggregateId,
    base: u64,
    walk: &mut SysVWalk,
) -> Result<(), AbiError> {
    let definition = classifier
        .input
        .aggregate_record(aggregate)
        .ok_or_else(|| AbiError::MissingAggregate(format!("definition {}", aggregate.0)))?;
    let kind = definition.key.kind;
    match kind {
        AggregateKind::Enum | AggregateKind::EnumFlags => classifier.classify_into(
            definition
                .underlying
                .ok_or_else(|| AbiError::UnsupportedType {
                    ty,
                    message: "enum has no underlying type".into(),
                })?,
            base,
            walk,
        ),
        AggregateKind::Struct | AggregateKind::Union => {
            // Merge all storage alternatives, including direct marker views,
            // but not typed aliases. Use the actual instantiated child layout.
            let (_, layout) = classifier.layout_of(ty)?;
            for field in layout.storage_fields() {
                let absolute =
                    base.checked_add(field.offset)
                        .ok_or_else(|| AbiError::UnsupportedType {
                            ty,
                            message: "aggregate offset overflow".into(),
                        })?;
                classify_layout_node(classifier, ty, field.layout, absolute, walk)?;
            }
            Ok(())
        },
        AggregateKind::Interface => Err(AbiError::UnsupportedType {
            ty,
            message: "interface has no ABI layout".into(),
        }),
    }
}

fn classify_physical_fields(
    classifier: &mut AbiClassifier<'_>,
    ty: TypeId,
    base: u64,
    walk: &mut SysVWalk,
) -> Result<(), AbiError> {
    let (_, layout) = classifier.layout_of(ty)?;
    let mut fields = layout.physical_fields().peekable();
    if fields.peek().is_none() {
        return Err(AbiError::UnsupportedType {
            ty,
            message: "physical descriptor has no ABI fields".into(),
        });
    }
    for field in fields {
        let offset = base
            .checked_add(field.offset)
            .ok_or_else(|| AbiError::UnsupportedType {
                ty,
                message: "physical descriptor field offset overflow".into(),
            })?;
        classify_layout_node(classifier, ty, field.layout, offset, walk)?;
    }
    Ok(())
}

fn classify_layout_node(
    classifier: &mut AbiClassifier<'_>,
    owner_ty: TypeId,
    layout_id: jai_semantic_model::LayoutId,
    base: u64,
    walk: &mut SysVWalk,
) -> Result<(), AbiError> {
    let layout = classifier
        .layouts
        .get(layout_id)
        .cloned()
        .ok_or_else(|| AbiError::InvalidPlan("physical layout child is missing".into()))?;
    if !base.is_multiple_of(layout.align) {
        walk.classes.fill(EightbyteClass::Memory);
        return Ok(());
    }
    match layout.identity {
        LayoutIdentity::Semantic(ty) => classifier.classify_into(ty, base, walk),
        LayoutIdentity::Pointer => walk.add_scalar(owner_ty, base, layout.size, AbiScalar::Pointer),
        LayoutIdentity::TargetInteger => walk.add_scalar(
            owner_ty,
            base,
            layout.size,
            integer_scalar(owner_ty, layout.size)?,
        ),
        LayoutIdentity::PhysicalAggregate(_) => {
            for field in layout.physical_fields() {
                let offset = base.checked_add(field.offset).ok_or_else(|| {
                    AbiError::InvalidPlan("physical aggregate field offset overflow".into())
                })?;
                classify_layout_node(classifier, owner_ty, field.layout, offset, walk)?;
            }
            Ok(())
        },
    }
}

fn integer_scalar(ty: TypeId, size: u64) -> Result<AbiScalar, AbiError> {
    let bits = size
        .checked_mul(8)
        .and_then(|bits| u16::try_from(bits).ok())
        .and_then(IntegerWidth::from_bits)
        .ok_or_else(|| AbiError::UnsupportedType {
            ty,
            message: format!("unsupported SysV integer width of {size} bytes"),
        })?;
    Ok(AbiScalar::Integer(bits))
}

pub(super) fn narrow_scalar(
    scalar: AbiScalar,
    extension: Extension,
    size: u64,
    align: u64,
) -> Result<SysVTypeClassification, AbiError> {
    Ok(SysVTypeClassification {
        size,
        align,
        kind: Some(ValueKind::Scalar(scalar)),
        classes: vec![EightbyteClass::Integer],
        direct: Some(SysVDirectClassification {
            extension,
            shape: CoercionShape::Scalar(scalar),
            pieces: vec![SysVPiece {
                fragments: vec![AbiSourceFragment::new(
                    AbiByteRange::within(0, size, size)?,
                    ByteOffset::new(0),
                )],
                carrier: scalar,
                path: CoercionPath::root(),
                part: CoercionPart::Whole,
            }],
        }),
    })
}

pub(super) fn direct_classification(walk: &SysVWalk) -> Result<SysVDirectClassification, AbiError> {
    if let Some(wide) = walk.leaves.iter().find(|leaf| {
        leaf.offset == 0
            && leaf.size == 16
            && leaf.carrier == AbiScalar::Integer(IntegerWidth::W128)
    }) && walk.storage_size == 16
        && walk.classes == [EightbyteClass::Integer, EightbyteClass::Integer]
    {
        return Ok(SysVDirectClassification {
            extension: Extension::None,
            shape: CoercionShape::Scalar(wide.carrier),
            pieces: [0, 8]
                .into_iter()
                .enumerate()
                .map(|(index, offset)| {
                    Ok(SysVPiece {
                        fragments: vec![AbiSourceFragment::new(
                            AbiByteRange::within(offset, 8, walk.storage_size)?,
                            ByteOffset::new(0),
                        )],
                        carrier: AbiScalar::Integer(IntegerWidth::W64),
                        path: CoercionPath::root(),
                        part: if index == 0 {
                            CoercionPart::Low
                        } else {
                            CoercionPart::High
                        },
                    })
                })
                .collect::<Result<_, AbiError>>()?,
        });
    }

    let mut groups = Vec::new();
    for (index, class) in walk.classes.iter().copied().enumerate() {
        if class == EightbyteClass::NoClass {
            continue;
        }
        let start = u64::try_from(index)
            .ok()
            .and_then(|index| index.checked_mul(8))
            .ok_or_else(|| AbiError::InvalidPlan("SysV eightbyte offset overflow".into()))?;
        let end = walk.storage_size.min(start.saturating_add(8));
        groups.push((start, match class {
            EightbyteClass::Integer => integer_group(walk, start, end)?,
            EightbyteClass::Sse => sse_group(walk, start, end)?,
            _ => {
                return Err(AbiError::InvalidPlan(
                    "non-direct SysV class reached carrier construction".into(),
                ));
            },
        }));
    }
    let fields = groups
        .iter()
        .map(|(offset, group)| CoercionField::new(ByteOffset::new(*offset), group.shape.clone()))
        .collect::<Vec<_>>();
    let shape = match fields.as_slice() {
        [field] => field.shape().clone(),
        _ => CoercionShape::structure(fields)?,
    };
    let multiple_groups = groups.len() > 1;
    let mut pieces = Vec::new();
    for (field_index, (_, group)) in groups.into_iter().enumerate() {
        let prefix = if multiple_groups {
            CoercionPath::root().child(
                u32::try_from(field_index)
                    .map_err(|_| AbiError::InvalidPlan("SysV field index overflow".into()))?,
            )
        } else {
            CoercionPath::root()
        };
        pieces.extend(group.pieces.into_iter().map(|mut piece| {
            piece.path = piece
                .path
                .indices()
                .iter()
                .fold(prefix.clone(), |path, index| path.child(*index));
            piece
        }));
    }
    Ok(SysVDirectClassification {
        extension: Extension::None,
        shape,
        pieces,
    })
}

struct CarrierGroup {
    shape: CoercionShape,
    pieces: Vec<SysVPiece>,
}

fn integer_group(walk: &SysVWalk, start: u64, end: u64) -> Result<CarrierGroup, AbiError> {
    let pointer = walk
        .leaves
        .iter()
        .any(|leaf| leaf.offset == start && leaf.size == 8 && leaf.carrier == AbiScalar::Pointer);
    let max_end = walk
        .leaves
        .iter()
        .filter_map(|leaf| overlap(leaf.offset, leaf.size, start, end))
        .map(|(_, end)| end)
        .max()
        .ok_or_else(|| AbiError::InvalidPlan("SysV integer class has no source bytes".into()))?;
    let carrier = if pointer {
        AbiScalar::Pointer
    } else {
        let bytes = [1_u64, 2, 4, 8]
            .into_iter()
            .find(|bytes| start.checked_add(*bytes).is_some_and(|end| end >= max_end))
            .ok_or_else(|| AbiError::InvalidPlan("SysV integer carrier exceeds 64 bits".into()))?;
        integer_scalar(walk.ty, bytes)?
    };
    Ok(CarrierGroup {
        shape: CoercionShape::Scalar(carrier),
        pieces: vec![SysVPiece {
            fragments: fragments_for(walk, start, end, start, |_| true)?,
            carrier,
            path: CoercionPath::root(),
            part: CoercionPart::Whole,
        }],
    })
}

fn sse_group(walk: &SysVWalk, start: u64, end: u64) -> Result<CarrierGroup, AbiError> {
    let leaves = walk
        .leaves
        .iter()
        .filter(|leaf| overlap(leaf.offset, leaf.size, start, end).is_some())
        .collect::<Vec<_>>();
    if leaves
        .iter()
        .any(|leaf| leaf.carrier == AbiScalar::Float64 && leaf.size == 8)
    {
        return single_carrier_group(
            walk,
            start,
            end,
            AbiScalar::Float64,
            CoercionShape::Scalar(AbiScalar::Float64),
        );
    }
    let mut float_offsets = leaves
        .iter()
        .filter(|leaf| leaf.carrier == AbiScalar::Float32 && leaf.size == 4)
        .map(|leaf| leaf.offset)
        .collect::<Vec<_>>();
    float_offsets.sort_unstable();
    float_offsets.dedup();
    if float_offsets.contains(&start) && float_offsets.contains(&start.saturating_add(4)) {
        let pieces = [start, start.saturating_add(4)]
            .into_iter()
            .enumerate()
            .map(|(lane, lane_start)| {
                let lane_end = lane_start.saturating_add(4);
                Ok(SysVPiece {
                    fragments: fragments_for(walk, lane_start, lane_end, lane_start, |leaf| {
                        leaf.carrier == AbiScalar::Float32
                    })?,
                    carrier: AbiScalar::Float32,
                    path: CoercionPath::root().child(u32::try_from(lane).map_err(|_| {
                        AbiError::InvalidPlan("SysV vector lane index overflow".into())
                    })?),
                    part: CoercionPart::Whole,
                })
            })
            .collect::<Result<_, AbiError>>()?;
        return Ok(CarrierGroup {
            shape: CoercionShape::Vector2Float32,
            pieces,
        });
    }
    let offset = float_offsets
        .first()
        .copied()
        .ok_or_else(|| AbiError::InvalidPlan("SysV SSE class has no float source bytes".into()))?;
    single_carrier_group(
        walk,
        offset,
        offset.saturating_add(4),
        AbiScalar::Float32,
        CoercionShape::Scalar(AbiScalar::Float32),
    )
}

fn single_carrier_group(
    walk: &SysVWalk,
    start: u64,
    end: u64,
    carrier: AbiScalar,
    shape: CoercionShape,
) -> Result<CarrierGroup, AbiError> {
    Ok(CarrierGroup {
        shape,
        pieces: vec![SysVPiece {
            fragments: fragments_for(walk, start, end, start, |leaf| leaf.carrier == carrier)?,
            carrier,
            path: CoercionPath::root(),
            part: CoercionPart::Whole,
        }],
    })
}

fn fragments_for(
    walk: &SysVWalk,
    start: u64,
    end: u64,
    carrier_start: u64,
    include: impl Fn(&SysVSourceLeaf) -> bool,
) -> Result<Vec<AbiSourceFragment>, AbiError> {
    let mut ranges = walk
        .leaves
        .iter()
        .filter(|leaf| include(leaf))
        .filter_map(|leaf| overlap(leaf.offset, leaf.size, start, end))
        .collect::<Vec<_>>();
    ranges.sort_unstable();
    let mut merged = Vec::<(u64, u64)>::new();
    for (start, end) in ranges {
        if let Some((_, previous_end)) = merged.last_mut()
            && start <= *previous_end
        {
            *previous_end = (*previous_end).max(end);
        } else {
            merged.push((start, end));
        }
    }
    merged
        .into_iter()
        .map(|(start, end)| {
            Ok(AbiSourceFragment::new(
                AbiByteRange::within(start, end - start, walk.storage_size)?,
                ByteOffset::new(start.checked_sub(carrier_start).ok_or_else(|| {
                    AbiError::InvalidPlan("SysV carrier fragment offset underflow".into())
                })?),
            ))
        })
        .collect()
}

fn overlap(start: u64, size: u64, range_start: u64, range_end: u64) -> Option<(u64, u64)> {
    let end = start.checked_add(size)?;
    let overlap_start = start.max(range_start);
    let overlap_end = end.min(range_end);
    (overlap_start < overlap_end).then_some((overlap_start, overlap_end))
}

fn merge_range(classes: &mut [EightbyteClass], base: u64, size: u64, class: EightbyteClass) {
    let first = (base / 8) as usize;
    let last = ((base.saturating_add(size).saturating_add(7)) / 8) as usize;
    for slot in first..last.min(classes.len()) {
        classes[slot] = merge(classes[slot], class);
    }
}

fn merge(left: EightbyteClass, right: EightbyteClass) -> EightbyteClass {
    match (left, right) {
        (EightbyteClass::Memory, _) | (_, EightbyteClass::Memory) => EightbyteClass::Memory,
        (EightbyteClass::NoClass, other) | (other, EightbyteClass::NoClass) => other,
        (EightbyteClass::Integer, _) | (_, EightbyteClass::Integer) => EightbyteClass::Integer,
        (EightbyteClass::Sse, EightbyteClass::Sse) => EightbyteClass::Sse,
    }
}

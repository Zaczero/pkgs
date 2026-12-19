//! Verification of constant trees against their expected types.

use super::*;
pub(super) mod aggregates;
mod descriptors;
pub(crate) use aggregates::verify_aggregate_metadata;
use descriptors::verify_descriptor_data;
pub(super) mod leaves;
use leaves::*;
pub(crate) use leaves::{VerifyConstantLeafFailure, verify_constant_leaf_value};

#[derive(Clone, Copy)]
enum ConstantValueOrigin {
    Interned(ConstId),
    TypeInfo {
        owner: MetadataOwnerId,
        info: TypeInfoId,
    },
}

pub(crate) fn verify_constant_tree(
    id: ConstId,
    expected: TypeId,
    constants: &ConstantInterner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
    visiting: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    if !visiting.insert(id) {
        return Err(constant_err(
            id,
            Some(expected),
            None,
            VerifyConstantReason::Cyclic,
        ));
    }
    let result = constants
        .get(id)
        .ok_or_else(|| constant_err(id, Some(expected), None, VerifyConstantReason::Missing))
        .and_then(|value| {
            verify_constant_value(
                ConstantValueOrigin::Interned(id),
                value,
                expected,
                constants,
                types,
                aggregates,
                target,
                type_infos,
                visiting,
            )
        });
    visiting.remove(&id);
    result
}

pub(crate) fn verify_embedded_constant_tree(
    value: &ConstantValue,
    expected: TypeId,
    owner: MetadataOwnerId,
    info: TypeInfoId,
    constants: &ConstantInterner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
    visiting: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    verify_constant_value(
        ConstantValueOrigin::TypeInfo { owner, info },
        value,
        expected,
        constants,
        types,
        aggregates,
        target,
        type_infos,
        visiting,
    )
}

fn verify_constant_value(
    origin: ConstantValueOrigin,
    value: &ConstantValue,
    expected: TypeId,
    constants: &ConstantInterner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
    visiting: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    let invalid = |expected_type, actual_type, reason| match origin {
        ConstantValueOrigin::Interned(id) => constant_err(id, expected_type, actual_type, reason),
        ConstantValueOrigin::TypeInfo { owner, info } => {
            let expected = expected_type.unwrap_or(expected);
            type_info_err(
                Some(owner),
                Some(info),
                VerifyTypeInfoReason::EmbeddedConstant { expected, reason },
            )
        },
    };
    let result: Result<(), VerifyError> = (|| {
        let shape_expected = strip_distinct(types, expected)?;
        match value {
            ConstantValue::Storage { ty, storage } => {
                let invalid_type = || {
                    invalid(
                        Some(expected),
                        Some(*ty),
                        VerifyConstantReason::TypeDisagree,
                    )
                };
                if !same_type_or_distinct(types, *ty, expected) {
                    return Err(invalid_type());
                }
                let mut layouts = LayoutStore::new();
                let layout_error = |ty, error: jai_semantic_model::LayoutError| {
                    VerifyError::kind(VerifyErrorKind::Layout(
                        error.failure(types, aggregates, ty),
                    ))
                };
                let layout = layouts
                    .layout_of(types, aggregates, expected, target)
                    .map_err(|error| layout_error(expected, error))?;
                let extent = layouts.get(layout).ok_or_else(invalid_type)?.size;
                storage
                    .verify(extent, |source_type, source| {
                        constants
                            .get(source)
                            .ok_or(jai_semantic_model::ConstantStorageError::MissingValue)?;
                        let layout = layouts
                            .layout_of(types, aggregates, source_type, target)
                            .map_err(|error| jai_semantic_model::ConstantStorageError::Layout {
                                ty: source_type,
                                error: Box::new(error),
                            })?;
                        Ok(layouts
                            .get(layout)
                            .ok_or(jai_semantic_model::ConstantStorageError::MissingType)?
                            .size)
                    })
                    .map_err(|error| match error {
                        jai_semantic_model::ConstantStorageError::Layout { ty, error } => {
                            layout_error(ty, *error)
                        },
                        error => invalid(
                            Some(expected),
                            Some(*ty),
                            VerifyConstantReason::Storage(error),
                        ),
                    })?;
                for piece in storage.pieces() {
                    verify_constant_tree(
                        piece.source(),
                        piece.source_type(),
                        constants,
                        types,
                        aggregates,
                        target,
                        type_infos,
                        visiting,
                    )?;
                }
                Ok(())
            },
            ConstantValue::Aggregate { ty, fields } => {
                if !same_type_or_distinct(types, *ty, expected) {
                    return Err(invalid(
                        Some(expected),
                        Some(*ty),
                        VerifyConstantReason::TypeDisagree,
                    ));
                }
                match types.get(shape_expected) {
                    Some(
                        Type::Primitive(
                            jai_semantic_model::PrimitiveType::Any
                            | jai_semantic_model::PrimitiveType::String,
                        )
                        | Type::ArrayView { .. }
                        | Type::ResizableArray { .. },
                    ) => {
                        let invalid_type = || {
                            invalid(
                                Some(expected),
                                Some(*ty),
                                VerifyConstantReason::TypeDisagree,
                            )
                        };
                        let view = jai_semantic_model::descriptor_record_view(
                            types,
                            aggregates,
                            shape_expected,
                        )
                        .map_err(|_| invalid_type())?
                        .ok_or_else(invalid_type)?;
                        let fields = view
                            .resolve_constant_fields(
                                fields,
                                types,
                                aggregates,
                                &mut LayoutStore::new(),
                                target,
                            )
                            .map_err(|_| invalid_type())?;
                        for (field, child) in fields {
                            let field_type = types.find(&field.ty).ok_or_else(invalid_type)?;
                            verify_constant_tree(
                                child, field_type, constants, types, aggregates, target,
                                type_infos, visiting,
                            )?;
                        }
                        Ok(())
                    },
                    Some(Type::FixedArray { element, length }) => {
                        let array = jai_semantic_model::type_to_string(types, aggregates, expected)
                            .unwrap_or_else(|| format!("#{}", expected.0));
                        let fields = jai_semantic_model::resolve_array_constant_fields(
                            fields,
                            Some(*length),
                            &array,
                        )
                        .map_err(|error| {
                            let (name, index, reason) = match error {
                                jai_semantic_model::ArrayConstantFieldError::NonIndex {
                                    name,
                                    ..
                                } => (Some(name), None, VerifyConstantFieldReason::NotIndex),
                                jai_semantic_model::ArrayConstantFieldError::DuplicateIndex {
                                    index,
                                    ..
                                }
                                | jai_semantic_model::ArrayConstantFieldError::OutOfRange {
                                    index,
                                    ..
                                } => (
                                    None,
                                    Some(index),
                                    VerifyConstantFieldReason::OutOfRangeOrDuplicate,
                                ),
                                jai_semantic_model::ArrayConstantFieldError::TooManyPositional {
                                    ..
                                } => (None, None, VerifyConstantFieldReason::ExtraPositional),
                            };
                            invalid(Some(expected), None, VerifyConstantReason::Field {
                                name,
                                index,
                                reason,
                            })
                        })?;
                        for (_, child) in fields {
                            verify_constant_tree(
                                child, *element, constants, types, aggregates, target, type_infos,
                                visiting,
                            )?;
                        }
                        Ok(())
                    },
                    Some(Type::Aggregate {
                        definition: aggregate_id,
                        ..
                    }) if aggregates
                        .get_finalized(*aggregate_id)
                        .is_some_and(|definition| definition.key.kind == AggregateKind::Struct) =>
                    {
                        let aggregate =
                            aggregates.get_finalized(*aggregate_id).ok_or_else(|| {
                                type_shape(
                                    expected,
                                    Some(*aggregate_id),
                                    VerifyTypeShapeReason::AggregateNotPublished,
                                )
                            })?;
                        let fields = aggregate
                            .resolve_constant_fields(fields)
                            .map_err(|error| {
                                let (name, reason) = match error {
                                    jai_semantic_model::AggregateConstantFieldError::MemberProduct(_) => {
                                        (None, VerifyConstantFieldReason::Unknown)
                                    }
                                    jai_semantic_model::AggregateConstantFieldError::UnknownMember {
                                        name,
                                        ..
                                    } => (Some(name), VerifyConstantFieldReason::Unknown),
                                    jai_semantic_model::AggregateConstantFieldError::DuplicateMember {
                                        name,
                                        ..
                                    } => (Some(name), VerifyConstantFieldReason::Duplicate),
                                    jai_semantic_model::AggregateConstantFieldError::TooManyPositional {
                                        ..
                                    } => (None, VerifyConstantFieldReason::ExtraPositional),
                                };
                                invalid(
                                    Some(expected),
                                    None,
                                    VerifyConstantReason::Field {
                                        name,
                                        index: None,
                                        reason,
                                    },
                                )
                            })?;
                        for (field, child) in fields {
                            let child_type = match field {
                                jai_semantic_model::AggregateConstantField::Member(member) => {
                                    member.ty().ok_or_else(|| {
                                        type_shape(
                                            expected,
                                            Some(*aggregate_id),
                                            VerifyTypeShapeReason::Unresolved,
                                        )
                                    })?
                                },
                                jai_semantic_model::AggregateConstantField::UnionTag(tag) => tag.ty,
                            };
                            verify_constant_tree(
                                child, child_type, constants, types, aggregates, target,
                                type_infos, visiting,
                            )?;
                        }
                        Ok(())
                    },
                    Some(Type::Aggregate {
                        definition: aggregate_id,
                        ..
                    }) if aggregates
                        .get_finalized(*aggregate_id)
                        .is_some_and(|definition| definition.key.kind == AggregateKind::Union) =>
                    {
                        let aggregate =
                            aggregates.get_finalized(*aggregate_id).ok_or_else(|| {
                                type_shape(
                                    expected,
                                    Some(*aggregate_id),
                                    VerifyTypeShapeReason::AggregateNotPublished,
                                )
                            })?;
                        let fields = aggregate
                            .resolve_constant_fields(fields)
                            .map_err(|error| {
                                let (name, reason) = match error {
                                    jai_semantic_model::AggregateConstantFieldError::MemberProduct(_) => {
                                        (None, VerifyConstantUnionReason::Unknown)
                                    }
                                    jai_semantic_model::AggregateConstantFieldError::UnknownMember {
                                        name,
                                        ..
                                    } => (Some(name), VerifyConstantUnionReason::Unknown),
                                    jai_semantic_model::AggregateConstantFieldError::DuplicateMember {
                                        name,
                                        ..
                                    } => (Some(name), VerifyConstantUnionReason::Duplicate),
                                    jai_semantic_model::AggregateConstantFieldError::TooManyPositional {
                                        ..
                                    } => (None, VerifyConstantUnionReason::Unknown),
                                };
                                invalid(
                                    Some(expected),
                                    None,
                                    VerifyConstantReason::Union { name, reason },
                                )
                            })?;
                        let mut tag_value = None;
                        let mut payload_members = Vec::new();
                        for (field, child) in fields {
                            match field {
                                jai_semantic_model::AggregateConstantField::UnionTag(tag) => {
                                    verify_constant_tree(
                                        child, tag.ty, constants, types, aggregates, target,
                                        type_infos, visiting,
                                    )?;
                                    tag_value = Some(child);
                                },
                                jai_semantic_model::AggregateConstantField::Member(member) => {
                                    let member_type = member.ty().ok_or_else(|| {
                                        type_shape(
                                            expected,
                                            Some(*aggregate_id),
                                            VerifyTypeShapeReason::Unresolved,
                                        )
                                    })?;
                                    verify_constant_tree(
                                        child,
                                        member_type,
                                        constants,
                                        types,
                                        aggregates,
                                        target,
                                        type_infos,
                                        visiting,
                                    )?;
                                    payload_members.push((member, child));
                                },
                            }
                        }
                        let field_count = aggregate
                            .field_records()
                            .map_err(|_| {
                                invalid(Some(expected), None, VerifyConstantReason::Union {
                                    name: None,
                                    reason: VerifyConstantUnionReason::Unknown,
                                })
                            })?
                            .len();
                        if payload_members.len() > 1
                            && !(tag_value.is_none() && payload_members.len() == field_count)
                        {
                            return Err(invalid(
                                Some(expected),
                                None,
                                VerifyConstantReason::Union {
                                    name: None,
                                    reason: VerifyConstantUnionReason::MultiplePayloads,
                                },
                            ));
                        }
                        if let (Some(tag_id), Some((member, _))) =
                            (tag_value, payload_members.first())
                            && let Some(member_tag) = member.union_tag()
                        {
                            let tag_type = aggregate
                                .union_tag
                                .as_ref()
                                .expect("payload tag requires union tag")
                                .ty;
                            verify_constant_tree(
                                member_tag, tag_type, constants, types, aggregates, target,
                                type_infos, visiting,
                            )?;
                            if constants.get(tag_id) != constants.get(member_tag) {
                                return Err(invalid(
                                    Some(expected),
                                    None,
                                    VerifyConstantReason::Union {
                                        name: Some(member.name().to_owned()),
                                        reason: VerifyConstantUnionReason::PayloadTagDisagree,
                                    },
                                ));
                            }
                        }
                        Ok(())
                    },
                    _ => Err(invalid(
                        Some(expected),
                        Some(*ty),
                        VerifyConstantReason::Union {
                            name: None,
                            reason: VerifyConstantUnionReason::NonAggregateType,
                        },
                    )),
                }
            },
            ConstantValue::ArrayDescriptor {
                ty,
                data,
                count,
                capacity,
            } => {
                if !same_type_or_distinct(types, *ty, expected) {
                    return Err(invalid(
                        Some(expected),
                        Some(*ty),
                        VerifyConstantReason::ArrayDescriptor(
                            VerifyArrayDescriptorReason::TypeDisagree,
                        ),
                    ));
                }
                let (element, resizable) = match types.get(shape_expected) {
                    Some(Type::ArrayView { element }) => (*element, false),
                    Some(Type::ResizableArray { element }) => (*element, true),
                    _ => {
                        return Err(invalid(
                            Some(expected),
                            None,
                            VerifyConstantReason::ArrayDescriptor(
                                VerifyArrayDescriptorReason::NonArrayType,
                            ),
                        ));
                    },
                };
                if count < &BigInt::from(0) {
                    return Err(invalid(
                        Some(expected),
                        None,
                        VerifyConstantReason::ArrayDescriptor(
                            VerifyArrayDescriptorReason::CountNegative,
                        ),
                    ));
                }
                if resizable {
                    let capacity = capacity.as_ref().ok_or_else(|| {
                        invalid(
                            Some(expected),
                            None,
                            VerifyConstantReason::ArrayDescriptor(
                                VerifyArrayDescriptorReason::MissingCapacity,
                            ),
                        )
                    })?;
                    if capacity < &BigInt::from(0) {
                        return Err(invalid(
                            Some(expected),
                            None,
                            VerifyConstantReason::ArrayDescriptor(
                                VerifyArrayDescriptorReason::CapacityNegative,
                            ),
                        ));
                    }
                    if count > capacity {
                        return Err(invalid(
                            Some(expected),
                            None,
                            VerifyConstantReason::ArrayDescriptor(
                                VerifyArrayDescriptorReason::CountExceedsCapacity,
                            ),
                        ));
                    }
                } else if capacity.is_some() {
                    return Err(invalid(
                        Some(expected),
                        None,
                        VerifyConstantReason::ArrayDescriptor(
                            VerifyArrayDescriptorReason::ViewHasCapacity,
                        ),
                    ));
                }
                verify_descriptor_data(
                    *data,
                    element,
                    count,
                    capacity.as_ref(),
                    constants,
                    types,
                    aggregates,
                    target,
                    type_infos,
                    visiting,
                )?;
                Ok(())
            },
            ConstantValue::Any { witness, payload } => {
                let any = strip_distinct(types, expected)?;
                if !matches!(
                    types.get(any),
                    Some(Type::Primitive(jai_semantic_model::PrimitiveType::Any))
                ) {
                    return Err(invalid(
                        Some(expected),
                        None,
                        VerifyConstantReason::AnyNonAny,
                    ));
                }
                verify_constant_tree(
                    *payload, *witness, constants, types, aggregates, target, type_infos, visiting,
                )
            },
            value => match origin {
                ConstantValueOrigin::Interned(id) => {
                    verify_constant_leaf(id, value, expected, types, aggregates, target, type_infos)
                },
                ConstantValueOrigin::TypeInfo { .. } => match verify_constant_leaf_value(
                    value, expected, types, aggregates, target, type_infos,
                ) {
                    Ok(()) => Ok(()),
                    Err(VerifyConstantLeafFailure::Type(error)) => Err(error),
                    Err(VerifyConstantLeafFailure::Reason { expected, reason }) => {
                        Err(invalid(Some(expected), None, reason))
                    },
                },
            },
        }
    })();
    result
}

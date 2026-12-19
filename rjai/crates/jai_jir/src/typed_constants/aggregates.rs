use super::*;

pub(crate) fn verify_aggregate_metadata(
    type_id: TypeId,
    emitted_preentry_storage: bool,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    constants: &ConstantInterner,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
    visiting: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    let Some(Type::Aggregate {
        definition: aggregate_id,
        ..
    }) = types.get(type_id)
    else {
        return Ok(());
    };
    let Some(aggregate) = aggregates.get_finalized(*aggregate_id) else {
        return Err(type_shape(
            type_id,
            Some(*aggregate_id),
            VerifyTypeShapeReason::AggregateNotPublished,
        ));
    };
    let kind = aggregate.key.kind;
    for parameter in &aggregate.parameters {
        if let Some(default) = parameter.default.resolved() {
            verify_constant_tree(
                default.value,
                default.ty,
                constants,
                types,
                aggregates,
                target,
                type_infos,
                visiting,
            )?;
        }
    }
    let associated = aggregate.associated_declarations().map_err(|_| {
        type_shape(
            type_id,
            Some(*aggregate_id),
            VerifyTypeShapeReason::Unresolved,
        )
    })?;
    for declaration in associated {
        let Some(associated_type) = declaration.payload.ty.final_type() else {
            continue;
        };
        let jai_semantic_model::AggregateDeclarationValue::Constant(value) =
            declaration.payload.value
        else {
            continue;
        };
        // Associated type declarations store their target in `ty`; their
        // initializer is a compile-time value of Jai's `Type` type.
        let expected = if matches!(constants.get(value), Some(ConstantValue::Type(_))) {
            types
                .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Type))
                .ok_or_else(|| {
                    type_shape(type_id, Some(*aggregate_id), VerifyTypeShapeReason::Missing)
                })?
        } else {
            associated_type
        };
        verify_constant_tree(
            value, expected, constants, types, aggregates, target, type_infos, visiting,
        )?;
    }
    match kind {
        AggregateKind::Struct | AggregateKind::Union => {
            let fields = aggregate.field_records().map_err(|_| {
                type_shape(
                    type_id,
                    Some(*aggregate_id),
                    VerifyTypeShapeReason::Unresolved,
                )
            })?;
            for member in fields.iter() {
                let member_type = member.ty().ok_or_else(|| {
                    type_shape(
                        type_id,
                        Some(*aggregate_id),
                        VerifyTypeShapeReason::Unresolved,
                    )
                })?;
                if member.initialization_pending() && !emitted_preentry_storage {
                    return Err(type_shape(
                        type_id,
                        Some(*aggregate_id),
                        VerifyTypeShapeReason::Unresolved,
                    ));
                }
                if let Some(initializer) = member.default_value() {
                    verify_constant_tree(
                        initializer,
                        member_type,
                        constants,
                        types,
                        aggregates,
                        target,
                        type_infos,
                        visiting,
                    )?;
                }
                if let Some(tag) = member.union_tag() {
                    if kind != AggregateKind::Union {
                        return Err(type_info_err(
                            None,
                            None,
                            VerifyTypeInfoReason::StructMemberHasUnion {
                                source: type_id,
                                definition: *aggregate_id,
                                member: member.name().to_owned(),
                            },
                        ));
                    }
                    let tag_type = aggregate
                        .union_tag
                        .as_ref()
                        .ok_or_else(|| {
                            type_info_err(None, None, VerifyTypeInfoReason::TaggedNoTag {
                                source: type_id,
                                definition: *aggregate_id,
                            })
                        })?
                        .ty;
                    verify_constant_tree(
                        tag, tag_type, constants, types, aggregates, target, type_infos, visiting,
                    )?;
                }
            }
            if let Some(tag) = &aggregate.union_tag {
                if kind != AggregateKind::Union {
                    return Err(type_info_err(
                        None,
                        None,
                        VerifyTypeInfoReason::NonUnionHasTag {
                            source: type_id,
                            definition: *aggregate_id,
                        },
                    ));
                }
                if let Some(default) = tag.default.constant() {
                    verify_constant_tree(
                        default, tag.ty, constants, types, aggregates, target, type_infos, visiting,
                    )?;
                }
            }
        },
        AggregateKind::Enum | AggregateKind::EnumFlags => {
            let enum_members = aggregate.enum_members().map_err(|_| {
                type_shape(
                    type_id,
                    Some(*aggregate_id),
                    VerifyTypeShapeReason::AggregateNotPublished,
                )
            })?;
            let underlying = aggregate.underlying.ok_or_else(|| {
                type_info_err(None, None, VerifyTypeInfoReason::EnumNoUnderlying {
                    source: type_id,
                    definition: *aggregate_id,
                })
            })?;
            for member in enum_members.members() {
                let value = member.payload.value;
                if visiting.contains(&value) {
                    let constant = constants.get(value).ok_or_else(|| {
                        constant_err(value, Some(underlying), None, VerifyConstantReason::Missing)
                    })?;
                    verify_constant_leaf(
                        value, constant, underlying, types, aggregates, target, type_infos,
                    )?;
                } else {
                    verify_constant_tree(
                        value, underlying, constants, types, aggregates, target, type_infos,
                        visiting,
                    )?;
                }
            }
        },
        AggregateKind::Interface => {},
    }
    Ok(())
}

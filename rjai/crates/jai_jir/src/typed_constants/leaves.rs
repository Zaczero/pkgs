use super::*;

pub(super) fn verify_constant_leaf(
    id: ConstId,
    value: &ConstantValue,
    expected: TypeId,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
) -> Result<(), VerifyError> {
    match verify_constant_leaf_value(value, expected, types, aggregates, target, type_infos) {
        Ok(()) => Ok(()),
        Err(VerifyConstantLeafFailure::Type(error)) => Err(error),
        Err(VerifyConstantLeafFailure::Reason { expected, reason }) => {
            Err(constant_err(id, Some(expected), None, reason))
        },
    }
}

pub(crate) fn verify_constant_leaf_value(
    value: &ConstantValue,
    expected: TypeId,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
) -> Result<(), VerifyConstantLeafFailure> {
    let expected_type_id = expected;
    let expected = strip_distinct(types, expected).map_err(VerifyConstantLeafFailure::Type)?;
    let expected_type = types.get(expected).ok_or_else(|| {
        VerifyConstantLeafFailure::Type(type_shape(expected, None, VerifyTypeShapeReason::Missing))
    })?;
    let fail = |reason| Err(VerifyConstantLeafFailure::Reason { expected, reason });
    let absolute_pointer_type = match value {
        ConstantValue::AbsolutePointer { ty, .. } => Some(*ty),
        _ => None,
    };
    match value {
        ConstantValue::Integer(value) if integer_type(types, aggregates, expected) => {
            integer_domain(types, aggregates, expected, target).map_or(
                Ok(()),
                |(minimum, maximum)| {
                    if value < &minimum || value > &maximum {
                        fail(VerifyConstantReason::IntegerOutOfRange {
                            value: value.to_string(),
                            minimum: minimum.to_string(),
                            maximum: maximum.to_string(),
                        })
                    } else {
                        Ok(())
                    }
                },
            )
        },
        ConstantValue::Bool(_)
            if matches!(
                expected_type,
                Type::Primitive(jai_semantic_model::PrimitiveType::Bool)
            ) =>
        {
            Ok(())
        },
        ConstantValue::Float(_)
            if matches!(
                expected_type,
                Type::Primitive(
                    jai_semantic_model::PrimitiveType::F32 | jai_semantic_model::PrimitiveType::F64
                ) | Type::UntypedFloat
            ) =>
        {
            Ok(())
        },
        ConstantValue::String(_)
            if matches!(
                expected_type,
                Type::Primitive(jai_semantic_model::PrimitiveType::String)
            ) =>
        {
            Ok(())
        },
        ConstantValue::Character(value) if integer_type(types, aggregates, expected) => {
            integer_domain(types, aggregates, expected, target).map_or(
                Ok(()),
                |(minimum, maximum)| {
                    let value = BigInt::from(*value);
                    if value < minimum || value > maximum {
                        fail(VerifyConstantReason::CharacterOutOfRange)
                    } else {
                        Ok(())
                    }
                },
            )
        },
        ConstantValue::Null
            if matches!(
                expected_type,
                Type::Pointer { .. }
                    | Type::Procedure { .. }
                    | Type::Primitive(
                        jai_semantic_model::PrimitiveType::Void
                            | jai_semantic_model::PrimitiveType::Type
                            | jai_semantic_model::PrimitiveType::Any
                            | jai_semantic_model::PrimitiveType::Code
                            | jai_semantic_model::PrimitiveType::CodeNode
                    )
            ) || matches!(expected_type, Type::Null) =>
        {
            Ok(())
        },
        ConstantValue::Type(type_id)
            if matches!(
                expected_type,
                Type::Primitive(jai_semantic_model::PrimitiveType::Type)
            ) && types.get(*type_id).is_some() =>
        {
            Ok(())
        },
        ConstantValue::TypeInfo { owner, id }
            if is_type_info_pointer(types, expected_type)
                && type_infos.is_none_or(|resolver| {
                    if id.is_published_image() {
                        resolver
                            .published_type_info_graph(*id)
                            .is_some_and(|graph| graph.get(*id).is_some())
                    } else {
                        resolver
                            .type_info_store(*owner)
                            .is_some_and(|store| store.get(*id).is_some())
                    }
                }) =>
        {
            Ok(())
        },
        ConstantValue::Code { .. }
            if matches!(
                expected_type,
                Type::Primitive(jai_semantic_model::PrimitiveType::Code)
            ) =>
        {
            Ok(())
        },
        ConstantValue::CodeNode { .. }
            if matches!(
                expected_type,
                Type::Primitive(jai_semantic_model::PrimitiveType::CodeNode)
            ) =>
        {
            Ok(())
        },
        ConstantValue::DataPointer { .. } if matches!(expected_type, Type::Pointer { .. }) => {
            Ok(())
        },
        ConstantValue::AbsolutePointer { address, .. }
            if matches!(expected_type, Type::Pointer { .. } | Type::Procedure { .. })
                && absolute_pointer_type == Some(expected_type_id)
                && jai_semantic_model::absolute_pointer_address_is_canonical(address, target) =>
        {
            Ok(())
        },
        ConstantValue::ProcedureAddress { ty, .. }
            if matches!(expected_type, Type::Pointer { .. }) && *ty == expected =>
        {
            Ok(())
        },
        ConstantValue::Procedure { ty, .. }
            if matches!(expected_type, Type::Procedure { .. })
                && jai_semantic_model::procedure_signature_compatible(
                    *ty,
                    expected,
                    jai_semantic_model::ProcedureSignatureComparison::PROCEDURE_VALUE,
                    |type_id| types.get(type_id).cloned(),
                ) =>
        {
            Ok(())
        },
        ConstantValue::Error => fail(VerifyConstantReason::EscapedError),
        _ => fail(VerifyConstantReason::LeafMismatch),
    }
}

pub(super) fn integer_type(types: &TypeInterner, aggregates: &AggregateStore, ty: TypeId) -> bool {
    match types.get(ty) {
        Some(Type::Distinct { underlying, .. }) => integer_type(types, aggregates, *underlying),
        Some(Type::UntypedInteger) => true,
        Some(Type::Primitive(primitive)) => matches!(
            primitive,
            jai_semantic_model::PrimitiveType::U8
                | jai_semantic_model::PrimitiveType::U16
                | jai_semantic_model::PrimitiveType::U32
                | jai_semantic_model::PrimitiveType::U64
                | jai_semantic_model::PrimitiveType::U128
                | jai_semantic_model::PrimitiveType::S8
                | jai_semantic_model::PrimitiveType::S16
                | jai_semantic_model::PrimitiveType::S32
                | jai_semantic_model::PrimitiveType::S64
                | jai_semantic_model::PrimitiveType::S128
        ),
        Some(Type::Aggregate {
            definition: aggregate_id,
            ..
        }) => aggregates
            .get_finalized(*aggregate_id)
            .filter(|definition| {
                matches!(
                    definition.key.kind,
                    AggregateKind::Enum | AggregateKind::EnumFlags
                )
            })
            .and_then(|definition| definition.underlying)
            .is_some_and(|underlying| integer_type(types, aggregates, underlying)),
        _ => false,
    }
}

pub(super) fn integer_domain(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    ty: TypeId,
    target: &TargetSpec,
) -> Option<(BigInt, BigInt)> {
    let ty = strip_distinct(types, ty).ok()?;
    let representation = match types.get(ty)? {
        Type::Primitive(primitive) => primitive.integer_representation(target),
        Type::Aggregate {
            definition: aggregate_id,
            ..
        } => {
            let definition = aggregates
                .get_finalized(*aggregate_id)
                .filter(|definition| {
                    matches!(
                        definition.key.kind,
                        AggregateKind::Enum | AggregateKind::EnumFlags
                    )
                })?;
            let underlying = definition.underlying?;
            return integer_domain(types, aggregates, underlying, target);
        },
        Type::UntypedInteger => return None,
        _ => None,
    }?;
    let one = BigInt::one();
    if representation.signed {
        let high = &one << (representation.bits - 1);
        Some((-high.clone(), high - one))
    } else {
        Some((BigInt::from(0), (&one << representation.bits) - one))
    }
}

pub(super) fn is_type_info_pointer(types: &TypeInterner, ty: &Type) -> bool {
    let Type::Pointer { pointee, .. } = ty else {
        return false;
    };
    matches!(types.get(*pointee), Some(Type::Aggregate { .. }))
}

pub(crate) enum VerifyConstantLeafFailure {
    Type(VerifyError),
    Reason {
        expected: TypeId,
        reason: VerifyConstantReason,
    },
}

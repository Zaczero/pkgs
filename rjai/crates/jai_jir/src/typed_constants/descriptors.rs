use super::*;

pub(super) fn verify_descriptor_data(
    data: ConstId,
    element: TypeId,
    count: &BigInt,
    capacity: Option<&BigInt>,
    constants: &ConstantInterner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
    visiting: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    let (storage_type, fields, trailing_bytes) = match constants.get(data).ok_or_else(|| {
        constant_err(
            data,
            Some(element),
            None,
            VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::DataMissing),
        )
    })? {
        ConstantValue::Null => {
            if !count.is_zero() || capacity.is_some_and(|capacity| !capacity.is_zero()) {
                return Err(constant_err(
                    data,
                    Some(element),
                    None,
                    VerifyConstantReason::ArrayDescriptor(
                        VerifyArrayDescriptorReason::NullRequiresZero,
                    ),
                ));
            }
            return Ok(());
        },
        ConstantValue::DataPointer { .. } => return Ok(()),
        ConstantValue::AbsolutePointer { ty, address } => {
            let pointer_type = strip_distinct(types, *ty)?;
            let Some(Type::Pointer { pointee, .. }) = types.get(pointer_type) else {
                return Err(constant_err(
                    data,
                    Some(element),
                    Some(*ty),
                    VerifyConstantReason::ArrayDescriptor(
                        VerifyArrayDescriptorReason::WrongElement,
                    ),
                ));
            };
            if !same_type_or_distinct(types, *pointee, element)
                || !jai_semantic_model::absolute_pointer_address_is_canonical(address, target)
            {
                return Err(constant_err(
                    data,
                    Some(element),
                    Some(*ty),
                    VerifyConstantReason::ArrayDescriptor(
                        VerifyArrayDescriptorReason::WrongElement,
                    ),
                ));
            }
            return Ok(());
        },
        ConstantValue::Aggregate { ty, fields } => (*ty, fields.as_slice(), None),
        ConstantValue::ArrayStorage {
            ty,
            fields,
            trailing_bytes,
            ..
        } => (*ty, fields.as_slice(), Some(trailing_bytes.as_slice())),
        ConstantValue::Storage { ty, .. } => {
            verify_constant_tree(
                data, *ty, constants, types, aggregates, target, type_infos, visiting,
            )?;
            (*ty, &[][..], None)
        },
        ConstantValue::Error
        | ConstantValue::Bool(_)
        | ConstantValue::Integer(_)
        | ConstantValue::Float(_)
        | ConstantValue::String(_)
        | ConstantValue::Character(_)
        | ConstantValue::Type(_)
        | ConstantValue::TypeInfo { .. }
        | ConstantValue::Procedure { .. }
        | ConstantValue::ProcedureAddress { .. }
        | ConstantValue::ArrayDescriptor { .. }
        | ConstantValue::Any { .. }
        | ConstantValue::Code { .. }
        | ConstantValue::CodeNode { .. } => {
            return Err(constant_err(
                data,
                Some(element),
                None,
                VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::NotStorage),
            ));
        },
    };
    if !descriptor_data_type(types, storage_type, element) {
        return Err(constant_err(
            data,
            Some(element),
            Some(storage_type),
            VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::WrongElement),
        ));
    }
    let limit = count.to_usize().ok_or_else(|| {
        constant_err(
            data,
            Some(element),
            None,
            VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::CountTooLarge),
        )
    })?;
    let storage_length = match types.get(strip_distinct(types, storage_type)?) {
        Some(Type::FixedArray { length, .. }) => usize::try_from(*length).map_err(|_| {
            constant_err(
                data,
                Some(element),
                None,
                VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::BackingTooLarge),
            )
        })?,
        _ => limit,
    };
    if limit > storage_length {
        return Err(constant_err(
            data,
            Some(element),
            None,
            VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::CountExceedsStorage),
        ));
    }
    let length = u64::try_from(limit).map_err(|_| {
        constant_err(
            data,
            Some(element),
            None,
            VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::CountTooLarge),
        )
    })?;
    let array = jai_semantic_model::type_to_string(types, aggregates, storage_type)
        .unwrap_or_else(|| format!("#{}", storage_type.0));
    let fields = jai_semantic_model::resolve_array_constant_fields(fields, Some(length), &array)
        .map_err(|error| {
            let reason = match error {
                jai_semantic_model::ArrayConstantFieldError::NonIndex { .. } => {
                    VerifyArrayDescriptorReason::NonIndexField
                },
                jai_semantic_model::ArrayConstantFieldError::DuplicateIndex { .. }
                | jai_semantic_model::ArrayConstantFieldError::OutOfRange { .. }
                | jai_semantic_model::ArrayConstantFieldError::TooManyPositional { .. } => {
                    VerifyArrayDescriptorReason::ElementIndex
                },
            };
            constant_err(
                data,
                Some(element),
                None,
                VerifyConstantReason::ArrayDescriptor(reason),
            )
        })?;
    for (_, child) in fields {
        verify_constant_tree(
            child, element, constants, types, aggregates, target, type_infos, visiting,
        )?;
    }
    if let (Some(trailing_bytes), Some(capacity)) = (trailing_bytes, capacity) {
        let count = count.to_u64().ok_or_else(|| {
            constant_err(
                data,
                Some(element),
                None,
                VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::CountTooLarge),
            )
        })?;
        let capacity = capacity.to_u64().ok_or_else(|| {
            constant_err(
                data,
                Some(element),
                None,
                VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::BackingTooLarge),
            )
        })?;
        let mut layouts = LayoutStore::new();
        let layout = layouts
            .layout_of(types, aggregates, element, target)
            .map_err(|_| {
                constant_err(
                    data,
                    Some(element),
                    None,
                    VerifyConstantReason::ArrayDescriptor(
                        VerifyArrayDescriptorReason::BackingTooLarge,
                    ),
                )
            })?;
        let stride = layouts
            .get(layout)
            .ok_or_else(|| {
                constant_err(
                    data,
                    Some(element),
                    None,
                    VerifyConstantReason::ArrayDescriptor(
                        VerifyArrayDescriptorReason::BackingTooLarge,
                    ),
                )
            })?
            .size;
        let available = count
            .checked_mul(stride)
            .and_then(|size| size.checked_add(trailing_bytes.len() as u64))
            .ok_or_else(|| {
                constant_err(
                    data,
                    Some(element),
                    None,
                    VerifyConstantReason::ArrayDescriptor(
                        VerifyArrayDescriptorReason::BackingTooLarge,
                    ),
                )
            })?;
        let required = capacity.checked_mul(stride).ok_or_else(|| {
            constant_err(
                data,
                Some(element),
                None,
                VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::BackingTooLarge),
            )
        })?;
        if available < required {
            return Err(constant_err(
                data,
                Some(element),
                None,
                VerifyConstantReason::ArrayDescriptor(VerifyArrayDescriptorReason::BackingTooLarge),
            ));
        }
    }
    Ok(())
}

pub(super) fn descriptor_data_type(types: &TypeInterner, data_ty: TypeId, element: TypeId) -> bool {
    let Ok(data_ty) = strip_distinct(types, data_ty) else {
        return false;
    };
    data_ty == element
        || matches!(types.get(data_ty), Some(Type::FixedArray { element: data_element, .. } | Type::ArrayView { element: data_element } | Type::ResizableArray { element: data_element }) if same_type_or_distinct(types, *data_element, element))
}

//! The Type_Info and constant graph reachable from a published root, and the
//! check that it is closed before anything enters the registry.

use std::collections::{BTreeMap, BTreeSet};

use jai_semantic_model::{
    ConstId, ConstantInterner, ConstantValue, SemanticStoreOwnerId, TargetSpec, TypeInfoConstant,
    TypeInfoData, TypeInfoId,
};

fn source_type_info(
    store: &dyn jai_semantic_model::TypeInfoRead,
    source_owner: SemanticStoreOwnerId,
    source_type: jai_semantic_model::TypeId,
    target: &TargetSpec,
) -> Option<TypeInfoId> {
    let id = store.record_of(source_type, target)?;
    (store.get(id)?.source.ty.owner() == source_owner).then_some(id)
}

fn collect_constant_reachable(
    constants: &ConstantInterner,
    id: ConstId,
    seen_constants: &mut BTreeSet<ConstId>,
    seen_types: &mut BTreeSet<TypeInfoId>,
    store: &dyn jai_semantic_model::TypeInfoRead,
    source_owner: SemanticStoreOwnerId,
    target: &TargetSpec,
) {
    if !seen_constants.insert(id) {
        return;
    }
    let Some(value) = constants.get(id) else {
        return;
    };
    match value {
        ConstantValue::TypeInfo { owner, id }
            if store
                .metadata_owner()
                .is_none_or(|store_owner| store_owner == *owner) =>
        {
            collect_reachable(store, *id, seen_types, constants, seen_constants)
        },
        ConstantValue::Any { witness, payload } => {
            if let Some(id) = source_type_info(store, source_owner, *witness, target) {
                collect_reachable(store, id, seen_types, constants, seen_constants);
            }
            collect_constant_reachable(
                constants,
                *payload,
                seen_constants,
                seen_types,
                store,
                source_owner,
                target,
            )
        },
        ConstantValue::ArrayDescriptor { data, .. } => collect_constant_reachable(
            constants,
            *data,
            seen_constants,
            seen_types,
            store,
            source_owner,
            target,
        ),
        ConstantValue::Aggregate { fields, .. } => {
            for (_, child) in fields {
                collect_constant_reachable(
                    constants,
                    *child,
                    seen_constants,
                    seen_types,
                    store,
                    source_owner,
                    target,
                );
            }
        },
        ConstantValue::ArrayStorage { fields, .. } => {
            for (_, child) in fields {
                collect_constant_reachable(
                    constants,
                    *child,
                    seen_constants,
                    seen_types,
                    store,
                    source_owner,
                    target,
                );
            }
        },
        ConstantValue::Storage { storage, .. } => {
            for piece in storage.pieces() {
                collect_constant_reachable(
                    constants,
                    piece.source(),
                    seen_constants,
                    seen_types,
                    store,
                    source_owner,
                    target,
                );
            }
        },
        _ => {},
    }
}

fn collect_embedded_constant(
    value: &ConstantValue,
    seen_types: &mut BTreeSet<TypeInfoId>,
    constants: &ConstantInterner,
    seen_constants: &mut BTreeSet<ConstId>,
    store: &dyn jai_semantic_model::TypeInfoRead,
    source_owner: SemanticStoreOwnerId,
    target: &TargetSpec,
) {
    match value {
        ConstantValue::TypeInfo { owner, id }
            if store
                .metadata_owner()
                .is_none_or(|store_owner| store_owner == *owner) =>
        {
            collect_reachable(store, *id, seen_types, constants, seen_constants)
        },
        ConstantValue::Any { witness, payload } => {
            if let Some(id) = source_type_info(store, source_owner, *witness, target) {
                collect_reachable(store, id, seen_types, constants, seen_constants);
            }
            collect_constant_reachable(
                constants,
                *payload,
                seen_constants,
                seen_types,
                store,
                source_owner,
                target,
            )
        },
        ConstantValue::ArrayDescriptor { data, .. } => collect_constant_reachable(
            constants,
            *data,
            seen_constants,
            seen_types,
            store,
            source_owner,
            target,
        ),
        ConstantValue::Aggregate { fields, .. } => {
            for (_, child) in fields {
                collect_constant_reachable(
                    constants,
                    *child,
                    seen_constants,
                    seen_types,
                    store,
                    source_owner,
                    target,
                );
            }
        },
        ConstantValue::ArrayStorage { fields, .. } => {
            for (_, child) in fields {
                collect_constant_reachable(
                    constants,
                    *child,
                    seen_constants,
                    seen_types,
                    store,
                    source_owner,
                    target,
                );
            }
        },
        ConstantValue::Storage { storage, .. } => {
            for piece in storage.pieces() {
                collect_constant_reachable(
                    constants,
                    piece.source(),
                    seen_constants,
                    seen_types,
                    store,
                    source_owner,
                    target,
                );
            }
        },
        _ => {},
    }
}

pub(super) fn collect_reachable(
    store: &dyn jai_semantic_model::TypeInfoRead,
    id: TypeInfoId,
    seen: &mut BTreeSet<TypeInfoId>,
    constants: &ConstantInterner,
    seen_constants: &mut BTreeSet<ConstId>,
) {
    if !seen.insert(id) {
        return;
    }
    let Some(info) = store.get(id) else {
        return;
    };
    match &info.data {
        TypeInfoData::Pointer { pointee, .. } => {
            collect_reachable(store, *pointee, seen, constants, seen_constants)
        },
        TypeInfoData::Array { element_type, .. } => {
            collect_reachable(store, *element_type, seen, constants, seen_constants)
        },
        TypeInfoData::Struct {
            members,
            parameters,
            specified_parameters,
            polymorph_source_struct,
            constant_storage,
            tagged_union_bindings,
            ..
        } => {
            for member in members {
                collect_reachable(store, member.ty, seen, constants, seen_constants);
            }
            for member in parameters {
                collect_reachable(store, member.ty, seen, constants, seen_constants);
            }
            for member in specified_parameters {
                collect_reachable(store, member.ty, seen, constants, seen_constants);
            }
            if let Some(source) = polymorph_source_struct {
                collect_reachable(store, *source, seen, constants, seen_constants);
            }
            for entry in constant_storage {
                collect_reachable(store, entry.ty, seen, constants, seen_constants);
                match &entry.value {
                    TypeInfoConstant::Type(named) => {
                        collect_reachable(store, *named, seen, constants, seen_constants)
                    },
                    TypeInfoConstant::Value(value) => collect_embedded_constant(
                        value,
                        seen,
                        constants,
                        seen_constants,
                        store,
                        info.source.ty.owner(),
                        &info.source.target,
                    ),
                }
            }
            for (_, value) in tagged_union_bindings {
                collect_constant_reachable(
                    constants,
                    *value,
                    seen_constants,
                    seen,
                    store,
                    info.source.ty.owner(),
                    &info.source.target,
                );
            }
        },
        TypeInfoData::Enum {
            internal_type,
            values,
            ..
        } => {
            collect_reachable(store, *internal_type, seen, constants, seen_constants);
            for value in values {
                collect_embedded_constant(
                    value,
                    seen,
                    constants,
                    seen_constants,
                    store,
                    info.source.ty.owner(),
                    &info.source.target,
                );
            }
        },
        TypeInfoData::Procedure {
            argument_types,
            return_types,
            ..
        } => {
            for argument in argument_types {
                collect_reachable(store, *argument, seen, constants, seen_constants);
            }
            for ret in return_types {
                collect_reachable(store, *ret, seen, constants, seen_constants);
            }
        },
        TypeInfoData::Variant { variant_of, .. } => {
            collect_reachable(store, *variant_of, seen, constants, seen_constants)
        },
        TypeInfoData::None | TypeInfoData::Integer { .. } | TypeInfoData::Float { .. } => {},
    }
}

pub(super) fn graph_is_complete(
    store: &dyn jai_semantic_model::TypeInfoRead,
    constants: &ConstantInterner,
    reachable: &BTreeSet<TypeInfoId>,
    reachable_constants: &BTreeSet<ConstId>,
    source_owner: SemanticStoreOwnerId,
    target: &TargetSpec,
) -> bool {
    fn constant_is_complete(
        id: ConstId,
        store: &dyn jai_semantic_model::TypeInfoRead,
        constants: &ConstantInterner,
        reachable: &BTreeSet<TypeInfoId>,
        reachable_constants: &BTreeSet<ConstId>,
        source_owner: SemanticStoreOwnerId,
        target: &TargetSpec,
        active: &mut BTreeSet<ConstId>,
        completed: &mut BTreeMap<ConstId, bool>,
    ) -> bool {
        if let Some(complete) = completed.get(&id) {
            return *complete;
        }
        if !active.insert(id) {
            return false;
        }
        let complete = constants.get(id).is_some_and(|value| {
            constant_value_is_complete(
                value,
                store,
                constants,
                reachable,
                reachable_constants,
                source_owner,
                target,
                active,
                completed,
            )
        });
        active.remove(&id);
        completed.insert(id, complete);
        complete
    }

    fn constant_value_is_complete(
        value: &ConstantValue,
        store: &dyn jai_semantic_model::TypeInfoRead,
        constants: &ConstantInterner,
        reachable: &BTreeSet<TypeInfoId>,
        reachable_constants: &BTreeSet<ConstId>,
        source_owner: SemanticStoreOwnerId,
        target: &TargetSpec,
        active: &mut BTreeSet<ConstId>,
        completed: &mut BTreeMap<ConstId, bool>,
    ) -> bool {
        match value {
            ConstantValue::TypeInfo { owner, id } => {
                store
                    .metadata_owner()
                    .is_none_or(|store_owner| store_owner == *owner)
                    && reachable.contains(id)
                    && store.get(*id).is_some()
            },
            ConstantValue::Any { witness, payload } => {
                source_type_info(store, source_owner, *witness, target)
                    .is_some_and(|id| reachable.contains(&id) && store.get(id).is_some())
                    && reachable_constants.contains(payload)
                    && constant_is_complete(
                        *payload,
                        store,
                        constants,
                        reachable,
                        reachable_constants,
                        source_owner,
                        target,
                        active,
                        completed,
                    )
            },
            ConstantValue::ArrayDescriptor { data, .. } => {
                reachable_constants.contains(data)
                    && constant_is_complete(
                        *data,
                        store,
                        constants,
                        reachable,
                        reachable_constants,
                        source_owner,
                        target,
                        active,
                        completed,
                    )
            },
            ConstantValue::Aggregate { fields, .. }
            | ConstantValue::ArrayStorage { fields, .. } => fields.iter().all(|(_, id)| {
                reachable_constants.contains(id)
                    && constant_is_complete(
                        *id,
                        store,
                        constants,
                        reachable,
                        reachable_constants,
                        source_owner,
                        target,
                        active,
                        completed,
                    )
            }),
            ConstantValue::Storage { storage, .. } => storage.pieces().iter().all(|piece| {
                reachable_constants.contains(&piece.source())
                    && constant_is_complete(
                        piece.source(),
                        store,
                        constants,
                        reachable,
                        reachable_constants,
                        source_owner,
                        target,
                        active,
                        completed,
                    )
            }),
            _ => true,
        }
    }

    let mut active = BTreeSet::new();
    let mut completed = BTreeMap::new();
    let type_is_reachable = |id: TypeInfoId| reachable.contains(&id) && store.get(id).is_some();
    reachable.iter().copied().all(|id| {
        let Some(info) = store.get(id) else {
            return false;
        };
        match &info.data {
            TypeInfoData::None | TypeInfoData::Integer { .. } | TypeInfoData::Float { .. } => true,
            TypeInfoData::Pointer { pointee, .. } => type_is_reachable(*pointee),
            TypeInfoData::Array { element_type, .. } => type_is_reachable(*element_type),
            TypeInfoData::Struct {
                members,
                parameters,
                specified_parameters,
                polymorph_source_struct,
                constant_storage,
                tagged_union_bindings,
                ..
            } => {
                members.iter().all(|member| type_is_reachable(member.ty))
                    && parameters.iter().all(|member| type_is_reachable(member.ty))
                    && specified_parameters
                        .iter()
                        .all(|member| type_is_reachable(member.ty))
                    && polymorph_source_struct.is_none_or(type_is_reachable)
                    && constant_storage.iter().all(|entry| {
                        type_is_reachable(entry.ty)
                            && match &entry.value {
                                TypeInfoConstant::Type(named) => type_is_reachable(*named),
                                TypeInfoConstant::Value(value) => constant_value_is_complete(
                                    value,
                                    store,
                                    constants,
                                    reachable,
                                    reachable_constants,
                                    info.source.ty.owner(),
                                    &info.source.target,
                                    &mut active,
                                    &mut completed,
                                ),
                            }
                    })
                    && tagged_union_bindings.iter().all(|(_, value)| {
                        reachable_constants.contains(value)
                            && constant_is_complete(
                                *value,
                                store,
                                constants,
                                reachable,
                                reachable_constants,
                                info.source.ty.owner(),
                                &info.source.target,
                                &mut active,
                                &mut completed,
                            )
                    })
            },
            TypeInfoData::Enum {
                values,
                internal_type,
                ..
            } => {
                type_is_reachable(*internal_type)
                    && values.iter().all(|value| {
                        constant_value_is_complete(
                            value,
                            store,
                            constants,
                            reachable,
                            reachable_constants,
                            info.source.ty.owner(),
                            &info.source.target,
                            &mut active,
                            &mut completed,
                        )
                    })
            },
            TypeInfoData::Procedure {
                argument_types,
                return_types,
                ..
            } => argument_types
                .iter()
                .chain(return_types)
                .all(|id| type_is_reachable(*id)),
            TypeInfoData::Variant { variant_of, .. } => type_is_reachable(*variant_of),
        }
    }) && reachable_constants.iter().copied().all(|id| {
        constant_is_complete(
            id,
            store,
            constants,
            reachable,
            reachable_constants,
            source_owner,
            target,
            &mut active,
            &mut completed,
        )
    })
}

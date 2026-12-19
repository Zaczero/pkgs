//! `Type_Info` records demanded by constants and type metadata, and their verification.

use jai_semantic_model::{AggregateArity, TypeInfo};

use super::*;

/// A reflected view may have a concrete header while describing a source
/// constructor as its element. Only follow layout edges for storage types;
/// the descriptor graph and nominal source identities are always required.
pub(crate) fn requires_source_layout<T: Borrow<Type>>(
    info: &TypeInfo,
    store: &dyn jai_semantic_model::TypeInfoRead,
    types: &impl Fn(TypeId) -> Option<T>,
    nominal_arity: &dyn Fn(AggregateId) -> Option<AggregateArity>,
) -> bool {
    info.has_concrete_layout()
        && !info.is_polymorph_source()
        && !describes_symbolic_type(info, store, types, nominal_arity, &mut BTreeSet::new())
}

/// A concrete array header can lead to symbolic storage through its element.
/// Pointer and procedure storage demand only nominal records, so inspecting
/// pointees or expanding shared signatures here cannot justify a layout waiver.
/// Both callers separately follow every descriptor reference.
fn describes_symbolic_type<T: Borrow<Type>>(
    info: &TypeInfo,
    store: &dyn jai_semantic_model::TypeInfoRead,
    types: &impl Fn(TypeId) -> Option<T>,
    nominal_arity: &dyn Fn(AggregateId) -> Option<AggregateArity>,
    seen: &mut BTreeSet<TypeInfoId>,
) -> bool {
    if info.has_concrete_layout() && !matches!(info.data, TypeInfoData::Array { .. }) {
        return false;
    }
    let source = types(info.source.ty.type_id());
    match (source.as_ref().map(Borrow::borrow), &info.data) {
        (Some(Type::Parameter { .. } | Type::DependentMember(_)), TypeInfoData::None)
            if info.kind == jai_semantic_model::TypeInfoKind::PolymorphicVariable =>
        {
            true
        },
        (
            Some(Type::Aggregate {
                definition,
                arguments,
            }),
            TypeInfoData::Struct {
                parameters,
                specified_parameters,
                polymorph_source_struct,
                ..
            },
        ) if !info.has_concrete_layout() => match polymorph_source_struct {
            None => {
                arguments.is_empty()
                    && !parameters.is_empty()
                    && specified_parameters.is_empty()
                    && nominal_arity(*definition)
                        .is_some_and(|arity| arity.authored == parameters.len())
            },
            // Substitution can fill every parameter without selecting an
            // instance. Check the backlink to this same bare constructor.
            Some(id) => store.get(*id).is_some_and(|bare| {
                // Internal applications include inferred Type slots. Both
                // descriptors expose only the authored prefix.
                let arity = AggregateArity {
                    authored: parameters.len() + specified_parameters.len(),
                    bindings: arguments.len(),
                };
                !bare.has_concrete_layout()
                    && bare.is_polymorph_source()
                    && nominal_arity(*definition) == Some(arity)
                    && matches!(&bare.data, TypeInfoData::Struct {
                        parameters, specified_parameters, ..
                    } if specified_parameters.is_empty() && parameters.len() == arity.authored)
                    && matches!(types(bare.source.ty.type_id()).as_ref().map(Borrow::borrow),
                        Some(Type::Aggregate { definition: template, arguments })
                            if template == definition && arguments.is_empty())
            }),
        },
        (
            Some(Type::FixedArraySymbolic { element, .. }),
            TypeInfoData::Array {
                element_type,
                array_kind: jai_semantic_model::TypeInfoArrayKind::Fixed,
                count: None,
            },
        ) => {
            !info.has_concrete_layout()
                && Type::retains_unbound_binder(types, info.source.ty.type_id())
                && store
                    .get(*element_type)
                    .is_some_and(|child| child.source.ty.type_id() == *element)
        },
        (
            Some(
                Type::ArrayView { element }
                | Type::ResizableArray { element }
                | Type::FixedArray { element, .. },
            ),
            TypeInfoData::Array { element_type, .. },
        ) => {
            seen.insert(info.id)
                && store.get(*element_type).is_some_and(|child| {
                    child.source.ty.type_id() == *element
                        && describes_symbolic_type(child, store, types, nominal_arity, seen)
                })
        },
        _ => false,
    }
}

fn verify_type_info_tagged_bindings(
    source_type: TypeId,
    bindings: &[(jai_semantic_model::AggregateMemberId, ConstId)],
    reflected_members: &[jai_semantic_model::TypeInfoMember],
    types: &TypeInterner,
    aggregates: &AggregateStore,
    constants: &ConstantInterner,
    target: &TargetSpec,
    type_infos: &dyn jai_semantic_model::TypeInfoRead,
    visiting: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    if bindings.is_empty() {
        return Ok(());
    }
    let Type::Aggregate {
        definition: aggregate_id,
        ..
    } = types
        .get(source_type)
        .ok_or_else(|| type_shape(source_type, None, VerifyTypeShapeReason::Missing))?
    else {
        return Err(type_info_err(
            None,
            None,
            VerifyTypeInfoReason::TaggedNonAggregate {
                source: source_type,
            },
        ));
    };
    let aggregate = aggregates
        .get_finalized(*aggregate_id)
        .filter(|definition| {
            matches!(
                definition.key.kind,
                AggregateKind::Struct | AggregateKind::Union
            )
        })
        .ok_or_else(|| {
            type_info_err(None, None, VerifyTypeInfoReason::TaggedNotPublished {
                source: source_type,
                definition: *aggregate_id,
            })
        })?;
    let tag_type = aggregate
        .union_tag
        .as_ref()
        .ok_or_else(|| {
            type_info_err(None, None, VerifyTypeInfoReason::TaggedNoTag {
                source: source_type,
                definition: *aggregate_id,
            })
        })?
        .ty;
    let fields = aggregate.field_records().map_err(|_| {
        type_info_err(None, None, VerifyTypeInfoReason::TaggedNotPublished {
            source: source_type,
            definition: *aggregate_id,
        })
    })?;
    for (identity, constant) in bindings {
        let member = fields.get_by_identity(*identity).ok_or_else(|| {
            type_info_err(None, None, VerifyTypeInfoReason::TaggedUnknownMember {
                source: source_type,
                definition: *aggregate_id,
                member: format!("identity {identity:?}"),
            })
        })?;
        if !reflected_members
            .iter()
            .any(|member| member.identity == Some(*identity))
        {
            return Err(type_info_err(
                None,
                None,
                VerifyTypeInfoReason::TaggedUnknownMember {
                    source: source_type,
                    definition: *aggregate_id,
                    member: member.name().to_owned(),
                },
            ));
        }
        if member.union_tag().is_none() {
            return Err(type_info_err(
                None,
                None,
                VerifyTypeInfoReason::TaggedMissingMemberTag {
                    source: source_type,
                    definition: *aggregate_id,
                    member: member.name().to_owned(),
                },
            ));
        }
        verify_constant_tree(
            *constant,
            tag_type,
            constants,
            types,
            aggregates,
            target,
            Some(type_infos),
            visiting,
        )?;
    }
    Ok(())
}

fn declared_type_info_layout(
    owner: MetadataOwnerId,
    info: &TypeInfo,
    types: &TypeInterner,
    aggregates: &AggregateStore,
) -> Result<TypeId, VerifyError> {
    info.kind
        .declared_record_type(
            |kind, name| aggregates.find_canonical(kind, name),
            |ty| types.find(ty),
        )
        .ok_or_else(|| {
            type_info_err(
                Some(owner),
                Some(info.id),
                VerifyTypeInfoReason::RecordMissing,
            )
        })
}

pub(crate) fn collect_type_info_handles(
    id: ConstId,
    constants: &ConstantInterner,
    type_infos: &dyn TypeInfoByOwner,
    execution_owner: Option<MetadataOwnerId>,
    visiting: &mut BTreeSet<ConstId>,
    handles: &mut BTreeSet<(MetadataOwnerId, TypeInfoId)>,
) -> Result<(), VerifyError> {
    if !visiting.insert(id) {
        return Ok(());
    }
    let Some(value) = constants.get(id) else {
        return Ok(());
    };
    collect_type_info_from_value(
        value,
        constants,
        type_infos,
        execution_owner,
        visiting,
        handles,
    )
}

fn collect_type_info_from_value(
    value: &ConstantValue,
    constants: &ConstantInterner,
    type_infos: &dyn TypeInfoByOwner,
    execution_owner: Option<MetadataOwnerId>,
    visiting: &mut BTreeSet<ConstId>,
    handles: &mut BTreeSet<(MetadataOwnerId, TypeInfoId)>,
) -> Result<(), VerifyError> {
    match value {
        ConstantValue::TypeInfo { owner, id } => {
            let found = if id.is_published_image() {
                type_infos
                    .published_type_info_graph(*id)
                    .is_some_and(|graph| graph.get(*id).is_some())
            } else {
                let store = type_infos.type_info_store(*owner).ok_or_else(|| {
                    type_info_err(Some(*owner), Some(*id), VerifyTypeInfoReason::OwnerMissing)
                })?;
                store.get(*id).is_some()
            };
            if !found {
                return Err(type_info_err(
                    Some(*owner),
                    Some(*id),
                    VerifyTypeInfoReason::RecordMissing,
                ));
            }
            handles.insert((*owner, *id));
            Ok(())
        },
        ConstantValue::Any { witness, payload } => {
            let owner = execution_owner.ok_or_else(|| {
                type_info_err(None, None, VerifyTypeInfoReason::WitnessOwnerRequired)
            })?;
            let store = type_infos.type_info_store(owner).ok_or_else(|| {
                type_info_err(Some(owner), None, VerifyTypeInfoReason::OwnerMissing)
            })?;
            let info = store.find_source_type(*witness).ok_or_else(|| {
                type_info_err(Some(owner), None, VerifyTypeInfoReason::WitnessMissing {
                    witness: *witness,
                })
            })?;
            handles.insert((owner, info));
            drop(store);
            collect_type_info_handles(
                *payload,
                constants,
                type_infos,
                execution_owner,
                visiting,
                handles,
            )
        },
        ConstantValue::ArrayDescriptor { data, .. } => collect_type_info_handles(
            *data,
            constants,
            type_infos,
            execution_owner,
            visiting,
            handles,
        ),
        ConstantValue::Aggregate { fields, .. } => {
            for (_, child) in fields {
                collect_type_info_handles(
                    *child,
                    constants,
                    type_infos,
                    execution_owner,
                    visiting,
                    handles,
                )?;
            }
            Ok(())
        },
        ConstantValue::ArrayStorage { fields, .. } => {
            for (_, child) in fields {
                collect_type_info_handles(
                    *child,
                    constants,
                    type_infos,
                    execution_owner,
                    visiting,
                    handles,
                )?;
            }
            Ok(())
        },
        ConstantValue::Storage { storage, .. } => {
            for piece in storage.pieces() {
                collect_type_info_handles(
                    piece.source(),
                    constants,
                    type_infos,
                    execution_owner,
                    visiting,
                    handles,
                )?;
            }
            Ok(())
        },
        _ => Ok(()),
    }
}

pub(crate) fn demand_type_info_from_constant(
    id: ConstId,
    constants: &ConstantInterner,
    type_infos: &dyn TypeInfoByOwner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    execution_owner: Option<MetadataOwnerId>,
    nominal_arity: &dyn Fn(AggregateId) -> Option<AggregateArity>,
    visiting_types: &mut BTreeSet<(TypeId, Option<AggregateId>)>,
    visiting_constants: &mut BTreeSet<ConstId>,
    visiting_infos: &mut BTreeSet<(MetadataOwnerId, TypeInfoId)>,
    visiting_handle_constants: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    let mut handles = BTreeSet::new();
    collect_type_info_handles(
        id,
        constants,
        type_infos,
        execution_owner,
        visiting_handle_constants,
        &mut handles,
    )?;
    for (owner, handle) in handles {
        demand_type_info_record(
            owner,
            handle,
            type_infos,
            types,
            aggregates,
            constants,
            target,
            execution_owner,
            nominal_arity,
            visiting_infos,
            visiting_types,
            visiting_constants,
            visiting_handle_constants,
        )?;
    }
    Ok(())
}

pub(crate) fn demand_type_info_record(
    owner: MetadataOwnerId,
    id: TypeInfoId,
    type_infos: &dyn TypeInfoByOwner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    constants: &ConstantInterner,
    target: &TargetSpec,
    execution_owner: Option<MetadataOwnerId>,
    nominal_arity: &dyn Fn(AggregateId) -> Option<AggregateArity>,
    visiting_infos: &mut BTreeSet<(MetadataOwnerId, TypeInfoId)>,
    visiting_types: &mut BTreeSet<(TypeId, Option<AggregateId>)>,
    visiting_constants: &mut BTreeSet<ConstId>,
    visiting_handle_constants: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    if !visiting_infos.insert((owner, id)) {
        return Ok(());
    }
    if id.is_published_image() {
        let graph = type_infos.published_type_info_graph(id).ok_or_else(|| {
            type_info_err(Some(owner), Some(id), VerifyTypeInfoReason::RecordMissing)
        })?;
        for info in graph.infos() {
            let receipt = graph.source_receipt(info.id).ok_or_else(|| {
                type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::RecordMissing,
                )
            })?;
            if receipt.root_type() != info.source.ty.type_id()
                || receipt.owner_id() != info.source.ty.owner()
                || info.data.referenced_type_infos().any(|child| {
                    !child.is_published_image()
                        || (graph.get(child).is_none()
                            && type_infos.published_type_info_graph(child).is_none())
                })
            {
                return Err(type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::RecordMissing,
                ));
            }
            let layout = declared_type_info_layout(owner, info, types, aggregates)?;
            demand_type_metadata(
                layout,
                types,
                aggregates,
                constants,
                target,
                Some(type_infos),
                execution_owner,
                nominal_arity,
                None,
                visiting_types,
                visiting_constants,
                visiting_infos,
                visiting_handle_constants,
            )?;
        }
        return Ok(());
    }
    let (source_type, embedded_values, embedded_constants, info, requires_layout) = {
        let store = type_infos.type_info_store(owner).ok_or_else(|| {
            type_info_err(Some(owner), Some(id), VerifyTypeInfoReason::OwnerMissing)
        })?;
        store.verify_record(id).map_err(|error| {
            type_info_err(Some(owner), Some(id), VerifyTypeInfoReason::Record(error))
        })?;
        let info = store.get(id).cloned().ok_or_else(|| {
            type_info_err(Some(owner), Some(id), VerifyTypeInfoReason::RecordMissing)
        })?;
        let mut embedded_values = Vec::new();
        let mut embedded_constants = Vec::new();
        match &info.data {
            TypeInfoData::Struct {
                constant_storage,
                tagged_union_bindings,
                ..
            } => {
                embedded_values.extend(constant_storage.iter().filter_map(
                    |entry| match &entry.value {
                        jai_semantic_model::TypeInfoConstant::Value(value) => Some(value.clone()),
                        jai_semantic_model::TypeInfoConstant::Type(_) => None,
                    },
                ));
                embedded_constants
                    .extend(tagged_union_bindings.iter().map(|(_, constant)| *constant));
            },
            TypeInfoData::Enum { values, .. } => embedded_values.extend(values.iter().cloned()),
            _ => {},
        }
        let requires_layout =
            requires_source_layout(&info, &*store, &|ty| types.get(ty), nominal_arity);
        (
            info.source.ty.type_id(),
            embedded_values,
            embedded_constants,
            info,
            requires_layout,
        )
    };
    verify_owned_type_info_record(
        &info,
        owner,
        type_infos,
        types,
        aggregates,
        constants,
        target,
        visiting_constants,
    )?;
    let layout = declared_type_info_layout(owner, &info, types, aggregates)?;
    demand_type_metadata(
        layout,
        types,
        aggregates,
        constants,
        target,
        Some(type_infos),
        execution_owner,
        nominal_arity,
        None,
        visiting_types,
        visiting_constants,
        visiting_infos,
        visiting_handle_constants,
    )?;
    if requires_layout {
        demand_type_metadata(
            source_type,
            types,
            aggregates,
            constants,
            target,
            Some(type_infos),
            execution_owner,
            nominal_arity,
            None,
            visiting_types,
            visiting_constants,
            visiting_infos,
            visiting_handle_constants,
        )?;
    }
    for child in info.data.referenced_type_infos() {
        demand_type_info_record(
            owner,
            child,
            type_infos,
            types,
            aggregates,
            constants,
            target,
            execution_owner,
            nominal_arity,
            visiting_infos,
            visiting_types,
            visiting_constants,
            visiting_handle_constants,
        )?;
    }
    for value in embedded_values {
        let mut handles = BTreeSet::new();
        collect_type_info_from_value(
            &value,
            constants,
            type_infos,
            execution_owner,
            visiting_handle_constants,
            &mut handles,
        )?;
        for (owner, handle) in handles {
            demand_type_info_record(
                owner,
                handle,
                type_infos,
                types,
                aggregates,
                constants,
                target,
                execution_owner,
                nominal_arity,
                visiting_infos,
                visiting_types,
                visiting_constants,
                visiting_handle_constants,
            )?;
            for child in info.data.referenced_type_infos() {
                demand_type_info_record(
                    owner,
                    child,
                    type_infos,
                    types,
                    aggregates,
                    constants,
                    target,
                    execution_owner,
                    nominal_arity,
                    visiting_infos,
                    visiting_types,
                    visiting_constants,
                    visiting_handle_constants,
                )?;
            }
        }
    }
    for constant in embedded_constants {
        demand_type_info_from_constant(
            constant,
            constants,
            type_infos,
            types,
            aggregates,
            target,
            execution_owner,
            nominal_arity,
            visiting_types,
            visiting_constants,
            visiting_infos,
            visiting_handle_constants,
        )?;
    }
    Ok(())
}

fn verify_owned_type_info_record(
    info: &jai_semantic_model::TypeInfo,
    owner: MetadataOwnerId,
    type_infos: &dyn TypeInfoByOwner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    constants: &ConstantInterner,
    target: &TargetSpec,
    visiting: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    if types.get(info.source.ty.type_id()).is_none() {
        return Err(type_info_err(
            Some(owner),
            Some(info.id),
            VerifyTypeInfoReason::SourceTypeMissing {
                source: info.source.ty.type_id(),
            },
        ));
    }
    let require = |id: TypeInfoId| -> Result<TypeId, VerifyError> {
        let store = type_infos.type_info_store(owner).ok_or_else(|| {
            type_info_err(
                Some(owner),
                Some(info.id),
                VerifyTypeInfoReason::OwnerMissing,
            )
        })?;
        store
            .get(id)
            .map(|info| info.source.ty.type_id())
            .ok_or_else(|| {
                type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::ChildMissing { child: id },
                )
            })
    };
    match &info.data {
        TypeInfoData::Pointer { pointee, .. }
        | TypeInfoData::Array {
            element_type: pointee,
            ..
        }
        | TypeInfoData::Variant {
            variant_of: pointee,
            ..
        } => {
            require(*pointee)?;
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
            for member in members.iter().chain(parameters).chain(specified_parameters) {
                require(member.ty)?;
            }
            if let Some(source) = polymorph_source_struct {
                require(*source)?;
            }
            for entry in constant_storage {
                let expected = require(entry.ty)?;
                match &entry.value {
                    jai_semantic_model::TypeInfoConstant::Type(named) => {
                        let named = require(*named)?;
                        let value = ConstantValue::Type(named);
                        verify_embedded_constant_tree(
                            &value,
                            expected,
                            owner,
                            info.id,
                            constants,
                            types,
                            aggregates,
                            target,
                            Some(type_infos),
                            visiting,
                        )
                    },
                    jai_semantic_model::TypeInfoConstant::Value(value) => {
                        verify_embedded_constant_tree(
                            value,
                            expected,
                            owner,
                            info.id,
                            constants,
                            types,
                            aggregates,
                            target,
                            Some(type_infos),
                            visiting,
                        )
                    },
                }
                .map_err(|error| error.with_context("Type_Info constant storage"))?;
            }
            let store = type_infos.type_info_store(owner).ok_or_else(|| {
                type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::OwnerMissing,
                )
            })?;
            verify_type_info_tagged_bindings(
                info.source.ty.type_id(),
                tagged_union_bindings,
                members,
                types,
                aggregates,
                constants,
                target,
                &*store,
                visiting,
            )?;
        },
        TypeInfoData::Enum {
            values,
            internal_type,
            ..
        } => {
            require(*internal_type)?;
            let Type::Aggregate {
                definition: aggregate_id,
                ..
            } = types.get(info.source.ty.type_id()).ok_or_else(|| {
                type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::SourceTypeMissing {
                        source: info.source.ty.type_id(),
                    },
                )
            })?
            else {
                return Err(type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::EnumSourceNotAggregate {
                        source: info.source.ty.type_id(),
                    },
                ));
            };
            let definition = aggregates
                .get_finalized(*aggregate_id)
                .filter(|definition| {
                    matches!(
                        definition.key.kind,
                        AggregateKind::Enum | AggregateKind::EnumFlags
                    )
                })
                .ok_or_else(|| {
                    type_shape(
                        info.source.ty.type_id(),
                        Some(*aggregate_id),
                        VerifyTypeShapeReason::AggregateNotPublished,
                    )
                })?;
            let enum_members = definition.enum_members().map_err(|_| {
                type_shape(
                    info.source.ty.type_id(),
                    Some(*aggregate_id),
                    VerifyTypeShapeReason::AggregateNotPublished,
                )
            })?;
            let underlying = definition.underlying.ok_or_else(|| {
                type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::EnumNoUnderlying {
                        source: info.source.ty.type_id(),
                        definition: *aggregate_id,
                    },
                )
            })?;
            if values.len() != enum_members.len() {
                return Err(type_info_err(
                    Some(owner),
                    Some(info.id),
                    VerifyTypeInfoReason::EnumValueCount {
                        expected: enum_members.len(),
                        actual: values.len(),
                    },
                ));
            }
            for value in values {
                verify_constant_leaf_value(
                    value,
                    underlying,
                    types,
                    aggregates,
                    target,
                    Some(type_infos),
                )
                .map_err(|failure| match failure {
                    VerifyConstantLeafFailure::Type(error) => error,
                    VerifyConstantLeafFailure::Reason { expected, reason } => type_info_err(
                        Some(owner),
                        Some(info.id),
                        VerifyTypeInfoReason::EmbeddedConstant { expected, reason },
                    ),
                })?;
            }
        },
        TypeInfoData::Procedure {
            argument_types,
            return_types,
            ..
        } => {
            for argument in argument_types {
                require(*argument)?;
            }
            for result in return_types {
                require(*result)?;
            }
        },
        TypeInfoData::None | TypeInfoData::Integer { .. } | TypeInfoData::Float { .. } => {},
    }
    Ok(())
}

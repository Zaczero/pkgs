//! Rewrites store-local Type_Info and constant ids into their published image ids.

use std::collections::BTreeMap;

use jai_semantic_model::{ConstId, ConstantValue, TypeInfoConstant, TypeInfoData, TypeInfoId};

pub(super) fn remap_constant(
    value: &ConstantValue,
    type_map: &BTreeMap<TypeInfoId, TypeInfoId>,
    constant_map: &BTreeMap<ConstId, ConstId>,
) -> ConstantValue {
    match value {
        ConstantValue::Storage { ty, storage } => ConstantValue::Storage {
            ty: *ty,
            storage: storage.map_sources(|ty| ty, |constant| constant_map[&constant]),
        },
        ConstantValue::TypeInfo { owner, id } => ConstantValue::TypeInfo {
            owner: *owner,
            id: type_map[id],
        },
        ConstantValue::Any { witness, payload } => ConstantValue::Any {
            witness: *witness,
            payload: constant_map[payload],
        },
        ConstantValue::Procedure {
            symbol,
            ty,
            callable,
        } => ConstantValue::Procedure {
            symbol: symbol.clone(),
            ty: *ty,
            callable: callable.clone(),
        },
        ConstantValue::ProcedureAddress {
            symbol,
            ty,
            callable,
            callable_signature,
        } => ConstantValue::ProcedureAddress {
            symbol: symbol.clone(),
            ty: *ty,
            callable: callable.clone(),
            callable_signature: *callable_signature,
        },
        ConstantValue::AbsolutePointer { ty, address } => ConstantValue::AbsolutePointer {
            ty: *ty,
            address: address.clone(),
        },
        ConstantValue::ArrayDescriptor {
            ty,
            data,
            count,
            capacity,
        } => ConstantValue::ArrayDescriptor {
            ty: *ty,
            data: constant_map[data],
            count: count.clone(),
            capacity: capacity.clone(),
        },
        ConstantValue::Aggregate { ty, fields } => ConstantValue::Aggregate {
            ty: *ty,
            fields: fields
                .iter()
                .map(|(name, child)| (name.clone(), constant_map[child]))
                .collect(),
        },
        ConstantValue::ArrayStorage {
            ty,
            fields,
            trailing_bytes,
        } => ConstantValue::ArrayStorage {
            ty: *ty,
            fields: fields
                .iter()
                .map(|(name, child)| (name.clone(), constant_map[child]))
                .collect(),
            trailing_bytes: trailing_bytes.clone(),
        },
        value => value.clone(),
    }
}

pub(super) fn remap_data(
    data: &TypeInfoData,
    map: &BTreeMap<TypeInfoId, TypeInfoId>,
    constant_map: &BTreeMap<ConstId, ConstId>,
) -> TypeInfoData {
    let map_id = |id: TypeInfoId| map[&id];
    match data {
        TypeInfoData::None => TypeInfoData::None,
        TypeInfoData::Integer { width, signed } => TypeInfoData::Integer {
            width: *width,
            signed: *signed,
        },
        TypeInfoData::Float { width } => TypeInfoData::Float { width: *width },
        TypeInfoData::Pointer { pointee, typed } => TypeInfoData::Pointer {
            pointee: map_id(*pointee),
            typed: *typed,
        },
        TypeInfoData::Array {
            element_type,
            count,
            array_kind,
        } => TypeInfoData::Array {
            element_type: map_id(*element_type),
            count: *count,
            array_kind: *array_kind,
        },
        TypeInfoData::Struct {
            members,
            parameters,
            specified_parameters,
            polymorph_source_struct,
            status_flags,
            nontextual_flags,
            textual_flags,
            alignment,
            constant_storage_size,
            constant_storage,
            tagged_union_bindings,
        } => TypeInfoData::Struct {
            members: members
                .iter()
                .map(|member| {
                    let mut member = member.clone();
                    member.ty = map_id(member.ty);
                    member
                })
                .collect(),
            parameters: parameters
                .iter()
                .map(|member| {
                    let mut member = member.clone();
                    member.ty = map_id(member.ty);
                    member
                })
                .collect(),
            specified_parameters: specified_parameters
                .iter()
                .map(|member| {
                    let mut member = member.clone();
                    member.ty = map_id(member.ty);
                    member
                })
                .collect(),
            polymorph_source_struct: polymorph_source_struct.map(map_id),
            status_flags: *status_flags,
            nontextual_flags: *nontextual_flags,
            textual_flags: *textual_flags,
            alignment: *alignment,
            constant_storage_size: *constant_storage_size,
            constant_storage: constant_storage
                .iter()
                .map(|entry| {
                    let mut entry = entry.clone();
                    entry.ty = map_id(entry.ty);
                    entry.value = match &entry.value {
                        TypeInfoConstant::Type(named) => TypeInfoConstant::Type(map_id(*named)),
                        TypeInfoConstant::Value(value) => {
                            TypeInfoConstant::Value(remap_constant(value, map, constant_map))
                        },
                    };
                    entry
                })
                .collect(),
            tagged_union_bindings: tagged_union_bindings
                .iter()
                .map(|(member_index, value)| (*member_index, constant_map[value]))
                .collect(),
        },
        TypeInfoData::Enum {
            names,
            values,
            internal_type,
            status_flags,
            enum_type_flags,
        } => TypeInfoData::Enum {
            names: names.clone(),
            values: values
                .iter()
                .map(|value| remap_constant(value, map, constant_map))
                .collect(),
            internal_type: map_id(*internal_type),
            status_flags: *status_flags,
            enum_type_flags: *enum_type_flags,
        },
        TypeInfoData::Procedure {
            argument_types,
            return_types,
            procedure_flags,
        } => TypeInfoData::Procedure {
            argument_types: argument_types.iter().copied().map(map_id).collect(),
            return_types: return_types.iter().copied().map(map_id).collect(),
            procedure_flags: *procedure_flags,
        },
        TypeInfoData::Variant {
            variant_of,
            variant_flags,
        } => TypeInfoData::Variant {
            variant_of: map_id(*variant_of),
            variant_flags: *variant_flags,
        },
    }
}

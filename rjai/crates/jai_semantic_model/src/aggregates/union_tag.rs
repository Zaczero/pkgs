use super::{AggregateDef, AggregateStore};
use crate::{ConstId, SemanticRecords, Type, TypeId};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnionTag {
    pub name: String,
    pub ty: TypeId,
    pub default: crate::UnionTagSpec,
    /// `:=` tags are resolved against the enclosing semantic scope after
    /// nested declarations have been published.
    pub inferred: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnionTagMemberBinding {
    Pending,
    Valid(ConstId),
    Invalid,
}

pub fn aggregate_types_are_same(
    types: &crate::TypeInterner,
    left: crate::TypeId,
    right: crate::TypeId,
) -> bool {
    match (types.get(left), types.get(right)) {
        (
            Some(crate::Type::Aggregate {
                definition: left, ..
            }),
            Some(crate::Type::Aggregate {
                definition: right, ..
            }),
        ) => left == right,
        _ => false,
    }
}

/// `Error` is not pending. Callers that still have an unfailed initializer apply that authority themselves.
pub fn union_tag_enum_values_pending(
    definition: &AggregateDef,
    constants: &crate::ConstantInterner,
) -> bool {
    if !definition.source_complete {
        return true;
    }
    match definition.enum_members() {
        Err(super::MemberProductUnavailable::Pending) => true,
        Err(super::MemberProductUnavailable::WrongKind) => false,
        Ok(members) => members
            .members()
            .iter()
            .any(|member| constants.get(member.payload.value).is_none()),
    }
}

pub fn union_tag_member_value_binding(
    constants: &crate::ConstantInterner,
    value: Option<crate::ConstId>,
    tag_enum_pending: bool,
) -> UnionTagMemberBinding {
    match value {
        Some(id) => match constants.get(id) {
            Some(crate::ConstantValue::Integer(_)) => UnionTagMemberBinding::Valid(id),
            None => UnionTagMemberBinding::Pending,
            Some(_) => UnionTagMemberBinding::Invalid,
        },
        None if tag_enum_pending => UnionTagMemberBinding::Pending,
        None => UnionTagMemberBinding::Invalid,
    }
}

pub fn bind_union_tag_member(
    types: &crate::TypeInterner,
    aggregates: &AggregateStore,
    constants: &crate::ConstantInterner,
    union_tag: &UnionTag,
    resolved_enum_type: crate::TypeId,
    member: &str,
    tag_enum_pending: bool,
) -> UnionTagMemberBinding {
    if !aggregate_types_are_same(types, resolved_enum_type, union_tag.ty) {
        return UnionTagMemberBinding::Invalid;
    }
    let Some(crate::Type::Aggregate { definition, .. }) = types.get(union_tag.ty) else {
        return if tag_enum_pending {
            UnionTagMemberBinding::Pending
        } else {
            UnionTagMemberBinding::Invalid
        };
    };
    let Some(definition) = aggregates.get(*definition) else {
        return if tag_enum_pending {
            UnionTagMemberBinding::Pending
        } else {
            UnionTagMemberBinding::Invalid
        };
    };
    if !matches!(
        definition.key.kind,
        super::AggregateKind::Enum | super::AggregateKind::EnumFlags
    ) {
        return UnionTagMemberBinding::Invalid;
    }
    let value = match definition.enum_member_value(member) {
        Ok(value) => value,
        Err(super::MemberProductUnavailable::Pending) => {
            return UnionTagMemberBinding::Pending;
        },
        Err(super::MemberProductUnavailable::WrongKind) => {
            return UnionTagMemberBinding::Invalid;
        },
    };
    union_tag_member_value_binding(constants, value, tag_enum_pending)
}

pub fn aggregate_types_are_same_with_records(
    records: &SemanticRecords<'_>,
    left: TypeId,
    right: TypeId,
) -> bool {
    match (records.type_record(left), records.type_record(right)) {
        (Some(left), Some(right)) => matches!(
            (left.as_ref(), right.as_ref()),
            (
                Type::Aggregate {
                    definition: left, ..
                },
                Type::Aggregate {
                    definition: right, ..
                },
            ) if left == right
        ),
        _ => false,
    }
}

pub fn union_tag_enum_values_pending_with_records(
    definition: &AggregateDef,
    records: &SemanticRecords<'_>,
) -> bool {
    if !definition.source_complete {
        return true;
    }
    match definition.enum_members() {
        Err(super::MemberProductUnavailable::Pending) => true,
        Err(super::MemberProductUnavailable::WrongKind) => false,
        Ok(members) => members.members().iter().any(|member| {
            records
                .constant_record(member.payload.value)
                .as_deref()
                .is_none()
        }),
    }
}

pub fn union_tag_member_value_binding_with_records(
    records: &SemanticRecords<'_>,
    value: Option<ConstId>,
    tag_enum_pending: bool,
) -> UnionTagMemberBinding {
    match value {
        Some(id) => match records.constant_record(id).as_deref() {
            Some(crate::ConstantValue::Integer(_)) => UnionTagMemberBinding::Valid(id),
            None => UnionTagMemberBinding::Pending,
            Some(_) => UnionTagMemberBinding::Invalid,
        },
        None if tag_enum_pending => UnionTagMemberBinding::Pending,
        None => UnionTagMemberBinding::Invalid,
    }
}

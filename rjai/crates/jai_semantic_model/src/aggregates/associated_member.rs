use std::sync::Arc;

use crate::{
    AggregateArgument, AggregateDeclaration, AggregateDef, AggregateMemberRecord, ConstId,
    ConstantValue, GenericParameterId, Type, TypeId,
};

/// Semantic result of resolving an aggregate parameter or associated member as a type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AssociatedTypeMemberLookup {
    /// The member is a type value or a nested aggregate declaration.
    KnownType(TypeId),
    /// The owner has not produced enough information to decide the member's type.
    Unresolved {
        generic: Option<GenericParameterId>,
        cause: AssociatedTypeMemberUnresolvedCause,
    },
    /// The member is known, but its value is not a type.
    NotType(AssociatedTypeMemberNotTypeCause),
}

/// Why an associated member has not resolved to a type yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AssociatedTypeMemberUnresolvedCause {
    AssociatedValue { ty: TypeId },
    OwnedConstant { ty: Option<TypeId> },
    DeclarationPending { name: String },
    ParameterValue { name: String },
    MissingParameterValue { name: String },
}

/// Why a requested aggregate member is not a type value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AssociatedTypeMemberNotTypeCause {
    MissingMember { name: String },
    AmbiguousMemberName { name: String },
    AggregateParameter { name: String },
    AssociatedConstant { ty: TypeId },
}

/// Resolve an aggregate parameter or associated declaration using its owner's
/// type and constant records.
pub fn lookup_associated_type_member(
    aggregate: &AggregateDef,
    template: &AggregateDef,
    arguments: &[AggregateArgument],
    member: &str,
    type_record: impl Fn(TypeId) -> Option<Arc<Type>>,
    constant_record: impl Fn(ConstId) -> Option<Arc<ConstantValue>>,
) -> AssociatedTypeMemberLookup {
    if let Some((index, parameter)) = template
        .authored_parameters()
        .iter()
        .enumerate()
        .find(|(_, parameter)| parameter.name == member)
    {
        return match arguments.get(index) {
            Some(AggregateArgument::Value(value)) => match value.representation() {
                crate::SubstitutionRepresentation::Type(ty) => {
                    AssociatedTypeMemberLookup::KnownType(ty)
                },
                _ => AssociatedTypeMemberLookup::NotType(
                    AssociatedTypeMemberNotTypeCause::AggregateParameter {
                        name: parameter.name.clone(),
                    },
                ),
            },
            Some(AggregateArgument::Type(type_id))
            | Some(AggregateArgument::Constant(ConstantValue::Type(type_id))) => {
                AssociatedTypeMemberLookup::KnownType(*type_id)
            },
            Some(AggregateArgument::Unfilled { identity, .. }) => {
                AssociatedTypeMemberLookup::Unresolved {
                    generic: Some(*identity),
                    cause: AssociatedTypeMemberUnresolvedCause::ParameterValue {
                        name: parameter.name.clone(),
                    },
                }
            },
            Some(AggregateArgument::Constant(ConstantValue::Error)) => {
                AssociatedTypeMemberLookup::Unresolved {
                    generic: parameter.identity,
                    cause: AssociatedTypeMemberUnresolvedCause::ParameterValue {
                        name: parameter.name.clone(),
                    },
                }
            },
            Some(AggregateArgument::TypePack(_) | AggregateArgument::Constant(_)) => {
                AssociatedTypeMemberLookup::NotType(
                    AssociatedTypeMemberNotTypeCause::AggregateParameter {
                        name: parameter.name.clone(),
                    },
                )
            },
            None => AssociatedTypeMemberLookup::Unresolved {
                generic: parameter.identity,
                cause: AssociatedTypeMemberUnresolvedCause::MissingParameterValue {
                    name: parameter.name.clone(),
                },
            },
        };
    }

    lookup_associated_declaration(aggregate, template, member, type_record, constant_record)
}

pub fn lookup_associated_declaration_record(
    declaration: &AggregateMemberRecord<AggregateDeclaration>,
    template: &AggregateDef,
    type_record: impl Fn(TypeId) -> Option<Arc<Type>>,
    constant_record: impl Fn(ConstId) -> Option<Arc<ConstantValue>>,
) -> AssociatedTypeMemberLookup {
    let Some(declared_type) = declaration.payload.ty.final_type() else {
        return AssociatedTypeMemberLookup::Unresolved {
            generic: None,
            cause: AssociatedTypeMemberUnresolvedCause::OwnedConstant { ty: None },
        };
    };
    let constant = match declaration.payload.value {
        crate::AggregateDeclarationValue::NonConstant => {
            return AssociatedTypeMemberLookup::KnownType(declared_type);
        },
        crate::AggregateDeclarationValue::Constant(constant) => constant,
        crate::AggregateDeclarationValue::AwaitingOwner => {
            return AssociatedTypeMemberLookup::Unresolved {
                generic: None,
                cause: AssociatedTypeMemberUnresolvedCause::OwnedConstant { ty: None },
            };
        },
        crate::AggregateDeclarationValue::OwnedConstant => {
            return unresolved_owned_constant(declared_type, template, &type_record);
        },
    };
    let Some(value) = constant_record(constant) else {
        return unresolved_associated_value(declared_type, template, &type_record);
    };
    match value.as_ref() {
        ConstantValue::Type(_) => AssociatedTypeMemberLookup::KnownType(declared_type),
        ConstantValue::Error => unresolved_associated_value(declared_type, template, &type_record),
        _ => match generic_type_binder(declared_type, template, &type_record) {
            Some(generic) => AssociatedTypeMemberLookup::Unresolved {
                generic: Some(generic),
                cause: AssociatedTypeMemberUnresolvedCause::AssociatedValue { ty: declared_type },
            },
            None => AssociatedTypeMemberLookup::NotType(
                AssociatedTypeMemberNotTypeCause::AssociatedConstant { ty: declared_type },
            ),
        },
    }
}

pub(crate) fn lookup_associated_declaration(
    aggregate: &AggregateDef,
    template: &AggregateDef,
    member: &str,
    type_record: impl Fn(TypeId) -> Option<Arc<Type>>,
    constant_record: impl Fn(ConstId) -> Option<Arc<ConstantValue>>,
) -> AssociatedTypeMemberLookup {
    match aggregate.associated_declaration_record_named(member) {
        Ok(Some(declaration)) => lookup_associated_declaration_record(
            declaration,
            template,
            type_record,
            constant_record,
        ),
        Ok(None) => {
            AssociatedTypeMemberLookup::NotType(AssociatedTypeMemberNotTypeCause::MissingMember {
                name: member.to_owned(),
            })
        },
        Err(crate::AssociatedDeclarationLookupError::Product(
            crate::MemberProductUnavailable::Pending,
        )) => AssociatedTypeMemberLookup::Unresolved {
            generic: None,
            cause: AssociatedTypeMemberUnresolvedCause::DeclarationPending {
                name: member.to_owned(),
            },
        },
        Err(crate::AssociatedDeclarationLookupError::Product(
            crate::MemberProductUnavailable::WrongKind,
        )) => {
            AssociatedTypeMemberLookup::NotType(AssociatedTypeMemberNotTypeCause::MissingMember {
                name: member.to_owned(),
            })
        },
        Err(crate::AssociatedDeclarationLookupError::AmbiguousName) => {
            AssociatedTypeMemberLookup::NotType(
                AssociatedTypeMemberNotTypeCause::AmbiguousMemberName {
                    name: member.to_owned(),
                },
            )
        },
    }
}

fn unresolved_associated_value(
    ty: TypeId,
    template: &AggregateDef,
    type_record: &impl Fn(TypeId) -> Option<Arc<Type>>,
) -> AssociatedTypeMemberLookup {
    let generic = generic_type_binder(ty, template, type_record);
    AssociatedTypeMemberLookup::Unresolved {
        generic,
        cause: AssociatedTypeMemberUnresolvedCause::AssociatedValue { ty },
    }
}

fn unresolved_owned_constant(
    ty: TypeId,
    template: &AggregateDef,
    type_record: &impl Fn(TypeId) -> Option<Arc<Type>>,
) -> AssociatedTypeMemberLookup {
    AssociatedTypeMemberLookup::Unresolved {
        generic: generic_type_binder(ty, template, type_record),
        cause: AssociatedTypeMemberUnresolvedCause::OwnedConstant { ty: Some(ty) },
    }
}

fn generic_type_binder(
    ty: TypeId,
    template: &AggregateDef,
    type_record: &impl Fn(TypeId) -> Option<Arc<Type>>,
) -> Option<GenericParameterId> {
    match type_record(ty).as_deref() {
        Some(Type::Parameter { identity, .. })
            if template.parameters.iter().any(|parameter| {
                parameter.identity == Some(*identity)
                    && parameter.ty.is_some_and(|parameter_type| {
                        matches!(
                            type_record(parameter_type).as_deref(),
                            Some(Type::Primitive(crate::PrimitiveType::Type))
                        )
                    })
            }) =>
        {
            Some(*identity)
        },
        _ => None,
    }
}

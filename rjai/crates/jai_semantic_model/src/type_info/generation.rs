//! Generation of reflection records from semantic types for one target.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::record::FlagSchema;
use super::{
    TypeInfo, TypeInfoArrayKind, TypeInfoAssociatedDeclarationValue, TypeInfoConstant,
    TypeInfoConstantStorageEntry, TypeInfoData, TypeInfoError, TypeInfoId, TypeInfoKind,
    TypeInfoMember, TypeInfoStore,
};
use crate::{
    AggregateArgument, AggregateDef, AggregateId, AggregateKind, CallingConvention, ConstId,
    ConstantOrigin, ConstantValue, Layout, LayoutFieldRole, LayoutStore, PrimitiveType,
    ProcedureParameter, SemanticConstruction, SemanticInputError, TargetSpec, Type, TypeId,
};

// Stop before the configured floor with room for the diagnostic and unwind.
const TYPE_INFO_STACK_RESERVE: usize = 64 * 1024;

// Only a detached builder with private pins may validate the union before
// reporting errors in record order. Borrowed constructions expose even failed reads.
enum ReflectionScope<'a, 'b> {
    Borrowed(&'a mut SemanticConstruction<'b>),
    PrivateBuilder(&'b mut crate::SemanticStoresBuilder),
}

struct SemanticTypeInfoClosure {
    infos: BTreeSet<TypeInfoId>,
    input_types: BTreeSet<TypeId>,
    input_constants: BTreeSet<ConstId>,
    types: BTreeSet<TypeId>,
    constants: BTreeSet<ConstId>,
}

fn collect_constant_value_facts(
    value: &ConstantValue,
    pending_infos: &mut Vec<TypeInfoId>,
    pending_constants: &mut Vec<ConstId>,
    types: &mut BTreeSet<TypeId>,
) {
    match value {
        ConstantValue::Type(ty) => {
            types.insert(*ty);
        },
        ConstantValue::TypeInfo { id, .. } if id.interned_index().is_some() => {
            pending_infos.push(*id);
        },
        ConstantValue::Any { witness, .. }
        | ConstantValue::AbsolutePointer { ty: witness, .. }
        | ConstantValue::Procedure { ty: witness, .. }
        | ConstantValue::ProcedureAddress { ty: witness, .. }
        | ConstantValue::ArrayDescriptor { ty: witness, .. }
        | ConstantValue::ArrayStorage { ty: witness, .. }
        | ConstantValue::Aggregate { ty: witness, .. } => {
            types.insert(*witness);
        },
        _ => {},
    }
    pending_constants.extend(value.child_constants());
}

// A nested descriptor can be requested on its own. Never certify it with
// the enclosing graph's siblings or parent aggregate.
fn independent_receipt(
    store: &TypeInfoStore,
    construction: &SemanticConstruction<'_>,
    current: TypeInfoId,
) -> Result<crate::SemanticTypeReceipt, TypeInfoError> {
    let source = store
        .get(current)
        .ok_or(TypeInfoError::MissingRecord(current))?
        .source;
    let root_type = construction
        .records()
        .resolve_type_reference(source.ty)
        .ok_or(TypeInfoError::MissingType(source.ty.type_id()))?;
    let closure = semantic_type_info_closure(store, construction, current)?;
    construction
        .reflection_type_receipt(
            root_type,
            closure.types,
            closure.constants,
            closure.input_types,
            closure.input_constants,
        )
        .map_err(TypeInfoError::InvalidatedInputs)
}

fn semantic_type_info_closure(
    store: &TypeInfoStore,
    construction: &SemanticConstruction<'_>,
    root: TypeInfoId,
) -> Result<SemanticTypeInfoClosure, TypeInfoError> {
    let mut pending_infos = vec![root];
    let mut pending_constants = Vec::new();
    let mut seen_infos = BTreeSet::new();
    let mut seen_constants = BTreeSet::new();
    let mut types = BTreeSet::new();
    let mut input_types = BTreeSet::new();
    let mut input_constants = BTreeSet::new();
    while !pending_infos.is_empty() || !pending_constants.is_empty() {
        while let Some(id) = pending_infos.pop() {
            if id.interned_index().is_none() {
                continue;
            }
            if !seen_infos.insert(id) {
                continue;
            }
            let info = store.get(id).ok_or(TypeInfoError::MissingRecord(id))?;
            let ty = construction
                .records()
                .resolve_type_reference(info.source.ty)
                .ok_or(TypeInfoError::MissingType(info.source.ty.type_id()))?;
            types.insert(ty);
            // The descriptor graph describes arguments/results, but these
            // declaration inputs are still part of the retained Type value.
            match construction.type_record(ty).as_deref() {
                Some(Type::Aggregate { arguments, .. }) => {
                    // Open packs and inferred type bindings need not have
                    // descriptor edges. Retain Type values, not nominal contents.
                    for argument in arguments {
                        if let AggregateArgument::TypePack(elements) = argument {
                            input_types.extend(elements.iter().copied());
                        } else if let Some(ty) = argument.denoted_type() {
                            input_types.insert(ty);
                        }
                    }
                },
                Some(Type::DependentMember(member)) => {
                    if let crate::DependentTypeMemberBase::Application(application) = member.base()
                    {
                        input_types.insert(*application);
                    }
                },
                Some(Type::Procedure {
                    generic_parameters, ..
                }) => {
                    for binder in generic_parameters {
                        binder.visit_value_inputs(|input| match input {
                            crate::ConstantReference::Type(ty) => {
                                input_types.insert(ty);
                            },
                            crate::ConstantReference::Constant(value) => {
                                input_constants.insert(value);
                            },
                        });
                    }
                },
                _ => {},
            }
            // These are semantic metadata edges, even when the reflection
            // descriptor omits them (for example a field initializer).
            if info.has_concrete_layout()
                && !info.is_polymorph_source()
                && let Some(Type::Aggregate { definition, .. }) =
                    construction.type_record(ty).as_deref()
                && let Some(definition) = construction.aggregate_record(*definition)
            {
                // The value closure also retains the arguments carried by the
                // aggregate type, which are distinct from binder defaults.
                input_types.insert(ty);
                definition.visit_metadata_inputs(|input| match input {
                    crate::ConstantReference::Type(ty) => {
                        input_types.insert(ty);
                    },
                    crate::ConstantReference::Constant(id) => {
                        input_constants.insert(id);
                    },
                });
            }
            pending_infos.extend(info.data.referenced_type_infos());
            match &info.data {
                TypeInfoData::Struct {
                    constant_storage,
                    tagged_union_bindings,
                    ..
                } => {
                    pending_constants
                        .extend(tagged_union_bindings.iter().map(|(_, constant)| *constant));
                    for entry in constant_storage {
                        // Type slots are already edges of referenced_type_infos().
                        if let TypeInfoConstant::Value(value) = &entry.value {
                            collect_constant_value_facts(
                                value,
                                &mut pending_infos,
                                &mut pending_constants,
                                &mut types,
                            );
                        }
                    }
                },
                TypeInfoData::Enum { values, .. } => {
                    for value in values {
                        collect_constant_value_facts(
                            value,
                            &mut pending_infos,
                            &mut pending_constants,
                            &mut types,
                        );
                    }
                },
                _ => {},
            }
        }
        while let Some(id) = pending_constants.pop() {
            if !seen_constants.insert(id) {
                continue;
            }
            let Some(value) = construction.constant_record(id) else {
                seen_constants.remove(&id);
                continue;
            };
            collect_constant_value_facts(
                &value,
                &mut pending_infos,
                &mut pending_constants,
                &mut types,
            );
        }
    }
    Ok(SemanticTypeInfoClosure {
        infos: seen_infos,
        input_types,
        input_constants,
        types,
        constants: seen_constants,
    })
}

/// A forwarded slot borrows its original application by identity. Large
/// values are only copied if a nested application actually needs them.
#[derive(Clone, Copy)]
enum AppliedArgument {
    Type(TypeId),
    Value { source: TypeId, index: usize },
}

impl AppliedArgument {
    fn ty(&self) -> Option<TypeId> {
        match self {
            Self::Type(ty) => Some(*ty),
            Self::Value { .. } => None,
        }
    }

    fn forwarded(
        self,
        generation: &Generation<'_, '_>,
    ) -> Result<AggregateArgument, TypeInfoError> {
        let (source, index) = match self {
            Self::Type(ty) => return Ok(AggregateArgument::Type(ty)),
            Self::Value { source, index } => (source, index),
        };
        let record;
        let arguments = if let Some((_, arguments)) = generation.applications.instances.get(&source)
        {
            arguments
        } else {
            record = generation
                .construction
                .type_record(source)
                .ok_or(TypeInfoError::MissingType(source))?;
            let Type::Aggregate { arguments, .. } = record.as_ref() else {
                return Err(TypeInfoError::MissingType(source));
            };
            arguments
        };
        Ok(arguments[index].clone())
    }
}

/// Concrete nominals retain their original declaration and final arguments.
/// Formals with argument-dependent types carry the fully specialized
/// type selected by the checker, keyed by instance and declaration ordinal.
#[derive(Default)]
pub struct TypeInfoApplications {
    pub instances: jai_base::HashMap<TypeId, (AggregateId, Vec<AggregateArgument>)>,
    pub parameter_types: BTreeMap<(TypeId, usize), TypeId>,
    pub declarations: super::TypeInfoGenerationInputs,
}

impl TypeInfoApplications {
    /// Select a compiler-owned declaration of a concrete nominal. Its member
    /// identity already identifies the specialization. Constants must carry
    /// their concrete storage type; no literal origin is inferred here.
    pub fn select_declaration(
        &mut self,
        stores: &crate::SemanticStoresBuilder,
        member: crate::AggregateMemberId,
        value: TypeInfoAssociatedDeclarationValue,
    ) -> Result<(), TypeInfoError> {
        let (ty, operand) = value.operands();
        let (referred, constant) = match operand {
            Some(crate::ConstantReference::Type(ty)) => (Some(ty), None),
            Some(crate::ConstantReference::Constant(id)) => (None, Some(id)),
            None => (None, None),
        };
        let receipt = stores
            .records()
            .selected_values(std::iter::once(ty).chain(referred), constant)
            .map_err(TypeInfoError::InvalidatedInputs)?;
        self.declarations.merge_declaration(
            super::TypeInfoAssociatedDeclarationKey::token(member, None, None),
            super::SelectedTypeInfoDeclaration {
                value,
                constant_origin: None,
                producer_receipt: None,
                producer_data: None,
                receipt,
            },
        )
    }
}

// The bridge identifies late-bound compiler-owned declarations by member,
// never by lexical token site or instance. Final members never consult inputs.
fn application_key(
    member: &crate::AggregateMemberRecord<crate::AggregateDeclaration>,
) -> Option<super::TypeInfoAssociatedDeclarationKey> {
    (matches!(
        member.source,
        crate::AggregateMemberSourceSite::CompilerOwned { .. }
    ) && member.payload.ty == crate::AggregateDeclarationType::Owned
        && member.payload.value == crate::AggregateDeclarationValue::NonConstant)
        .then(|| super::TypeInfoAssociatedDeclarationKey::token(member.identity, None, None))
}

fn missing_application_input(
    member: &crate::AggregateMemberRecord<crate::AggregateDeclaration>,
) -> TypeInfoError {
    TypeInfoError::UnsupportedType(format!(
        "associated declaration `{}` has no selected input",
        member.name
    ))
}

/// The inputs one `type_info` request reads. Every record it generates shares
/// one layout cache, so each type's layout is computed once per request.
struct Generation<'a, 'owner> {
    construction: &'a mut SemanticConstruction<'owner>,
    target: &'a TargetSpec,
    layouts: LayoutStore,
    applications: &'a TypeInfoApplications,
    selected_inputs: &'a super::TypeInfoGenerationInputs,
    used_inputs: BTreeMap<TypeInfoId, super::TypeInfoGenerationInputs>,
    active_records: Vec<(TypeInfoId, TypeId)>,
    active_generic_parameters: Vec<crate::GenericParameterId>,
    bindings: BTreeMap<crate::GenericParameterId, AppliedArgument>,
}

impl Generation<'_, '_> {
    fn layout(&mut self, type_id: TypeId) -> Result<&Layout, TypeInfoError> {
        // Generation owns a fresh store, one target and one construction's
        // pinned reads. Interning helpers only appends new type identities.
        let id = self.layouts.layout_in_observation(
            &crate::TypeGraph::Construction(self.construction),
            type_id,
            self.target,
        )?;
        self.layouts
            .get(id)
            .ok_or(TypeInfoError::MissingType(type_id))
    }
}

// Layout computation returns its scratch before recursive metadata generation.
#[inline(never)]
fn type_layout(
    generation: &mut Generation<'_, '_>,
    type_id: TypeId,
) -> Result<Layout, TypeInfoError> {
    generation.layout(type_id).cloned()
}

impl Generation<'_, '_> {
    // Suppressed aggregates and incomplete declarations both stop before
    // publishing member, tag, specialization or constant storage edges.
    // Concrete storage still determines the initialization flags.
    fn memberless_struct(
        &mut self,
        definition: &AggregateDef,
        name: Option<String>,
        alignment: i32,
        all_members_uninitialized: bool,
    ) -> Result<Description, TypeInfoError> {
        Ok(Description {
            kind: TypeInfoKind::Struct,
            name,
            notes: if definition.type_info_policy.none {
                Vec::new()
            } else {
                definition.notes.clone()
            },
            data: TypeInfoData::Struct {
                members: Vec::new(),
                parameters: Vec::new(),
                specified_parameters: Vec::new(),
                polymorph_source_struct: None,
                status_flags: self.flags(FlagSchema::StructStatus, &[
                    (!definition.source_complete, "INCOMPLETE"),
                    (definition.lexically_local, "LOCAL"),
                ])?,
                nontextual_flags: self.flags(FlagSchema::StructNontextual, &[
                    (alignment < 0, "NOT_INSTANTIABLE"),
                    (all_members_uninitialized, "ALL_MEMBERS_UNINITIALIZED"),
                ])?,
                textual_flags: self.aggregate_textual_flags(definition)?,
                alignment,
                constant_storage_size: 0,
                constant_storage: Vec::new(),
                tagged_union_bindings: Vec::new(),
            },
        })
    }

    // Substituting the last argument in a source expression does not select
    // an instance. Only the checker can issue a nominal with storage fields.
    fn constructor_shape(
        &self,
        definition: AggregateId,
    ) -> Option<super::TypeInfoConstructorShape> {
        self.construction
            .unapplied_aggregate_record(definition)
            .and_then(|record| record.type_info_constructor_shape())
    }

    /// Source fields retain declaration-relative extent expressions even
    /// when a partial application has substituted their element types.
    fn enter_source_parameters(&mut self, definition: &AggregateDef) {
        self.active_generic_parameters.extend(
            definition
                .parameters
                .iter()
                .filter_map(|parameter| parameter.identity),
        );
    }

    // Type_InfoStore caches by semantic TypeId, so partially bound composites
    // must be canonicalized before their descriptors enter that cache.
    fn application_type(&mut self, type_id: TypeId, depth: usize) -> Result<TypeId, TypeInfoError> {
        if self.bindings.is_empty() {
            return Ok(type_id);
        }
        if depth > crate::MAX_TYPE_NESTING {
            return Err(TypeInfoError::UnsupportedType(
                "partial Type_Info type substitution exceeds the nesting limit".into(),
            ));
        }
        let ty = self
            .construction
            .type_record(type_id)
            .ok_or(TypeInfoError::MissingType(type_id))?;
        // A recursive application can permute its own formals. Actuals
        // already belong to the caller; never chase them through this frame.
        if let Type::Parameter { identity, .. } = ty.as_ref() {
            return Ok(self
                .bindings
                .get(identity)
                .and_then(AppliedArgument::ty)
                .unwrap_or(type_id));
        }
        if let Type::DependentMember(member) = ty.as_ref() {
            return self.application_dependent_member(type_id, member, depth + 1);
        }
        let substituted = match ty.as_ref().clone() {
            Type::Pointer { pointee, typed } => Type::Pointer {
                pointee: self.application_type(pointee, depth + 1)?,
                typed,
            },
            Type::FixedArray { element, length } => Type::FixedArray {
                element: self.application_type(element, depth + 1)?,
                length,
            },
            Type::FixedArraySymbolic {
                element,
                length,
                generic,
                extent,
            } => Type::FixedArraySymbolic {
                element: self.application_type(element, depth + 1)?,
                length,
                generic,
                extent,
            },
            Type::ArrayView { element } => Type::ArrayView {
                element: self.application_type(element, depth + 1)?,
            },
            Type::ResizableArray { element } => Type::ResizableArray {
                element: self.application_type(element, depth + 1)?,
            },
            Type::Procedure {
                mut parameters,
                mut returns,
                return_names,
                directives,
                must_returns,
                mut generic_parameters,
                calling_convention,
                context,
                variadic_parameter,
                specialization_key,
            } => {
                for parameter in &mut parameters {
                    parameter.ty = self.application_type(parameter.ty, depth + 1)?;
                }
                for return_type in &mut returns {
                    *return_type = self.application_type(*return_type, depth + 1)?;
                }
                for parameter in &mut generic_parameters {
                    if let Some(ty) = parameter.ty {
                        parameter.ty = Some(self.application_type(ty, depth + 1)?);
                    }
                }
                Type::Procedure {
                    parameters,
                    returns,
                    return_names,
                    directives,
                    must_returns,
                    generic_parameters,
                    calling_convention,
                    context,
                    variadic_parameter,
                    specialization_key,
                }
            },
            Type::Aggregate {
                definition,
                mut arguments,
            } => {
                for argument in &mut arguments {
                    if let AggregateArgument::TypePack(elements) = argument {
                        for element in elements.iter_mut() {
                            *element = self.application_type(*element, depth + 1)?;
                        }
                        continue;
                    }
                    // The source bridge represents forwarded value formals as
                    // Parameter types too. Only a direct slot can change kind.
                    let binding = match argument {
                        AggregateArgument::Type(ty) => {
                            match self.construction.type_record(*ty).as_deref() {
                                Some(Type::Parameter { identity, .. }) => {
                                    self.bindings.get(identity)
                                },
                                _ => None,
                            }
                        },
                        AggregateArgument::Unfilled { identity, .. } => self.bindings.get(identity),
                        _ => None,
                    };
                    if let Some(binding) = binding {
                        *argument = binding.forwarded(self)?;
                    } else if let AggregateArgument::Type(ty)
                    | AggregateArgument::Constant(ConstantValue::Type(ty)) = argument
                    {
                        *ty = self.application_type(*ty, depth + 1)?;
                    }
                }
                Type::Aggregate {
                    definition,
                    arguments,
                }
            },
            Type::Distinct {
                name,
                nominal_identity,
                underlying,
                variant_flags,
            } => Type::Distinct {
                name,
                nominal_identity,
                underlying: self.application_type(underlying, depth + 1)?,
                variant_flags,
            },
            _ => return Ok(type_id),
        };
        if &substituted == ty.as_ref() {
            Ok(type_id)
        } else {
            Ok(self.construction.intern_type(substituted))
        }
    }

    fn application_dependent_member(
        &mut self,
        original: TypeId,
        member: &crate::DependentTypeMember,
        depth: usize,
    ) -> Result<TypeId, TypeInfoError> {
        let base = match member.base() {
            crate::DependentTypeMemberBase::Generic(identity) => {
                let Some(base) = self.bindings.get(identity).and_then(AppliedArgument::ty) else {
                    return Ok(original);
                };
                base
            },
            crate::DependentTypeMemberBase::Application(application) => {
                let base = self.application_type(*application, depth + 1)?;
                if base == *application {
                    return Ok(original);
                }
                base
            },
        };
        let names = member.members().map(str::to_owned).collect::<Vec<_>>();
        let mut current = base;
        for (index, name) in names.iter().enumerate() {
            let mut aggregate_type = current;
            loop {
                match self.construction.type_record(aggregate_type).as_deref() {
                    Some(Type::Pointer { pointee, .. })
                    | Some(Type::Distinct {
                        underlying: pointee,
                        ..
                    }) => aggregate_type = *pointee,
                    Some(Type::Aggregate { .. }) => break,
                    _ => {
                        let residual = crate::DependentTypeMember::for_application(
                            current,
                            member.base_name(),
                            names[index..].to_vec(),
                        )
                        .expect("dependent member retains its nonempty path");
                        return Ok(self
                            .construction
                            .intern_type(Type::DependentMember(residual)));
                    },
                }
            }
            let Some(Type::Aggregate {
                definition,
                arguments,
            }) = self
                .construction
                .type_record(aggregate_type)
                .as_deref()
                .map(|ty| (*ty).clone())
            else {
                return Err(TypeInfoError::MissingType(aggregate_type));
            };
            let Some(aggregate) = self.construction.finalized_aggregate_record(definition) else {
                return Err(TypeInfoError::MissingAggregate(format!(
                    "definition {}",
                    definition.0
                )));
            };
            let template_id = self
                .construction
                .aggregate_template(definition)
                .unwrap_or(definition);
            let Some(template) = self.construction.finalized_aggregate_record(template_id) else {
                return Err(TypeInfoError::MissingAggregate(format!(
                    "template {}",
                    template_id.0
                )));
            };
            match crate::aggregates::lookup_associated_type_member(
                &aggregate,
                &template,
                &arguments,
                name,
                |type_id| self.construction.type_record(type_id),
                |constant| self.construction.constant_record(constant),
            ) {
                crate::AssociatedTypeMemberLookup::KnownType(type_id) => {
                    current = self.application_type(type_id, depth + 1)?;
                },
                crate::AssociatedTypeMemberLookup::Unresolved {
                    generic: Some(_), ..
                } => {
                    let residual = crate::DependentTypeMember::for_application(
                        aggregate_type,
                        member.base_name(),
                        names[index..].to_vec(),
                    )
                    .expect("dependent member retains its nonempty path");
                    return Ok(self
                        .construction
                        .intern_type(Type::DependentMember(residual)));
                },
                crate::AssociatedTypeMemberLookup::Unresolved { .. }
                | crate::AssociatedTypeMemberLookup::NotType(_) => {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "dependent member `{}` does not resolve for its partial application",
                        member.spelling()
                    )));
                },
            }
        }
        Ok(current)
    }

    fn retain_associated_declaration(
        &mut self,
        key: super::TypeInfoAssociatedDeclarationKey,
        selected: &super::SelectedTypeInfoDeclaration,
    ) -> Result<(), TypeInfoError> {
        self.construction
            .authenticates(&selected.receipt)
            .map_err(TypeInfoError::InvalidatedInputs)?;
        if let (Some(producer), Some(data)) = (&selected.producer_receipt, &selected.producer_data)
        {
            data.records()
                .authenticates(producer)
                .map_err(TypeInfoError::InvalidatedInputs)?;
        }
        let (record, _) = self.active_records.last().copied().ok_or_else(|| {
            TypeInfoError::UnsupportedType(
                "associated declaration was read outside a Type_Info record".into(),
            )
        })?;
        self.used_inputs
            .entry(record)
            .or_default()
            .merge_declaration(key, selected.clone())
    }

    fn selected_associated_type(
        &mut self,
        aggregate: &AggregateDef,
        member: &crate::AggregateMemberRecord<crate::AggregateDeclaration>,
        instance: Option<crate::AggregateInstanceKey>,
    ) -> Result<Option<TypeId>, TypeInfoError> {
        let crate::AggregateMemberSourceSite::Source(source) = &member.source else {
            return Ok(None);
        };
        let Some((selected, key)) = self
            .selected_inputs
            .selected_type_for(&aggregate.key, member.identity, source.clone(), instance)
            .map_err(|_| {
                TypeInfoError::UnsupportedType(format!(
                    "associated type `{}` has multiple selected providers",
                    member.name
                ))
            })?
        else {
            if matches!(
                member.payload.value,
                crate::AggregateDeclarationValue::OwnedConstant
            ) {
                let (_, aggregate_type) = self.active_records.last().copied().ok_or_else(|| {
                    TypeInfoError::UnsupportedType(
                        "associated type was read outside a Type_Info record".into(),
                    )
                })?;
                return Err(TypeInfoError::MissingSelectedAssociatedDeclaration(
                    Box::new(crate::MissingTypeInfoAssociatedDeclaration {
                        aggregate_type,
                        aggregate: aggregate.id,
                        member: member.identity,
                        demand: super::TypeInfoAssociatedDeclarationDemand::Value,
                        source: source.clone(),
                        instance,
                    }),
                ));
            }
            return Ok(None);
        };
        self.construction
            .authenticates(&selected.receipt)
            .map_err(TypeInfoError::InvalidatedInputs)?;
        if let (Some(producer), Some(data)) = (&selected.producer_receipt, &selected.producer_data)
        {
            data.records()
                .authenticates(producer)
                .map_err(TypeInfoError::InvalidatedInputs)?;
        }
        let (record, _) = self.active_records.last().copied().ok_or_else(|| {
            TypeInfoError::UnsupportedType(
                "associated type was read outside a Type_Info record".into(),
            )
        })?;
        let mut used = super::TypeInfoGenerationInputs::default();
        used.insert_associated_declaration_type(key, selected.clone());
        self.used_inputs.entry(record).or_default().merge(used)?;
        Ok(Some(self.application_type(selected.ty, 0)?))
    }

    fn enum_member_values(
        &mut self,
        definition: &AggregateDef,
        missing_name: &str,
        allow_pending: bool,
    ) -> Result<(Vec<String>, Vec<ConstantValue>), TypeInfoError> {
        let enum_members = match definition.enum_members() {
            Ok(members) => members,
            Err(crate::MemberProductUnavailable::Pending) if allow_pending => {
                return Ok((Vec::new(), Vec::new()));
            },
            Err(
                crate::MemberProductUnavailable::Pending
                | crate::MemberProductUnavailable::WrongKind,
            ) => {
                return Err(TypeInfoError::MissingEnumValue(missing_name.to_owned()));
            },
        };
        let mut names = Vec::with_capacity(enum_members.len());
        let mut values = Vec::with_capacity(enum_members.len());
        for member in enum_members.members() {
            let Some(value) = self.construction.constant_record(member.payload.value) else {
                return Err(TypeInfoError::MissingEnumValue(missing_name.to_owned()));
            };
            names.push(member.name.clone());
            values.push((*value).clone());
        }
        Ok((names, values))
    }
}

/// A record's type-dependent part; `generate` supplies identity, size and alignment.
struct Description {
    kind: TypeInfoKind,
    name: Option<String>,
    notes: Vec<String>,
    data: TypeInfoData,
}

struct AggregateParameterInfo {
    parameters: Vec<TypeInfoMember>,
    specified_parameters: Vec<TypeInfoMember>,
    constant_storage_size: u64,
    constant_storage: Vec<TypeInfoConstantStorageEntry>,
}

struct DescriptiveAggregateMembers {
    tag: Option<TypeInfoMember>,
    members: Vec<TypeInfoMember>,
    tagged_union_bindings: Vec<(crate::AggregateMemberId, ConstId)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ConstantStorageProjection {
    ty: TypeId,
    value: ConstantValue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConstantStorageProjectionError {
    MissingSourceType,
    MissingOrigin,
    UnsupportedSourceValue,
    ValueDoesNotFit,
    NoApplicableFit,
    FloatMaterialization,
}

impl std::fmt::Display for ConstantStorageProjectionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingSourceType => formatter.write_str("source type is unavailable"),
            Self::MissingOrigin => {
                formatter.write_str("untyped constant has no canonical source origin")
            },
            Self::UnsupportedSourceValue => {
                formatter.write_str("constant value kind does not match its source type")
            },
            Self::ValueDoesNotFit => {
                formatter.write_str("constant value cannot be represented in its storage type")
            },
            Self::NoApplicableFit => {
                formatter.write_str("no applicable constant conversion produces the storage value")
            },
            Self::FloatMaterialization => formatter
                .write_str("float constant cannot be materialized at the storage precision"),
        }
    }
}

impl Description {
    fn anonymous(kind: TypeInfoKind, data: TypeInfoData) -> Self {
        Self {
            kind,
            name: None,
            notes: Vec::new(),
            data,
        }
    }
}

fn shared_receipt_records_match<K: Eq, T>(left: &[(K, Arc<T>)], right: &[(K, Arc<T>)]) -> bool {
    left.len() == right.len()
        && left.iter().all(|(id, record)| {
            right
                .iter()
                .find(|(candidate, _)| candidate == id)
                .is_some_and(|(_, other)| Arc::ptr_eq(record, other))
        })
}

fn cached_associated_type_matches_current_source(
    store: &TypeInfoStore,
    info_id: TypeInfoId,
    old_aggregate: &AggregateDef,
    old_member: &crate::AggregateMemberRecord<crate::AggregateDeclaration>,
    new_member: &crate::AggregateMemberRecord<crate::AggregateDeclaration>,
    construction: &mut SemanticConstruction<'_>,
) -> bool {
    use crate::{AggregateDeclarationValue, TypeInfoConstant};

    if !matches!(
        old_member.payload.value,
        AggregateDeclarationValue::OwnedConstant
    ) || !matches!(
        new_member.payload.value,
        AggregateDeclarationValue::OwnedConstant
    ) {
        return false;
    }
    let Some(input) = store.generation_inputs(info_id) else {
        return false;
    };
    let crate::AggregateMemberSourceSite::Source(source) = &old_member.source else {
        return false;
    };
    let instance = old_aggregate
        .instance_state()
        .map(crate::AggregateInstanceState::key);
    let Ok(Some((selected, _))) = input.selected_for(old_member.identity, source.clone(), instance)
    else {
        return false;
    };
    let super::TypeInfoAssociatedDeclarationValue::Constant {
        ty,
        value: constant,
    } = selected.value
    else {
        return false;
    };
    if Some(ty) != old_member.payload.ty.final_type() {
        return false;
    }
    let Some(origin) = selected.constant_origin else {
        return false;
    };
    if construction.authenticates(&selected.receipt).is_err() {
        return false;
    }
    let (Some(producer_receipt), Some(producer_data)) =
        (&selected.producer_receipt, &selected.producer_data)
    else {
        return false;
    };
    if producer_data
        .records()
        .authenticates(producer_receipt)
        .is_err()
    {
        return false;
    }
    let Some(value) = construction.constant_record(constant) else {
        return false;
    };
    let Some(info) = store.get(info_id) else {
        return false;
    };
    let TypeInfoData::Struct {
        members,
        constant_storage,
        ..
    } = &info.data
    else {
        return false;
    };
    let Some(reflected_member) = members
        .iter()
        .find(|member| member.identity == Some(old_member.identity))
    else {
        return false;
    };
    let Some(offset) = reflected_member.offset_into_constant_storage else {
        return false;
    };
    let Some(entry) = constant_storage.iter().find(|entry| entry.offset == offset) else {
        return false;
    };
    if entry.ty != reflected_member.ty {
        return false;
    }
    let Ok(projection) = TypeInfoStore::project_associated_constant_storage(
        construction,
        ty,
        value.as_ref(),
        Some(origin),
        &info.source.target,
    ) else {
        return false;
    };
    if Some(projection.ty) != new_member.payload.ty.final_type()
        || entry.value != TypeInfoConstant::Value(projection.value)
    {
        return false;
    }
    let Some(reflected_type) = store.get(reflected_member.ty) else {
        return false;
    };
    !(construction
        .records()
        .resolve_type_reference(reflected_type.source.ty)
        != new_member.payload.ty.final_type()
        || u64::try_from(reflected_type.size).ok() != Some(entry.size))
}

fn cached_aggregate_matches_current_source(
    store: &TypeInfoStore,
    info_id: TypeInfoId,
    old: &AggregateDef,
    new: &AggregateDef,
    construction: &mut SemanticConstruction<'_>,
) -> bool {
    let (Ok(old_members), Ok(new_members)) =
        (old.associated_declarations(), new.associated_declarations())
    else {
        return false;
    };
    if old_members.len() != new_members.len() {
        return false;
    }
    let mut normalized = old.clone();
    for old_member in old_members.iter() {
        let Some(new_member) = new_members.get_by_identity(old_member.identity) else {
            return false;
        };
        if old_member.payload.ty == new_member.payload.ty {
            continue;
        }
        // Owned-constant member types remain selected by their declaration
        // owner. Reuse is safe only when the selected input still projects to
        // the exact type and value already stored in this Type_Info graph.
        if !cached_associated_type_matches_current_source(
            store,
            info_id,
            old,
            old_member,
            new_member,
            construction,
        ) {
            return false;
        }
        let Some(payload) = normalized.associated_declaration_payload_mut(old_member.identity)
        else {
            return false;
        };
        payload.ty = new_member.payload.ty;
    }
    normalized == *new
}

fn cached_type_info_receipt_matches_current_source(
    store: &TypeInfoStore,
    info_id: TypeInfoId,
    old: &crate::SemanticTypeReceipt,
    new: &crate::SemanticTypeReceipt,
    construction: &mut SemanticConstruction<'_>,
) -> bool {
    if old.owner_id() != new.owner_id()
        || old.universe_id() != new.universe_id()
        || old.root_type() != new.root_type()
        || !shared_receipt_records_match(old.types(), new.types())
        || !shared_receipt_records_match(old.constants(), new.constants())
    {
        return false;
    }
    let Some((_, old_root)) = old.types().iter().find(|(id, _)| *id == old.root_type()) else {
        return false;
    };
    let Some((_, new_root)) = new.types().iter().find(|(id, _)| *id == new.root_type()) else {
        return false;
    };
    if !Arc::ptr_eq(old_root, new_root) {
        return false;
    }
    let root_definition = old
        .types()
        .iter()
        .find(|(id, _)| *id == old.root_type())
        .and_then(|(_, ty)| match ty.as_ref() {
            Type::Aggregate { definition, .. } => Some(*definition),
            _ => None,
        });
    if root_definition.is_some_and(|definition| {
        old.aggregates().iter().all(|(id, _)| *id != definition)
            || new.aggregates().iter().all(|(id, _)| *id != definition)
    }) {
        return false;
    }
    old.aggregates().len() == new.aggregates().len()
        && old.aggregates().iter().all(|(id, old_aggregate)| {
            let Some((_, new_aggregate)) = new
                .aggregates()
                .iter()
                .find(|(candidate, _)| candidate == id)
            else {
                return false;
            };
            Arc::ptr_eq(old_aggregate, new_aggregate)
                || cached_aggregate_matches_current_source(
                    store,
                    info_id,
                    old_aggregate,
                    new_aggregate,
                    construction,
                )
        })
}

impl TypeInfoStore {
    fn append_constant_storage(
        generation: &mut Generation<'_, '_>,
        type_id: TypeId,
        type_info: TypeInfoId,
        value: TypeInfoConstant,
        offset: &mut u64,
        storage: &mut Vec<TypeInfoConstantStorageEntry>,
    ) -> Result<u64, TypeInfoError> {
        let layout = generation.layout(type_id)?;
        let (size, align) = (layout.size, layout.align);
        let member_offset = offset.div_ceil(align) * align;
        storage.push(TypeInfoConstantStorageEntry {
            offset: member_offset,
            size,
            ty: type_info,
            value,
        });
        *offset = member_offset + size;
        Ok(member_offset)
    }

    fn project_associated_constant_storage(
        construction: &mut SemanticConstruction<'_>,
        source_type: TypeId,
        source_value: &ConstantValue,
        origin: Option<ConstantOrigin>,
        target: &TargetSpec,
    ) -> Result<ConstantStorageProjection, ConstantStorageProjectionError> {
        let source_type_record = construction
            .type_record(source_type)
            .ok_or(ConstantStorageProjectionError::MissingSourceType)?;
        match source_type_record.as_ref() {
            Type::UntypedInteger => {
                let Some(origin) = origin.filter(|origin| origin.is_untyped()) else {
                    return Err(ConstantStorageProjectionError::MissingOrigin);
                };
                if !matches!(source_value, ConstantValue::Integer(_)) {
                    return Err(ConstantStorageProjectionError::UnsupportedSourceValue);
                }
                let storage_type = construction.intern_type(Type::Primitive(PrimitiveType::S64));
                let fit = crate::constant_fit_with_records(
                    source_value,
                    source_type,
                    origin,
                    storage_type,
                    &construction.records(),
                    target,
                );
                let value = match fit {
                    crate::ConstantFit::Fits(_) => source_value.clone(),
                    crate::ConstantFit::FitsInteger { value, .. } => ConstantValue::Integer(value),
                    crate::ConstantFit::Rejected => {
                        return Err(ConstantStorageProjectionError::ValueDoesNotFit);
                    },
                    crate::ConstantFit::NotApplicable => {
                        return Err(ConstantStorageProjectionError::NoApplicableFit);
                    },
                };
                Ok(ConstantStorageProjection {
                    ty: storage_type,
                    value,
                })
            },
            Type::UntypedFloat => {
                let Some(ConstantOrigin::Untyped) = origin else {
                    return Err(ConstantStorageProjectionError::MissingOrigin);
                };
                if !matches!(source_value, ConstantValue::Float(_)) {
                    return Err(ConstantStorageProjectionError::UnsupportedSourceValue);
                }
                let primitive = target.float_primitive();
                let storage_type = construction.intern_type(Type::Primitive(primitive));
                let records = construction.records();
                match crate::constant_fit_with_records(
                    source_value,
                    source_type,
                    ConstantOrigin::Untyped,
                    storage_type,
                    &records,
                    target,
                ) {
                    crate::ConstantFit::Fits(_) => {},
                    crate::ConstantFit::FitsInteger { .. } | crate::ConstantFit::NotApplicable => {
                        return Err(ConstantStorageProjectionError::NoApplicableFit);
                    },
                    crate::ConstantFit::Rejected => {
                        return Err(ConstantStorageProjectionError::ValueDoesNotFit);
                    },
                }
                let value = crate::normalize_float_constant_with_records(
                    source_value,
                    source_type,
                    primitive,
                    &records,
                    target,
                )
                .map_err(|_| ConstantStorageProjectionError::FloatMaterialization)?
                .ok_or(ConstantStorageProjectionError::FloatMaterialization)?;
                Ok(ConstantStorageProjection {
                    ty: storage_type,
                    value,
                })
            },
            Type::Null => {
                if !matches!(source_value, ConstantValue::Null) {
                    return Err(ConstantStorageProjectionError::UnsupportedSourceValue);
                }
                let pointee = construction.intern_type(Type::Primitive(PrimitiveType::Void));
                let storage_type = construction.intern_type(Type::Pointer {
                    pointee,
                    typed: true,
                });
                Ok(ConstantStorageProjection {
                    ty: storage_type,
                    value: ConstantValue::Null,
                })
            },
            _ => Ok(ConstantStorageProjection {
                ty: source_type,
                value: source_value.clone(),
            }),
        }
    }

    /// The caller already projected direct arguments. An open value slot
    /// must not be reinterpreted as a Type constant for its marker type.
    fn reflected_argument(
        &self,
        generation: &Generation<'_, '_>,
        name: &str,
        argument: &AggregateArgument,
    ) -> Result<Option<ConstantValue>, TypeInfoError> {
        if let Some(ty) = argument.denoted_type()
            && self.type_depends_on_binders(
                generation,
                ty,
                &|identity| Ok(generation.active_generic_parameters.contains(&identity)),
                &mut BTreeSet::new(),
            )?
        {
            return Ok(None);
        }
        let value = match argument {
            AggregateArgument::Type(type_id) => ConstantValue::Type(*type_id),
            AggregateArgument::Value(value) => match value.representation() {
                crate::SubstitutionRepresentation::Type(ty) => ConstantValue::Type(ty),
                crate::SubstitutionRepresentation::Constant(value) => generation
                    .construction
                    .constant_record(value)
                    .ok_or_else(|| {
                        TypeInfoError::UnsupportedType(format!(
                            "aggregate parameter `{name}` has no retained constant projection",
                        ))
                    })?
                    .as_ref()
                    .clone(),
                crate::SubstitutionRepresentation::ProcedureLiteral(_)
                | crate::SubstitutionRepresentation::Retained => {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "aggregate parameter `{name}` requires its original value materialization",
                    )));
                },
            },
            AggregateArgument::Constant(value) if !matches!(value, ConstantValue::Error) => {
                value.clone()
            },
            AggregateArgument::Constant(_) => {
                return Err(TypeInfoError::UnsupportedType(format!(
                    "aggregate parameter `{name}` has no evaluated argument value"
                )));
            },
            AggregateArgument::TypePack(_) | AggregateArgument::Unfilled { .. } => return Ok(None),
        };
        Ok(Some(value))
    }

    /// A sibling substitution can close an entire source row. Emit its
    /// contiguous Type slots as descriptor edges, not nested constants: no
    /// selected instance or Type literal need have requested those records.
    fn append_type_pack(
        &mut self,
        generation: &mut Generation<'_, '_>,
        type_type: TypeId,
        elements: &[TypeId],
        depth: usize,
        offset: &mut u64,
        storage: &mut Vec<TypeInfoConstantStorageEntry>,
    ) -> Result<Option<u64>, TypeInfoError> {
        let mut seen = BTreeSet::new();
        for &element in elements {
            if self.type_depends_on_binders(generation, element, &|_| Ok(true), &mut seen)? {
                return Ok(None);
            }
        }
        let slot = self.generate(generation, type_type, depth + 1)?;
        let mut first = None;
        for &element in elements {
            let named = self.generate(generation, element, depth + 1)?;
            let at = Self::append_constant_storage(
                generation,
                type_type,
                slot,
                TypeInfoConstant::Type(named),
                offset,
                storage,
            )?;
            first.get_or_insert(at);
        }
        Ok(first)
    }

    fn aggregate_parameter_info(
        &mut self,
        generation: &mut Generation<'_, '_>,
        definition: &AggregateDef,
        arguments: Option<&[AggregateArgument]>,
        instance: Option<TypeId>,
        depth: usize,
    ) -> Result<AggregateParameterInfo, TypeInfoError> {
        if let Some(arguments) = arguments
            && arguments.len() != definition.parameters.len()
        {
            return Err(TypeInfoError::UnsupportedType(format!(
                "aggregate {} has {} arguments but {} parameters",
                definition.key.qualified_name,
                arguments.len(),
                definition.parameters.len()
            )));
        }
        let type_type = generation
            .construction
            .intern_type(Type::Primitive(PrimitiveType::Type));
        let mut storage_offset = 0u64;
        let mut storage = Vec::new();
        let mut parameters = Vec::new();
        let mut specified_parameters = Vec::new();
        for (index, parameter) in definition.authored_parameters().iter().enumerate() {
            let argument = arguments.and_then(|arguments| arguments.get(index));
            let (value, declared, pack_offset) = match argument {
                Some(AggregateArgument::TypePack(elements)) => {
                    if instance.is_some()
                        || elements.is_empty()
                        || !parameter.compile_time
                        || definition.variadic_parameter_element_with_records(
                            &generation.construction.records(),
                        ) != Some((index, type_type))
                    {
                        return Err(TypeInfoError::UnsupportedType(format!(
                            "unexpected symbolic type pack for `{}`",
                            parameter.name
                        )));
                    }
                    let ty = generation.construction.intern_type(Type::FixedArray {
                        element: type_type,
                        length: elements.len() as u64,
                    });
                    let offset = self.append_type_pack(
                        generation,
                        type_type,
                        elements,
                        depth,
                        &mut storage_offset,
                        &mut storage,
                    )?;
                    (None, Some(ty), offset)
                },
                Some(argument) => (
                    self.reflected_argument(generation, &parameter.name, argument)?,
                    parameter.ty,
                    None,
                ),
                None => (None, parameter.ty, None),
            };
            // A type argument is a `Type` value; other values use the formal's
            // resolved type rather than an inferred representation fallback.
            let parameter_type = match (&value, declared) {
                (Some(ConstantValue::Type(_)), _) => type_type,
                // The checker gathers a concrete trailing pack into a single
                // [N]T value. Its descriptor and inline slot must agree on N,
                // including when no arguments were supplied.
                (Some(ConstantValue::Aggregate { ty, .. }), _)
                    if definition.variadic_parameter_index() == Some(index)
                        && matches!(
                            generation.construction.type_record(*ty).as_deref(),
                            Some(Type::FixedArray { .. })
                        ) =>
                {
                    *ty
                },
                (_, Some(declared)) => match instance
                    .and_then(|id| generation.applications.parameter_types.get(&(id, index)))
                {
                    Some(&ty) => ty,
                    None => generation.application_type(declared, depth + 1)?,
                },
                (None, None) => {
                    let identity = match argument {
                        Some(AggregateArgument::Unfilled { identity, .. }) => Some(*identity),
                        _ => parameter.identity,
                    }
                    .ok_or_else(|| {
                        TypeInfoError::UnsupportedType(format!(
                            "polymorphic parameter `{}` has no resolved type",
                            parameter.name
                        ))
                    })?;
                    generation.construction.intern_type(Type::Parameter {
                        name: parameter.name.clone(),
                        identity,
                    })
                },
                (_, None) => {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "polymorphic parameter `{}` has no resolved type",
                        parameter.name
                    )));
                },
            };
            let parameter_info = self.generate(generation, parameter_type, depth + 1)?;
            // A forwarded literal can arrive before its formal has a storage
            // representation (e.g. Inner(T, 5) with K: T). Retain the binding
            // for identity, but publish no bytes until the type is known.
            let specified = (value.is_some() || pack_offset.is_some())
                && self
                    .get(parameter_info)
                    .is_some_and(TypeInfo::has_concrete_layout);
            let offset = if specified
                && parameter.compile_time
                && let Some(value) = value
            {
                let value = match value {
                    ConstantValue::Type(named) => {
                        TypeInfoConstant::Type(self.generate(generation, named, depth + 1)?)
                    },
                    ConstantValue::Procedure {
                        symbol, callable, ..
                    } => TypeInfoConstant::Value(ConstantValue::Procedure {
                        symbol,
                        ty: parameter_type,
                        callable,
                    }),
                    // Empty literal views have no backing site. A checked [0]T
                    // argument still carries its fixed type until the formal
                    // resolves. Keep actual fixed parameters and packs inline.
                    ConstantValue::Aggregate { ty, fields }
                        if fields.is_empty()
                            && matches!(
                                (
                                    generation.construction.type_record(ty).as_deref(),
                                    generation.construction.type_record(parameter_type).as_deref(),
                                ),
                                (
                                    Some(Type::FixedArray { element, length: 0 }),
                                    Some(Type::ArrayView { element: expected }),
                                ) if element == expected
                            ) =>
                    {
                        TypeInfoConstant::Value(ConstantValue::Storage {
                            ty: parameter_type,
                            storage: crate::ConstantStorage::default(),
                        })
                    },
                    value => TypeInfoConstant::Value(value),
                };
                Some(Self::append_constant_storage(
                    generation,
                    parameter_type,
                    parameter_info,
                    value,
                    &mut storage_offset,
                    &mut storage,
                )?)
            } else {
                pack_offset
            };
            let slots = if specified {
                &mut specified_parameters
            } else {
                &mut parameters
            };
            slots.push(TypeInfoMember {
                name: parameter.name.clone(),
                ty: parameter_info,
                identity: None,
                offset_in_bytes: -1,
                notes: Vec::new(),
                flags: generation.flags(FlagSchema::StructMember, &[(
                    parameter.compile_time,
                    "CONSTANT",
                )])?,
                offset_into_constant_storage: offset,
            });
        }
        Ok(AggregateParameterInfo {
            parameters,
            specified_parameters,
            constant_storage_size: storage_offset,
            constant_storage: storage,
        })
    }

    fn descriptive_aggregate_members(
        &mut self,
        generation: &mut Generation<'_, '_>,
        definition: &AggregateDef,
        depth: usize,
        constant_storage_size: &mut u64,
        constant_storage: &mut Vec<TypeInfoConstantStorageEntry>,
    ) -> Result<DescriptiveAggregateMembers, TypeInfoError> {
        // Bare and partial generic aggregates retain source members
        // with no instance offsets; concrete values still use their actual
        // target-layout slots.
        let mut members = Vec::new();
        let mut tagged_union_bindings = Vec::new();
        for member in definition
            .body_members()
            .map_err(|error| TypeInfoError::UnsupportedType(error.to_string()))?
            .iter()
        {
            let member = match member {
                crate::AggregateBodyMemberRecord::TemplateField(member) => {
                    let field = crate::FieldMemberRef::Template(member);
                    tagged_union_bindings.extend(
                        field
                            .union_tag()
                            .map(|constant| (field.identity(), constant)),
                    );
                    self.member_info(generation, definition, None, field, depth)?
                },
                crate::AggregateBodyMemberRecord::ConcreteField(member) => {
                    let field = crate::FieldMemberRef::Concrete(member);
                    tagged_union_bindings.extend(
                        field
                            .union_tag()
                            .map(|constant| (field.identity(), constant)),
                    );
                    self.member_info(generation, definition, None, field, depth)?
                },
                crate::AggregateBodyMemberRecord::Associated { record, kind } => self
                    .associated_member_info(
                        generation,
                        definition,
                        record,
                        super::TypeInfoAssociatedDeclarationDemand::Description,
                        *kind,
                        depth,
                        constant_storage_size,
                        constant_storage,
                    )?,
            };
            members.push(member);
        }
        let tag = definition
            .union_tag
            .as_ref()
            .map(|tag| {
                let ty = generation.application_type(tag.ty, depth + 1)?;
                Ok::<_, TypeInfoError>(TypeInfoMember {
                    name: tag.name.clone(),
                    ty: self.generate(generation, ty, depth + 1)?,
                    identity: None,
                    offset_in_bytes: -1,
                    notes: Vec::new(),
                    flags: 0,
                    offset_into_constant_storage: None,
                })
            })
            .transpose()?;
        Ok(DescriptiveAggregateMembers {
            tag,
            members,
            tagged_union_bindings,
        })
    }

    /// Describe a declaration or an application within a source shape without
    /// asking for concrete layout or evaluating its own default values.
    fn polymorph_source(
        &mut self,
        generation: &mut Generation<'_, '_>,
        source_type: TypeId,
        template: AggregateId,
        arguments: &[AggregateArgument],
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let definition = match generation.construction.aggregate_record(template) {
            Some(definition) => definition,
            None if generation
                .construction
                .unapplied_aggregate_record(template)
                .is_some() =>
            {
                // Issued nominal custody precedes the selected source Shape.
                // The shell classifies the demand; it is not a member result.
                return Err(TypeInfoError::InvalidatedInputs(
                    SemanticInputError::MemberProductUnavailable {
                        aggregate: template,
                        error: crate::MemberProductUnavailable::Pending,
                    },
                ));
            },
            None => {
                return Err(TypeInfoError::MissingAggregate(format!(
                    "definition {}",
                    template.0
                )));
            },
        };
        definition.body_members().map_err(|error| {
            TypeInfoError::InvalidatedInputs(SemanticInputError::MemberProductUnavailable {
                aggregate: template,
                error,
            })
        })?;
        if definition.type_info_policy.none {
            let name = (!definition.anonymous)
                .then(|| crate::presentation_name(&definition.key.qualified_name).into_owned());
            return generation.memberless_struct(&definition, name, -1, false);
        }
        // Publish the shared declaration before installing any substitutions.
        let source = if arguments.is_empty() {
            None
        } else {
            let bare = generation.construction.intern_type(Type::Aggregate {
                definition: template,
                arguments: Vec::new(),
            });
            Some(self.generate(generation, bare, depth + 1)?)
        };
        self.with_aggregate_bindings(
            generation,
            source_type,
            &definition,
            arguments,
            |this, generation| {
                generation.enter_source_parameters(&definition);
                let parameter_info = this.aggregate_parameter_info(
                    generation,
                    &definition,
                    source.map(|_| arguments),
                    None,
                    depth,
                )?;
                let mut constant_storage_size = parameter_info.constant_storage_size;
                let mut constant_storage = parameter_info.constant_storage;
                let DescriptiveAggregateMembers {
                    tag,
                    members: body_members,
                    tagged_union_bindings,
                } = this.descriptive_aggregate_members(
                    generation,
                    &definition,
                    depth,
                    &mut constant_storage_size,
                    &mut constant_storage,
                )?;
                let nontextual_flags = generation.flags(FlagSchema::StructNontextual, &[
                    (true, "NOT_INSTANTIABLE"),
                    (!parameter_info.parameters.is_empty(), "POLYMORPHIC"),
                ])?;
                let name = (!definition.anonymous)
                    .then(|| crate::presentation_name(&definition.key.qualified_name).into_owned());
                let textual_flags = generation.aggregate_textual_flags(&definition)?;
                let status_flags = generation.flags(FlagSchema::StructStatus, &[
                    (!definition.source_complete, "INCOMPLETE"),
                    (definition.lexically_local, "LOCAL"),
                ])?;
                Ok(Description {
                    kind: TypeInfoKind::Struct,
                    name,
                    notes: definition.notes.clone(),
                    data: TypeInfoData::Struct {
                        members: tag.into_iter().chain(body_members).collect(),
                        parameters: parameter_info.parameters,
                        specified_parameters: parameter_info.specified_parameters,
                        polymorph_source_struct: source,
                        status_flags,
                        nontextual_flags,
                        textual_flags,
                        alignment: -1,
                        constant_storage_size,
                        constant_storage,
                        tagged_union_bindings,
                    },
                })
            },
        )
    }

    fn with_aggregate_bindings<R>(
        &mut self,
        generation: &mut Generation<'_, '_>,
        source: TypeId,
        definition: &AggregateDef,
        arguments: &[AggregateArgument],
        describe: impl FnOnce(&mut Self, &mut Generation<'_, '_>) -> Result<R, TypeInfoError>,
    ) -> Result<R, TypeInfoError> {
        let binder_scope = generation.active_generic_parameters.len();
        let mut previous_substitutions = Vec::new();
        for (index, (parameter, argument)) in
            definition.parameters.iter().zip(arguments).enumerate()
        {
            if let Some(identity) = parameter.identity {
                let binding = match argument {
                    AggregateArgument::Constant(ConstantValue::Type(ty)) => {
                        AppliedArgument::Type(*ty)
                    },
                    _ => match argument.denoted_type() {
                        Some(ty) => AppliedArgument::Type(ty),
                        None => AppliedArgument::Value { source, index },
                    },
                };
                let previous = generation.bindings.insert(identity, binding);
                previous_substitutions.push((identity, previous));
            }
            if let AggregateArgument::Unfilled { identity, .. } = argument
                && !generation.active_generic_parameters.contains(identity)
            {
                generation.active_generic_parameters.push(*identity);
            }
        }
        let result = describe(self, generation);
        generation.active_generic_parameters.truncate(binder_scope);
        for (identity, previous) in previous_substitutions.into_iter().rev() {
            if let Some(previous) = previous {
                generation.bindings.insert(identity, previous);
            } else {
                generation.bindings.remove(&identity);
            }
        }
        result
    }

    fn incomplete_aggregate(
        &mut self,
        generation: &mut Generation<'_, '_>,
        aggregate_id: AggregateId,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let definition = generation
            .construction
            .finalized_aggregate_record(aggregate_id)
            .ok_or_else(|| {
                TypeInfoError::MissingAggregate(format!("definition {}", aggregate_id.0))
            })?;
        match definition.key.kind {
            AggregateKind::Struct | AggregateKind::Union => {
                let name = (!definition.anonymous)
                    .then(|| crate::presentation_name(&definition.key.qualified_name).into_owned());
                generation.memberless_struct(&definition, name, -1, false)
            },
            AggregateKind::Enum | AggregateKind::EnumFlags => {
                self.incomplete_enum(generation, &definition, depth)
            },
            AggregateKind::Interface => Err(TypeInfoError::UnsupportedType(format!(
                "interface {} has no runtime Type_Info layout",
                definition.key.qualified_name
            ))),
        }
    }

    /// Describe an issued enum constructor only after its actual checked Shape
    /// has been admitted. Nominal or Namespace custody alone cannot complete
    /// the descriptor, and no integer initializer is required by this endpoint.
    fn enum_constructor_source(
        &mut self,
        generation: &mut Generation<'_, '_>,
        aggregate: AggregateId,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let Some(crate::SourceContentRead::Ready(definition)) = generation
            .construction
            .records()
            .source_content_read(aggregate)
            .map_err(TypeInfoError::InvalidatedInputs)?
        else {
            return Err(TypeInfoError::InvalidatedInputs(
                SemanticInputError::MemberProductUnavailable {
                    aggregate,
                    error: crate::MemberProductUnavailable::Pending,
                },
            ));
        };
        let binder_scope = generation.active_generic_parameters.len();
        generation.enter_source_parameters(&definition);
        // An unapplied enum keeps the existing enum descriptor ABI,
        // marked incomplete and without invented values for its own binders.
        let result = self.incomplete_enum(generation, &definition, depth);
        generation.active_generic_parameters.truncate(binder_scope);
        result
    }

    /// Preserve known enum metadata while integer Content is not complete.
    fn incomplete_enum(
        &mut self,
        generation: &mut Generation<'_, '_>,
        definition: &AggregateDef,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let underlying = definition.underlying.ok_or_else(|| {
            TypeInfoError::MissingAggregate(definition.key.qualified_name.clone())
        })?;
        let (names, values) =
            generation.enum_member_values(definition, &definition.key.qualified_name, true)?;
        let internal_type = self.generate(generation, underlying, depth + 1)?;
        Ok(Description {
            kind: if definition.key.kind == AggregateKind::Enum {
                TypeInfoKind::Enum
            } else {
                TypeInfoKind::EnumFlags
            },
            name: (!definition.anonymous)
                .then(|| crate::presentation_name(&definition.key.qualified_name).into_owned()),
            notes: definition.notes.clone(),
            data: TypeInfoData::Enum {
                names,
                values,
                internal_type,
                status_flags: generation.flags(FlagSchema::EnumStatus, &[(true, "INCOMPLETE")])?,
                enum_type_flags: generation.flags(FlagSchema::EnumType, &[
                    (definition.key.kind == AggregateKind::EnumFlags, "FLAGS"),
                    (definition.specified, "SPECIFIED"),
                ])?,
            },
        })
    }

    pub fn type_info(
        &mut self,
        construction: &mut SemanticConstruction<'_>,
        type_id: TypeId,
        target: &TargetSpec,
    ) -> Result<TypeInfoId, TypeInfoError> {
        self.type_info_with_inputs(
            construction,
            type_id,
            target,
            &super::TypeInfoGenerationInputs::default(),
        )
    }

    pub fn type_info_with_inputs(
        &mut self,
        construction: &mut SemanticConstruction<'_>,
        type_id: TypeId,
        target: &TargetSpec,
        selected_inputs: &super::TypeInfoGenerationInputs,
    ) -> Result<TypeInfoId, TypeInfoError> {
        self.type_info_with_inputs_inner(
            ReflectionScope::Borrowed(construction),
            type_id,
            target,
            selected_inputs,
            None,
            &Default::default(),
        )
    }

    /// The clean workspace issues one nominal per specialization. Its executable
    /// type needs no reapplication, but reflection still describes exactly the
    /// declaration and typed arguments selected by that nominal's owner.
    pub fn type_info_with_applications(
        &mut self,
        stores: &mut crate::SemanticStoresBuilder,
        type_id: TypeId,
        target: &TargetSpec,
        applications: &TypeInfoApplications,
    ) -> Result<TypeInfoId, TypeInfoError> {
        self.type_info_with_inputs_inner(
            ReflectionScope::PrivateBuilder(stores),
            type_id,
            target,
            &applications.declarations,
            None,
            applications,
        )
    }

    /// Regenerate a declaration-specific procedure descriptor from the exact
    /// selected header retained by its source reflection record.
    pub fn associated_procedure_type_info_with_inputs(
        &mut self,
        construction: &mut SemanticConstruction<'_>,
        type_id: TypeId,
        target: &TargetSpec,
        selected_inputs: &super::TypeInfoGenerationInputs,
        key: super::TypeInfoAssociatedDeclarationKey,
    ) -> Result<TypeInfoId, TypeInfoError> {
        self.type_info_with_inputs_inner(
            ReflectionScope::Borrowed(construction),
            type_id,
            target,
            selected_inputs,
            Some(key),
            &Default::default(),
        )
    }

    fn type_info_with_inputs_inner(
        &mut self,
        scope: ReflectionScope<'_, '_>,
        type_id: TypeId,
        target: &TargetSpec,
        selected_inputs: &super::TypeInfoGenerationInputs,
        associated_procedure: Option<super::TypeInfoAssociatedDeclarationKey>,
        applications: &TypeInfoApplications,
    ) -> Result<TypeInfoId, TypeInfoError> {
        let mut fresh;
        let (construction, private) = match scope {
            ReflectionScope::Borrowed(construction) => (construction, false),
            ReflectionScope::PrivateBuilder(stores) => {
                fresh = stores.construction();
                (&mut fresh, true)
            },
        };
        if let Some(original) = self.infos.first()
            && original.source.ty.owner() != construction.records().owner_id()
        {
            return Err(TypeInfoError::DifferentSourceOwner {
                expected: original.source.ty.owner(),
                actual: construction.records().owner_id(),
            });
        }
        let checkpoint = self.infos.len();
        let result = jai_base::run_on_compiler_stack(|| {
            let mut generation = Generation {
                construction: &mut *construction,
                target,
                layouts: LayoutStore::new(),
                selected_inputs,
                applications,
                used_inputs: BTreeMap::new(),
                active_records: Vec::new(),
                active_generic_parameters: Vec::new(),
                bindings: BTreeMap::new(),
            };
            let id = if let Some(key) = associated_procedure {
                let selected = selected_inputs
                    .associated_declarations
                    .get(&key)
                    .ok_or_else(|| {
                        TypeInfoError::UnsupportedType(
                            "selected procedure descriptor has no matching declaration input"
                                .into(),
                        )
                    })?;
                let TypeInfoAssociatedDeclarationValue::Procedure { attributes, .. } =
                    selected.value
                else {
                    return Err(TypeInfoError::UnsupportedType(
                        "selected procedure descriptor input is not a procedure".into(),
                    ));
                };
                self.generate_associated_procedure_record(
                    &mut generation,
                    type_id,
                    key,
                    selected,
                    attributes,
                    0,
                )
            } else {
                self.generate(&mut generation, type_id, 0)
            }?;
            if let Some(key) = associated_procedure {
                let cache_key = super::AssociatedProcedureTypeInfoKey {
                    source_type: type_id,
                    target: *target,
                    declaration: key,
                };
                if self.associated_procedures.get(&cache_key)
                    != Some(&super::AssociatedProcedureTypeInfoState::Complete(id))
                {
                    return Err(TypeInfoError::UnsupportedType(
                        "selected procedure descriptor returned before completion".into(),
                    ));
                }
            }
            Ok((id, generation.used_inputs))
        });
        // A reserved ID may already be visible through recursive edges. Roll back
        // the whole suffix on generation errors and on subsequent validation errors.
        result
            .and_then(|(id, used_inputs)| {
                let inputs = construction.input_receipt();
                construction
                    .authenticates(&inputs)
                    .map_err(TypeInfoError::InvalidatedInputs)?;
                let root = semantic_type_info_closure(self, construction, id)?;
                let infos = root.infos;
                // A fresh root walks even metadata-only edges. Reuse an independent
                // receipt only if every old pin still agrees with this builder and
                // every current input is available. If any record needs compatibility
                // recovery (which can intern types), use the ordered path throughout.
                let certified = if private
                    && infos.iter().all(|&current| {
                        self.semantic_receipt(current, target)
                            .is_none_or(|previous| {
                                self.get(current).is_some_and(|info| {
                                    info.source.ty.type_id() == previous.root_type()
                                }) && previous.matches_builder(construction)
                            })
                    }) {
                    // On failure replay in ID order: an earlier child may fail first.
                    construction
                        .reflection_type_receipt(
                            type_id,
                            root.types,
                            root.constants,
                            root.input_types,
                            root.input_constants,
                        )
                        .ok()
                } else {
                    None
                };
                let mut receipts = Vec::new();
                for &current in &infos {
                    let previous = self.semantic_receipt(current, target);
                    let receipt = match &certified {
                        Some(_) if previous.is_some() => None,
                        Some(root) if current == id => Some(root.clone()),
                        _ => Some(independent_receipt(self, construction, current)?),
                    };
                    if let Some(previous) = self.generation_inputs.get(&current) {
                        previous.compatible_for_reuse(selected_inputs)?;
                        // A compiler-owned declaration that used a provider cannot
                        // lose that input on reuse, even if its signature is erased.
                        let omitted = previous.associated_declarations.keys().any(|key| {
                            !selected_inputs.associated_declarations.contains_key(key)
                        });
                        if omitted
                            && let Some(info) = self.get(current)
                            && let Some(Type::Aggregate { definition, .. }) =
                                construction.type_record(info.source.ty.type_id()).as_deref()
                            && let Some(definition) = construction.aggregate_record(*definition)
                            && let Ok(members) = definition.associated_declarations()
                        {
                            for member in members.iter() {
                                if let Some(key) = application_key(member)
                                    && previous.associated_declarations.contains_key(&key)
                                    && !selected_inputs.associated_declarations.contains_key(&key)
                                {
                                    return Err(missing_application_input(member));
                                }
                            }
                        }
                    }
                    let Some(receipt) = receipt else { continue };
                    if let Some(previous) = previous
                        && !previous.compatible_facts(&receipt)
                        && !receipt.compatible_facts(previous)
                        && !cached_type_info_receipt_matches_current_source(
                            self,
                            current,
                            previous,
                            &receipt,
                            construction,
                        )
                    {
                        return Err(TypeInfoError::UnsupportedType(format!(
                            "cached Type_Info record {current:?} no longer matches its semantic source"
                        )));
                    }
                    receipts.push(((current, *target), receipt));
                }
                let inputs = construction.input_receipt();
                construction
                    .authenticates(&inputs)
                    .map_err(TypeInfoError::InvalidatedInputs)?;
                for (key, receipt) in receipts {
                    // Keep the receipt that first certified this immutable
                    // Type_Info graph; later compatible consumer reads do
                    // not replace its source snapshot.
                    self.semantic_receipts.entry(key).or_insert(receipt);
                }
                let mut input_updates = Vec::new();
                for record in infos {
                    let previous = self.generation_inputs.get(&record);
                    let used = used_inputs.get(&record);
                    if previous.is_none() && used.is_none() {
                        continue;
                    }
                    let mut merged = previous.cloned().unwrap_or_default();
                    if let Some(used) = used {
                        merged.merge(used.clone())?;
                    }
                    input_updates.push((record, merged.merge_matching(selected_inputs)?));
                }
                for (record, inputs) in input_updates {
                    self.generation_inputs.insert(record, inputs);
                }
                Ok(id)
            })
            .inspect_err(|_| self.truncate(checkpoint))
    }

    #[inline(never)]
    fn reserve_record(
        &mut self,
        construction: &SemanticConstruction<'_>,
        type_id: TypeId,
        target: &TargetSpec,
        declaration: Option<super::AssociatedProcedureTypeInfoKey>,
    ) -> Result<TypeInfoId, TypeInfoError> {
        let source = super::TypeInfoSource {
            ty: construction
                .records()
                .type_reference(type_id)
                .ok_or(TypeInfoError::MissingType(type_id))?,
            target: *target,
        };
        let id = TypeInfoId::Interned(self.infos.len() as u32);
        Arc::make_mut(&mut self.infos).push(TypeInfo {
            id,
            source,
            kind: TypeInfoKind::Error,
            is_canonical: declaration.is_none(),
            size: 0,
            align: 1,
            name: None,
            notes: Vec::new(),
            data: TypeInfoData::None,
        });
        if let Some(key) = declaration {
            self.associated_procedures
                .insert(key, super::AssociatedProcedureTypeInfoState::InProgress(id));
        } else {
            Arc::make_mut(&mut self.ids)
                .entry(type_id)
                .or_default()
                .insert(*target, id);
        }
        Ok(id)
    }

    fn generate_associated_procedure_record(
        &mut self,
        generation: &mut Generation<'_, '_>,
        type_id: TypeId,
        key: super::TypeInfoAssociatedDeclarationKey,
        selected: &super::SelectedTypeInfoDeclaration,
        attributes: super::TypeInfoProcedureDeclarationAttributes,
        depth: usize,
    ) -> Result<TypeInfoId, TypeInfoError> {
        let cache_key = super::AssociatedProcedureTypeInfoKey {
            source_type: type_id,
            target: *generation.target,
            declaration: key,
        };
        if let Some(state) = self.associated_procedures.get(&cache_key).copied() {
            match state {
                super::AssociatedProcedureTypeInfoState::InProgress(id) => return Ok(id),
                super::AssociatedProcedureTypeInfoState::Complete(id) => {
                    let info = self.get(id).ok_or(TypeInfoError::MissingRecord(id))?;
                    if info.kind != TypeInfoKind::Procedure || info.source.ty.type_id() != type_id {
                        return Err(TypeInfoError::UnsupportedType(
                            "cached associated procedure descriptor has a different source node"
                                .into(),
                        ));
                    }
                    return Ok(id);
                },
            }
        }
        let Some(Type::Procedure {
            parameters,
            returns,
            generic_parameters,
            calling_convention,
            context,
            ..
        }) = generation
            .construction
            .type_record(type_id)
            .map(|ty| (*ty).clone())
        else {
            return Err(TypeInfoError::UnsupportedType(
                "selected procedure declaration has a nonprocedure type".into(),
            ));
        };
        if !generic_parameters.is_empty() != attributes.polymorphic {
            return Err(TypeInfoError::UnsupportedType(
                "selected procedure header disagrees with its semantic type".into(),
            ));
        }
        let start_len = self.infos.len();
        let id = self.reserve_record(
            generation.construction,
            type_id,
            generation.target,
            Some(cache_key),
        )?;
        generation.active_records.push((id, type_id));
        let result = (|| {
            let layout = Some(type_layout(generation, type_id)?);
            let description = self.describe_procedure(
                generation,
                &parameters,
                &returns,
                &generic_parameters,
                calling_convention,
                context,
                attributes,
                depth,
            )?;
            self.finish_record(type_id, id, layout, description)
        })();
        let active = generation.active_records.pop();
        debug_assert_eq!(active, Some((id, type_id)));
        if result.is_err() {
            self.truncate(start_len);
            return result.map(|_| id);
        }
        if let Err(error) = generation
            .used_inputs
            .entry(id)
            .or_default()
            .merge_declaration(key, selected.clone())
        {
            self.truncate(start_len);
            return Err(error);
        }
        self.associated_procedures.insert(
            cache_key,
            super::AssociatedProcedureTypeInfoState::Complete(id),
        );
        Ok(id)
    }

    fn generate(
        &mut self,
        generation: &mut Generation<'_, '_>,
        type_id: TypeId,
        depth: usize,
    ) -> Result<TypeInfoId, TypeInfoError> {
        if jai_base::stack_exhausted_with_reserve(TYPE_INFO_STACK_RESERVE) {
            return Err(TypeInfoError::StackExhausted);
        }
        if depth > crate::MAX_TYPE_NESTING {
            return Err(TypeInfoError::UnsupportedType(
                "type nesting exceeds the compiler limit".into(),
            ));
        }
        // This ID and its children are already projected. Applying the
        // declaration's substitutions here would bind recursive actuals twice.
        let ty = generation
            .construction
            .type_record(type_id)
            .ok_or(TypeInfoError::MissingType(type_id))?;
        if let Some(id) = self.record_of(type_id, generation.target) {
            return Ok(id);
        }
        if matches!(ty.as_ref(), Type::Pointer { .. }) {
            return self.generate_pointer_chain(generation, type_id, depth);
        }
        let start_len = self.infos.len();
        let id = self.reserve_record(generation.construction, type_id, generation.target, None)?;

        generation.active_records.push((id, type_id));
        let result = self.generate_record(generation, type_id, &ty, depth, id);
        let completed = generation.active_records.pop();
        debug_assert_eq!(completed, Some((id, type_id)));
        if result.is_err() {
            self.truncate(start_len);
        }
        result
    }

    #[inline(never)]
    fn generate_pointer_chain(
        &mut self,
        generation: &mut Generation<'_, '_>,
        root: TypeId,
        depth: usize,
    ) -> Result<TypeInfoId, TypeInfoError> {
        let start_len = self.infos.len();
        let start_active_records = generation.active_records.len();
        let result = (|| {
            let mut pending = Vec::new();
            let mut current_type = root;
            let mut current_depth = depth;
            let mut child_info = loop {
                if jai_base::stack_exhausted_with_reserve(TYPE_INFO_STACK_RESERVE) {
                    return Err(TypeInfoError::StackExhausted);
                }
                if current_depth > crate::MAX_TYPE_NESTING {
                    return Err(TypeInfoError::UnsupportedType(
                        "type nesting exceeds the compiler limit".into(),
                    ));
                }
                if let Some(id) = self.record_of(current_type, generation.target) {
                    break id;
                }
                let type_record = generation.construction.type_record(current_type);
                let Some(Type::Pointer { pointee, typed }) = type_record.as_deref() else {
                    break self.generate(generation, current_type, current_depth)?;
                };

                let id = self.reserve_record(
                    generation.construction,
                    current_type,
                    generation.target,
                    None,
                )?;
                generation.active_records.push((id, current_type));
                pending.push((id, current_type, *typed));
                current_type = *pointee;
                current_depth += 1;
            };

            while let Some((id, pointer_type, typed)) = pending.pop() {
                let layout = type_layout(generation, pointer_type)?;
                child_info = self.finish_record(
                    pointer_type,
                    id,
                    Some(layout),
                    Description::anonymous(TypeInfoKind::Pointer, TypeInfoData::Pointer {
                        pointee: child_info,
                        typed,
                    }),
                )?;
                let completed = generation.active_records.pop();
                debug_assert_eq!(completed, Some((id, pointer_type)));
            }

            Ok(child_info)
        })();
        if result.is_err() {
            self.truncate(start_len);
            generation.active_records.truncate(start_active_records);
        }
        result
    }

    #[inline(never)]
    fn generate_record(
        &mut self,
        generation: &mut Generation<'_, '_>,
        type_id: TypeId,
        ty: &Type,
        depth: usize,
        id: TypeInfoId,
    ) -> Result<TypeInfoId, TypeInfoError> {
        if let Type::Aggregate {
            definition,
            arguments,
        } = ty
        {
            // Reading the whole aggregate would pin a constructor's nominal
            // shell and prevent its pending Shape from arriving.
            if let Some(shape) = generation.constructor_shape(*definition) {
                let description = match shape {
                    super::TypeInfoConstructorShape::Struct => {
                        self.polymorph_source(generation, type_id, *definition, arguments, depth)?
                    },
                    super::TypeInfoConstructorShape::Enum => {
                        self.enum_constructor_source(generation, *definition, depth)?
                    },
                };
                return self.finish_record(type_id, id, None, description);
            }
            if arguments.is_empty()
                && let Some(record) = generation
                    .construction
                    .finalized_aggregate_record(*definition)
                && !record.source_complete
                && record.parameters.is_empty()
                && matches!(
                    record.key.kind,
                    AggregateKind::Struct
                        | AggregateKind::Union
                        | AggregateKind::Enum
                        | AggregateKind::EnumFlags
                )
            {
                let description = self.incomplete_aggregate(generation, *definition, depth)?;
                return self.finish_record(type_id, id, None, description);
            }
        } else if self.has_symbolic_layout(generation, ty)? {
            let description = match ty {
                Type::Parameter { .. } => {
                    Description::anonymous(TypeInfoKind::PolymorphicVariable, TypeInfoData::None)
                },
                // A binder-qualified dependent member is also a
                // descriptive symbolic Type_Info variable, with no layout.
                Type::DependentMember(_) => {
                    Description::anonymous(TypeInfoKind::PolymorphicVariable, TypeInfoData::None)
                },
                Type::FixedArraySymbolic { element, .. } => self.describe_array(
                    generation,
                    *element,
                    None,
                    TypeInfoArrayKind::Fixed,
                    depth,
                )?,
                Type::FixedArray { element, length } => self.describe_array(
                    generation,
                    *element,
                    Some(*length),
                    TypeInfoArrayKind::Fixed,
                    depth,
                )?,
                Type::Distinct {
                    name,
                    underlying,
                    variant_flags,
                    ..
                } => {
                    self.describe_distinct(generation, name, *underlying, *variant_flags, depth)?
                },
                _ => {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "type {ty:?} has no concrete layout or descriptive Type_Info form"
                    )));
                },
            };
            return self.finish_record(type_id, id, None, description);
        }
        let layout = type_layout(generation, type_id)?;
        let description = self.describe(generation, type_id, ty, &layout, depth)?;
        self.finish_record(type_id, id, Some(layout), description)
    }

    // Only fixed storage and variants inherit a child's lack of layout.
    // The root has already been read and aggregate roots classified. These
    // wrappers have exactly one child, so the type depth limit also bounds
    // cycles without allocating a visited set on every reflection record.
    fn has_symbolic_layout(
        &self,
        generation: &Generation<'_, '_>,
        root: &Type,
    ) -> Result<bool, TypeInfoError> {
        let mut current = root;
        let mut child;
        for _ in 0..crate::MAX_TYPE_NESTING {
            let next = match current {
                Type::FixedArray { element, .. } => *element,
                Type::Distinct { underlying, .. } => *underlying,
                _ => return self.symbolic_leaf(generation, current),
            };
            child = generation
                .construction
                .type_record(next)
                .ok_or(TypeInfoError::MissingType(next))?;
            current = child.as_ref();
        }
        if matches!(current, Type::FixedArray { .. } | Type::Distinct { .. }) {
            return Err(TypeInfoError::UnsupportedType(
                "type nesting exceeds the compiler limit".into(),
            ));
        }
        self.symbolic_leaf(generation, current)
    }

    fn symbolic_leaf(
        &self,
        generation: &Generation<'_, '_>,
        ty: &Type,
    ) -> Result<bool, TypeInfoError> {
        Ok(match ty {
            Type::Parameter { identity, name } => {
                if !generation.active_generic_parameters.contains(identity) {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "unowned generic variable `{name}` cannot be described"
                    )));
                }
                true
            },
            Type::DependentMember(member) => match member.base() {
                crate::DependentTypeMemberBase::Generic(generic) => {
                    if !generation.active_generic_parameters.contains(generic) {
                        return Err(TypeInfoError::UnsupportedType(format!(
                            "unowned dependent member `{}` cannot be described",
                            member.spelling()
                        )));
                    }
                    true
                },
                crate::DependentTypeMemberBase::Application(application) => {
                    // The selection depends on the receiver's arguments, not on
                    // whether the receiver itself has a concrete layout.
                    self.type_depends_on_binders(
                        generation,
                        *application,
                        &|identity| {
                            if generation.active_generic_parameters.contains(&identity) {
                                Ok(true)
                            } else {
                                Err(TypeInfoError::UnsupportedType(format!(
                                    "unowned dependent member `{}` cannot be described",
                                    member.spelling(),
                                )))
                            }
                        },
                        &mut BTreeSet::new(),
                    )?
                },
            },
            Type::FixedArraySymbolic {
                generic, extent, ..
            } if generic.is_some() || extent.has_binder() => {
                if generic
                    .iter()
                    .copied()
                    .chain(extent.binder_identities())
                    .any(|identity| !generation.active_generic_parameters.contains(&identity))
                {
                    return Err(TypeInfoError::UnsupportedType(
                        "unowned symbolic array extent cannot be described".into(),
                    ));
                }
                true
            },
            Type::Aggregate { definition, .. } => {
                generation.constructor_shape(*definition).is_some()
            },
            _ => false,
        })
    }

    fn declaration_depends_on_binders(
        &self,
        generation: &mut Generation<'_, '_>,
        declared: TypeId,
        depth: usize,
    ) -> Result<bool, TypeInfoError> {
        let applied = generation.application_type(declared, depth + 1)?;
        self.type_depends_on_binders(
            generation,
            applied,
            &|identity| Ok(generation.active_generic_parameters.contains(&identity)),
            &mut BTreeSet::new(),
        )
    }

    fn type_depends_on_binders(
        &self,
        generation: &Generation<'_, '_>,
        type_id: TypeId,
        binder: &impl Fn(crate::GenericParameterId) -> Result<bool, TypeInfoError>,
        seen: &mut BTreeSet<TypeId>,
    ) -> Result<bool, TypeInfoError> {
        // Dependency is the union over reachable binders. Visiting a shared
        // signature once suffices, even if several arguments refer to it.
        if !seen.insert(type_id) {
            return Ok(false);
        }
        let ty = generation
            .construction
            .type_record(type_id)
            .ok_or(TypeInfoError::MissingType(type_id))?;
        let dependent = match ty.as_ref() {
            Type::Parameter { identity, .. } => binder(*identity)?,
            Type::DependentMember(member) => match member.base() {
                crate::DependentTypeMemberBase::Generic(generic) => binder(*generic)?,
                crate::DependentTypeMemberBase::Application(application) => {
                    self.type_depends_on_binders(generation, *application, binder, seen)?
                },
            },
            Type::Pointer { pointee, .. }
            | Type::FixedArray {
                element: pointee, ..
            }
            | Type::ArrayView { element: pointee }
            | Type::ResizableArray { element: pointee } => {
                self.type_depends_on_binders(generation, *pointee, binder, seen)?
            },
            Type::FixedArraySymbolic {
                element,
                generic,
                extent,
                ..
            } => {
                let mut dependent = generic.map(binder).transpose()?.unwrap_or(false);
                for identity in extent.binder_identities() {
                    dependent |= binder(identity)?;
                }
                let element = self.type_depends_on_binders(generation, *element, binder, seen)?;
                dependent || element
            },
            Type::Distinct { underlying, .. } => {
                self.type_depends_on_binders(generation, *underlying, binder, seen)?
            },
            Type::Procedure {
                parameters,
                returns,
                ..
            } => {
                let mut result = false;
                for parameter in parameters {
                    result |=
                        self.type_depends_on_binders(generation, parameter.ty, binder, seen)?;
                }
                for ty in returns {
                    result |= self.type_depends_on_binders(generation, *ty, binder, seen)?;
                }
                result
            },
            Type::Aggregate { arguments, .. } => {
                let mut dependent = false;
                for argument in arguments {
                    let ty = match argument {
                        AggregateArgument::Type(ty) => Some(*ty),
                        AggregateArgument::TypePack(elements) => {
                            for &ty in elements {
                                dependent |=
                                    self.type_depends_on_binders(generation, ty, binder, seen)?;
                            }
                            None
                        },
                        AggregateArgument::Value(value) => match value.representation() {
                            crate::SubstitutionRepresentation::Type(ty) => Some(ty),
                            crate::SubstitutionRepresentation::Constant(constant) => generation
                                .construction
                                .constant_record(constant)
                                .and_then(|value| match value.as_ref() {
                                    ConstantValue::Type(ty) => Some(*ty),
                                    _ => None,
                                }),
                            crate::SubstitutionRepresentation::ProcedureLiteral(_)
                            | crate::SubstitutionRepresentation::Retained => {
                                Some(value.identity().ty)
                            },
                        },
                        AggregateArgument::Constant(ConstantValue::Type(ty)) => Some(*ty),
                        AggregateArgument::Constant(_) => None,
                        AggregateArgument::Unfilled { identity, .. } => {
                            if binder(*identity)? {
                                dependent = true;
                            }
                            None
                        },
                    };
                    if let Some(ty) = ty {
                        dependent |= self.type_depends_on_binders(generation, ty, binder, seen)?;
                    }
                }
                dependent
            },
            _ => false,
        };
        Ok(dependent)
    }

    // Publish a completed record only after its children have returned.
    #[inline(never)]
    fn finish_record(
        &mut self,
        type_id: TypeId,
        id: TypeInfoId,
        layout: Option<Layout>,
        description: Description,
    ) -> Result<TypeInfoId, TypeInfoError> {
        let Description {
            kind,
            name,
            notes,
            data,
        } = description;
        let index = id
            .interned_index()
            .ok_or(TypeInfoError::MissingType(type_id))? as usize;
        let info = Arc::make_mut(&mut self.infos)
            .get_mut(index)
            .ok_or(TypeInfoError::MissingType(type_id))?;
        info.kind = kind;
        info.size = match &layout {
            None => -1,
            Some(layout) => layout.size.cast_signed(),
        };
        info.align = layout.as_ref().map_or(1, |layout| layout.align);
        info.name = name;
        info.notes = notes;
        info.data = data;
        Ok(id)
    }

    fn member_info(
        &mut self,
        generation: &mut Generation<'_, '_>,
        definition: &AggregateDef,
        layout: Option<&Layout>,
        member: crate::FieldMemberRef<'_>,
        depth: usize,
    ) -> Result<TypeInfoMember, TypeInfoError> {
        // Type-valued cases refer to the descriptor even when the case type
        // is not otherwise used by the union's storage or its clients.
        if let Some(tag) = member.union_tag()
            && let Some(value) = generation.construction.constant_record(tag)
            && let crate::ConstantValue::Type(ty) = *value
        {
            let ty = generation.application_type(ty, depth + 1)?;
            self.generate(generation, ty, depth + 1)?;
        }
        let member_name = member.name();
        let member_type = member.ty().ok_or_else(|| {
            TypeInfoError::UnsupportedType(format!(
                "aggregate member `{}` has a type pending per-instance completion",
                member_name
            ))
        })?;
        let member_type = generation.application_type(member_type, depth + 1)?;
        let offset = layout.map_or(-1, |layout| {
            layout
                .field_for_member(member)
                .map_or(0, |field| field.offset.cast_signed())
        });
        let procedure_as_void_pointer = definition.type_info_policy.procedures_are_void_pointers
            && matches!(
                generation.construction.type_record(member_type).as_deref(),
                Some(Type::Procedure { .. })
            );
        let reflected_type = if procedure_as_void_pointer {
            Type::erased_pointer(|ty| generation.construction.intern_type(ty))
        } else {
            member_type
        };
        Ok(TypeInfoMember {
            name: if member_name.starts_with(jai_base::ANONYMOUS_FIELD_PREFIX) {
                "_".to_owned()
            } else {
                member_name.to_owned()
            },
            ty: self.generate(generation, reflected_type, depth + 1)?,
            identity: Some(member.identity()),
            offset_in_bytes: offset,
            notes: member.notes().to_vec(),
            flags: generation.flags(FlagSchema::StructMember, &[
                (
                    matches!(
                        member.exposure(),
                        crate::AggregateMemberExposure::As
                            | crate::AggregateMemberExposure::AsUsing { .. }
                    ),
                    "AS",
                ),
                (member.exposure().is_using(), "USING"),
                (
                    procedure_as_void_pointer,
                    "PROCEDURE_WITH_VOID_POINTER_TYPE_INFO",
                ),
                (member.layout().placement.is_overlay(), "OVERLAY"),
            ])?,
            offset_into_constant_storage: None,
        })
    }

    fn associated_member_info(
        &mut self,
        generation: &mut Generation<'_, '_>,
        definition: &AggregateDef,
        member: &crate::AggregateMemberRecord<crate::AggregateDeclaration>,
        demand: super::TypeInfoAssociatedDeclarationDemand,
        kind: crate::AssociatedDeclarationKind,
        depth: usize,
        storage_offset: &mut u64,
        storage: &mut Vec<TypeInfoConstantStorageEntry>,
    ) -> Result<TypeInfoMember, TypeInfoError> {
        let type_type = generation
            .construction
            .intern_type(Type::Primitive(PrimitiveType::Type));
        let inputs = generation.selected_inputs;
        let token_selection = match &member.source {
            crate::AggregateMemberSourceSite::TokenSource { file, .. } => {
                let instance = definition
                    .instance_state()
                    .map(crate::AggregateInstanceState::key);
                let key = super::TypeInfoAssociatedDeclarationKey::token(
                    member.identity,
                    *file,
                    instance,
                );
                inputs
                    .associated_declarations
                    .get(&key)
                    .map(|selected| (key, selected))
            },
            _ => {
                if let Some(key) = application_key(member) {
                    if let Some(selected) = inputs.associated_declarations.get(&key) {
                        Some((key, selected))
                    } else if definition.type_info_policy.procedures_are_void_pointers
                        && matches!(kind, crate::AssociatedDeclarationKind::Procedure {
                            token_header: None
                        })
                    {
                        // The bridge has neither a callable value nor a signature to
                        // expose. Do not select a method header merely to erase it.
                        let pointer =
                            Type::erased_pointer(|ty| generation.construction.intern_type(ty));
                        let info = self.generate(generation, pointer, depth + 1)?;
                        return Self::associated_member(generation, member, info, true, None);
                    } else {
                        return Err(missing_application_input(member));
                    }
                } else {
                    None
                }
            },
        };
        let mut procedure_selection = None;
        if let Some((key, selected)) = token_selection {
            if matches!(
                selected.value,
                TypeInfoAssociatedDeclarationValue::Procedure { .. }
            ) {
                procedure_selection = Some((key, selected.clone()));
            } else if kind.is_procedure() {
                return Err(TypeInfoError::UnsupportedType(format!(
                    "associated procedure `{}` has no selected procedure header",
                    member.name
                )));
            }
            generation.retain_associated_declaration(key, selected)?;
        }
        if let crate::AssociatedDeclarationKind::Procedure { token_header } = kind
            && procedure_selection.is_none()
        {
            let instance = definition
                .instance_state()
                .map(crate::AggregateInstanceState::key);
            let selection = match member.source.clone() {
                crate::AggregateMemberSourceSite::Source(source) => {
                    let selected = generation
                        .selected_inputs
                        .selected_for_demand(member.identity, source.clone(), instance, demand)
                        .map_err(|_| {
                            TypeInfoError::UnsupportedType(format!(
                                "associated procedure `{}` has multiple selected providers",
                                member.name
                            ))
                        })?;
                    let Some((selected, key)) = selected else {
                        let (_, aggregate_type) =
                            generation.active_records.last().copied().ok_or_else(|| {
                                TypeInfoError::UnsupportedType(
                                    "associated procedure was read outside a Type_Info record"
                                        .into(),
                                )
                            })?;
                        return Err(TypeInfoError::MissingSelectedAssociatedDeclaration(
                            Box::new(crate::MissingTypeInfoAssociatedDeclaration {
                                aggregate_type,
                                aggregate: definition.id,
                                member: member.identity,
                                demand,
                                source,
                                instance,
                            }),
                        ));
                    };
                    (key, selected.clone())
                },
                crate::AggregateMemberSourceSite::TokenSource { file, .. } => {
                    let key = super::TypeInfoAssociatedDeclarationKey::token(
                        member.identity,
                        file,
                        instance,
                    );
                    let ty = member.payload.ty.final_type().ok_or_else(|| {
                        TypeInfoError::UnsupportedType(format!(
                            "token procedure `{}` has no final type",
                            member.name
                        ))
                    })?;
                    let attributes = token_header.ok_or_else(|| {
                        TypeInfoError::UnsupportedType(format!(
                            "token procedure `{}` has no retained header attributes",
                            member.name
                        ))
                    })?;
                    let receipt = generation
                        .construction
                        .records()
                        .selected_values([ty], std::iter::empty())
                        .map_err(TypeInfoError::InvalidatedInputs)?;
                    let selected = super::SelectedTypeInfoDeclaration {
                        value: TypeInfoAssociatedDeclarationValue::Procedure {
                            ty,
                            value: None,
                            attributes,
                        },
                        constant_origin: None,
                        producer_receipt: None,
                        producer_data: None,
                        receipt,
                    };
                    (key, selected)
                },
                crate::AggregateMemberSourceSite::CompilerOwned { .. } => {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "associated procedure `{}` has no source identity",
                        member.name
                    )));
                },
            };
            let (key, selected) = selection;
            if !matches!(
                selected.value,
                TypeInfoAssociatedDeclarationValue::Procedure { .. }
            ) {
                return Err(TypeInfoError::UnsupportedType(format!(
                    "associated procedure `{}` has no selected procedure header",
                    member.name
                )));
            }
            generation.retain_associated_declaration(key, &selected)?;
            procedure_selection = Some((key, selected));
        }
        let (selected, constant_origin) = match member.payload.value {
            crate::AggregateDeclarationValue::NonConstant if kind.is_procedure() => {
                let Some((_, selected)) = &procedure_selection else {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "associated procedure `{}` has no selected declaration header",
                        member.name
                    )));
                };
                (selected.value, selected.constant_origin)
            },
            crate::AggregateDeclarationValue::NonConstant
                if demand == super::TypeInfoAssociatedDeclarationDemand::Description
                    && matches!(member.source, crate::AggregateMemberSourceSite::Source(_)) =>
            {
                (
                    TypeInfoAssociatedDeclarationValue::Descriptive {
                        value_type: type_type,
                        referred_type: None,
                    },
                    None,
                )
            },
            crate::AggregateDeclarationValue::NonConstant
                if !matches!(member.source, crate::AggregateMemberSourceSite::Source(_)) =>
            {
                if let Some((_, selected)) = &token_selection {
                    (selected.value, selected.constant_origin)
                } else {
                    (
                        TypeInfoAssociatedDeclarationValue::Type(
                            member.payload.ty.final_type().ok_or_else(|| {
                                TypeInfoError::UnsupportedType(format!(
                                    "associated declaration `{}` has no selected type",
                                    member.name
                                ))
                            })?,
                        ),
                        None,
                    )
                }
            },
            crate::AggregateDeclarationValue::Constant(constant) => {
                if let Some((_, selected)) = &procedure_selection {
                    (selected.value, selected.constant_origin)
                } else if let Some((_, selected)) = &token_selection {
                    (selected.value, selected.constant_origin)
                } else {
                    let value = generation
                        .construction
                        .constant_record(constant)
                        .ok_or_else(|| {
                            TypeInfoError::UnsupportedType(format!(
                                "associated constant `{}` has no selected value",
                                member.name
                            ))
                        })?;
                    match value.as_ref() {
                        ConstantValue::Type(type_id) => {
                            if self.declaration_depends_on_binders(generation, *type_id, depth)? {
                                (
                                    TypeInfoAssociatedDeclarationValue::Descriptive {
                                        value_type: type_type,
                                        referred_type: Some(*type_id),
                                    },
                                    None,
                                )
                            } else {
                                (TypeInfoAssociatedDeclarationValue::Type(*type_id), None)
                            }
                        },
                        ConstantValue::Error => {
                            return Err(TypeInfoError::UnsupportedType(format!(
                                "associated constant `{}` has no completed value",
                                member.name
                            )));
                        },
                        _ => (
                            TypeInfoAssociatedDeclarationValue::Constant {
                                ty: member.payload.ty.final_type().ok_or_else(|| {
                                    TypeInfoError::UnsupportedType(format!(
                                        "associated constant `{}` has no selected type",
                                        member.name
                                    ))
                                })?,
                                value: constant,
                            },
                            None,
                        ),
                    }
                }
            },
            crate::AggregateDeclarationValue::AwaitingOwner => {
                return Err(TypeInfoError::UnsupportedType(format!(
                    "associated declaration `{}` awaits its source owner",
                    member.name
                )));
            },
            crate::AggregateDeclarationValue::OwnedConstant
            | crate::AggregateDeclarationValue::NonConstant => {
                let crate::AggregateMemberSourceSite::Source(source) = member.source.clone() else {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "associated declaration `{}` has no source owner",
                        member.name
                    )));
                };
                let instance = definition
                    .instance_state()
                    .map(crate::AggregateInstanceState::key);
                let retained_procedure = procedure_selection.clone();
                let selected = if let Some((key, selected)) = retained_procedure.as_ref() {
                    Some((selected.clone(), *key))
                } else {
                    generation
                        .selected_inputs
                        .selected_for_demand(member.identity, source.clone(), instance, demand)
                        .map_err(|_| {
                            TypeInfoError::UnsupportedType(format!(
                                "associated declaration `{}` has multiple selected providers",
                                member.name
                            ))
                        })?
                        .map(|(selected, key)| (selected.clone(), key))
                };
                let Some((selected, key)) = selected else {
                    let (_, aggregate_type) =
                        generation.active_records.last().copied().ok_or_else(|| {
                            TypeInfoError::UnsupportedType(
                                "associated declaration was read outside a Type_Info record".into(),
                            )
                        })?;
                    return Err(TypeInfoError::MissingSelectedAssociatedDeclaration(
                        Box::new(crate::MissingTypeInfoAssociatedDeclaration {
                            aggregate_type,
                            aggregate: definition.id,
                            member: member.identity,
                            demand,
                            source,
                            instance,
                        }),
                    ));
                };
                let mut selected_for_graph = selected.clone();
                if let TypeInfoAssociatedDeclarationValue::Type(type_id) = selected.value
                    && self.declaration_depends_on_binders(generation, type_id, depth)?
                {
                    selected_for_graph.value = TypeInfoAssociatedDeclarationValue::Descriptive {
                        value_type: type_type,
                        referred_type: Some(type_id),
                    };
                }
                if retained_procedure.is_none() {
                    generation.retain_associated_declaration(key, &selected_for_graph)?;
                }
                if matches!(
                    selected_for_graph.value,
                    TypeInfoAssociatedDeclarationValue::Procedure { .. }
                ) {
                    procedure_selection = Some((key, selected_for_graph.clone()));
                }
                (selected_for_graph.value, selected_for_graph.constant_origin)
            },
        };
        let (member_type, constant_value, procedure_type_info) = match selected {
            TypeInfoAssociatedDeclarationValue::Type(type_id) => {
                let type_id = generation.application_type(type_id, depth + 1)?;
                (
                    type_type,
                    Some(TypeInfoConstant::Type(self.generate(
                        generation,
                        type_id,
                        depth + 1,
                    )?)),
                    None,
                )
            },
            TypeInfoAssociatedDeclarationValue::Descriptive { value_type, .. } => (
                generation.application_type(value_type, depth + 1)?,
                None,
                None,
            ),
            TypeInfoAssociatedDeclarationValue::Procedure {
                ty: original_ty,
                value,
                attributes,
            } => {
                let ty = generation.application_type(original_ty, depth + 1)?;
                let procedures_are_void_pointers =
                    definition.type_info_policy.procedures_are_void_pointers;
                let (key, selected) = procedure_selection.as_ref().ok_or_else(|| {
                    TypeInfoError::UnsupportedType(format!(
                        "associated procedure `{}` has no selected declaration header",
                        member.name
                    ))
                })?;
                let procedure_info = if procedures_are_void_pointers {
                    None
                } else {
                    Some(self.generate_associated_procedure_record(
                        generation,
                        ty,
                        *key,
                        selected,
                        attributes,
                        depth + 1,
                    )?)
                };
                let value = if attributes.compile_time_only
                    || attributes.polymorphic
                    || attributes.expand_only
                {
                    None
                } else {
                    value
                };
                let constant_value = if let Some(value) = value {
                    let value =
                        generation
                            .construction
                            .constant_record(value)
                            .ok_or_else(|| {
                                TypeInfoError::UnsupportedType(format!(
                                    "associated procedure `{}` has no selected value",
                                    member.name
                                ))
                            })?;
                    if !matches!(
                        value.as_ref(),
                        ConstantValue::Procedure {
                            ty: procedure_type,
                            ..
                        } if *procedure_type == ty
                    ) {
                        return Err(TypeInfoError::UnsupportedType(format!(
                            "associated procedure `{}` has no callable value",
                            member.name
                        )));
                    }
                    Some(TypeInfoConstant::Value(value.as_ref().clone()))
                } else if !(demand == super::TypeInfoAssociatedDeclarationDemand::Description
                    || attributes.compile_time_only
                    || attributes.polymorphic
                    || attributes.expand_only
                    || attributes.intrinsic
                    || procedure_selection.as_ref().is_some_and(|(key, _)| {
                        matches!(
                            key.provider,
                            super::TypeInfoAssociatedDeclarationProvider::Token { .. }
                        )
                    }))
                {
                    return Err(TypeInfoError::UnsupportedType(format!(
                        "associated procedure `{}` has no addressable callable value",
                        member.name
                    )));
                } else {
                    None
                };
                (ty, constant_value, procedure_info)
            },
            TypeInfoAssociatedDeclarationValue::Constant {
                ty: original_ty,
                value,
            } => {
                let ty = generation.application_type(original_ty, depth + 1)?;
                let value = generation
                    .construction
                    .constant_record(value)
                    .ok_or_else(|| {
                        TypeInfoError::UnsupportedType(format!(
                            "associated constant `{}` has no selected value",
                            member.name
                        ))
                    })?;
                match value.as_ref() {
                    ConstantValue::Type(type_id) => {
                        let type_id = generation.application_type(*type_id, depth + 1)?;
                        (
                            type_type,
                            Some(TypeInfoConstant::Type(self.generate(
                                generation,
                                type_id,
                                depth + 1,
                            )?)),
                            None,
                        )
                    },
                    ConstantValue::Error => {
                        return Err(TypeInfoError::UnsupportedType(format!(
                            "associated constant `{}` has no completed value",
                            member.name
                        )));
                    },
                    value => {
                        let projection = Self::project_associated_constant_storage(
                            generation.construction,
                            ty,
                            value,
                            constant_origin,
                            generation.target,
                        )
                        .map_err(|error| {
                            TypeInfoError::AssociatedConstantStorage(Box::new(
                                crate::TypeInfoAssociatedStorageError {
                                    source: member.source.clone(),
                                    member: member.identity,
                                    name: member.name.clone(),
                                    reason: error.to_string(),
                                },
                            ))
                        })?;
                        (
                            projection.ty,
                            Some(TypeInfoConstant::Value(projection.value)),
                            None,
                        )
                    },
                }
            },
        };
        let procedure_as_void_pointer = definition.type_info_policy.procedures_are_void_pointers
            && matches!(
                generation.construction.type_record(member_type).as_deref(),
                Some(Type::Procedure { .. })
            );
        let reflected_type = if procedure_as_void_pointer {
            Type::erased_pointer(|ty| generation.construction.intern_type(ty))
        } else {
            member_type
        };
        let reflected_type_info = if procedure_as_void_pointer {
            self.generate(generation, reflected_type, depth + 1)?
        } else if let Some(procedure_type_info) = procedure_type_info {
            procedure_type_info
        } else {
            self.generate(generation, reflected_type, depth + 1)?
        };
        let offset_into_constant_storage = constant_value
            .map(|value| {
                Self::append_constant_storage(
                    generation,
                    member_type,
                    reflected_type_info,
                    value,
                    storage_offset,
                    storage,
                )
            })
            .transpose()?;
        Self::associated_member(
            generation,
            member,
            reflected_type_info,
            procedure_as_void_pointer,
            offset_into_constant_storage,
        )
    }

    fn associated_member(
        generation: &mut Generation<'_, '_>,
        member: &crate::AggregateMemberRecord<crate::AggregateDeclaration>,
        reflected_type_info: TypeInfoId,
        procedure_as_void_pointer: bool,
        offset_into_constant_storage: Option<u64>,
    ) -> Result<TypeInfoMember, TypeInfoError> {
        Ok(TypeInfoMember {
            name: member.name.clone(),
            ty: reflected_type_info,
            identity: Some(member.identity),
            offset_in_bytes: -1,
            notes: member.notes.clone(),
            flags: generation.flags(FlagSchema::StructMember, &[
                (true, "CONSTANT"),
                (
                    procedure_as_void_pointer,
                    "PROCEDURE_WITH_VOID_POINTER_TYPE_INFO",
                ),
            ])?,
            offset_into_constant_storage,
        })
    }

    fn aggregate_info(
        &mut self,
        generation: &mut Generation<'_, '_>,
        source_type: TypeId,
        aggregate_id: AggregateId,
        arguments: &[AggregateArgument],
        layout: &Layout,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let definition = generation
            .construction
            .finalized_aggregate_record(aggregate_id)
            .ok_or_else(|| {
                TypeInfoError::MissingAggregate(format!(
                    "definition {} is not finalized",
                    aggregate_id.0
                ))
            })?;
        let kind = definition.key.kind;
        let name = definition.key.qualified_name.clone();
        // An instance's key is internal: the reference names an instance by
        // its template, and an aggregate declared without a name by nothing.
        let application = generation.applications.instances.get(&source_type);
        let template_id = application.map_or_else(
            || {
                generation
                    .construction
                    .aggregate_template(aggregate_id)
                    .unwrap_or(aggregate_id)
            },
            |&(id, _)| id,
        );
        let template = generation
            .construction
            .finalized_aggregate_record(template_id);
        let template_anonymous = template
            .as_ref()
            .map_or(definition.anonymous, |template| template.anonymous);
        let template_name = template
            .as_ref()
            .map_or(definition.key.qualified_name.as_str(), |template| {
                template.key.qualified_name.as_str()
            });
        let reflected_name =
            (!template_anonymous).then(|| crate::presentation_name(template_name).into_owned());
        match kind {
            AggregateKind::Struct | AggregateKind::Union => {
                // Use target-computed alignment when this type has a concrete
                // layout; the public record uses -1 when no such layout exists.
                let alignment = i32::try_from(layout.align).map_err(|_| {
                    TypeInfoError::UnsupportedType(format!(
                        "aggregate {name} alignment does not fit s32"
                    ))
                })?;
                if definition.type_info_policy.none {
                    let uninitialized = definition.source_complete
                        && generation.all_members_uninitialized(
                            &definition,
                            layout,
                            source_type,
                        )?;
                    return generation.memberless_struct(
                        &definition,
                        reflected_name,
                        alignment,
                        uninitialized,
                    );
                }
                // A tagged union reflects its tag as the first member.
                let tag = match definition.union_tag.as_ref() {
                    Some(tag) => Some(TypeInfoMember {
                        name: tag.name.clone(),
                        ty: self.generate(generation, tag.ty, depth + 1)?,
                        identity: None,
                        offset_in_bytes: layout
                            .fields
                            .iter()
                            .find(|field| field.name == tag.name)
                            .map_or(0, |field| field.offset.cast_signed()),
                        notes: Vec::new(),
                        flags: 0,
                        offset_into_constant_storage: None,
                    }),
                    None => None,
                };
                let source_arguments = application
                    .map(|(_, args)| args.as_slice())
                    .or_else(|| (!arguments.is_empty()).then_some(arguments));
                // Unfilled formals remain in `parameters`; bound slots move to
                // `specified_parameters`, with already-evaluated compile-time values unchanged.
                let (
                    parameters,
                    specified_parameters,
                    polymorph_source_struct,
                    mut constant_storage_size,
                    mut constant_storage,
                ) = match source_arguments {
                    Some(arguments) => {
                        let base_id = template_id;
                        let base = generation
                            .construction
                            .finalized_aggregate_record(base_id)
                            .ok_or_else(|| {
                                TypeInfoError::MissingAggregate(format!(
                                    "definition {} is not finalized",
                                    base_id.0
                                ))
                            })?;
                        let parameter_info = self.with_aggregate_bindings(
                            generation,
                            source_type,
                            &base,
                            arguments,
                            |this, generation| {
                                this.aggregate_parameter_info(
                                    generation,
                                    &base,
                                    Some(arguments),
                                    Some(source_type),
                                    depth,
                                )
                            },
                        )?;
                        let template_type = generation.construction.intern_type(Type::Aggregate {
                            definition: base_id,
                            arguments: Vec::new(),
                        });
                        let source_info = self.generate(generation, template_type, depth + 1)?;
                        (
                            parameter_info.parameters,
                            parameter_info.specified_parameters,
                            Some(source_info),
                            parameter_info.constant_storage_size,
                            parameter_info.constant_storage,
                        )
                    },
                    None => (Vec::new(), Vec::new(), None, 0, Vec::new()),
                };
                let mut associated_constant_storage_offset = constant_storage_size;
                let mut source_members = Vec::new();
                for member in definition
                    .body_members()
                    .map_err(|error| TypeInfoError::UnsupportedType(error.to_string()))?
                    .iter()
                {
                    let reflected = match member {
                        crate::AggregateBodyMemberRecord::TemplateField(member) => self
                            .member_info(
                                generation,
                                &definition,
                                Some(layout),
                                crate::FieldMemberRef::Template(member),
                                depth,
                            )?,
                        crate::AggregateBodyMemberRecord::ConcreteField(member) => self
                            .member_info(
                                generation,
                                &definition,
                                Some(layout),
                                crate::FieldMemberRef::Concrete(member),
                                depth,
                            )?,
                        crate::AggregateBodyMemberRecord::Associated { record, kind } => self
                            .associated_member_info(
                                generation,
                                &definition,
                                record,
                                super::TypeInfoAssociatedDeclarationDemand::Value,
                                *kind,
                                depth,
                                &mut associated_constant_storage_offset,
                                &mut constant_storage,
                            )?,
                    };
                    source_members.push(reflected);
                }
                constant_storage_size = associated_constant_storage_offset;
                let mut members = tag.into_iter().collect::<Vec<_>>();
                members.extend(source_members);
                let tagged_union_bindings = definition
                    .field_records()
                    .map_err(|error| TypeInfoError::UnsupportedType(error.to_string()))?
                    .iter()
                    .filter_map(|member| {
                        member
                            .union_tag()
                            .map(|constant| (member.identity(), constant))
                    })
                    .collect::<Vec<_>>();
                let textual_flags = generation.aggregate_textual_flags(&definition)?;
                let status_flags = generation.flags(FlagSchema::StructStatus, &[
                    // Incomplete is source state, never a Type_Info recursion shell.
                    (!definition.source_complete, "INCOMPLETE"),
                    (definition.lexically_local, "LOCAL"),
                ])?;
                // Unresolved formals and incomplete/opaque source definitions
                // have no ordinary instance-storage capability.
                let not_instantiable = !parameters.is_empty() || !definition.source_complete;
                // Templates and partial instances retain unresolved formal slots;
                // concrete instances expose their family only through the source pointer.
                let polymorphic = !parameters.is_empty();
                // Only a completed concrete default plan can assert that no
                // physical instance storage receives an initialization write.
                let all_members_uninitialized =
                    if parameters.is_empty() && definition.source_complete {
                        generation.all_members_uninitialized(&definition, layout, source_type)?
                    } else {
                        false
                    };
                let nontextual_flags = generation.flags(FlagSchema::StructNontextual, &[
                    (not_instantiable, "NOT_INSTANTIABLE"),
                    (all_members_uninitialized, "ALL_MEMBERS_UNINITIALIZED"),
                    (polymorphic, "POLYMORPHIC"),
                ])?;
                Ok(Description {
                    kind: TypeInfoKind::Struct,
                    name: reflected_name,
                    notes: definition.notes.clone(),
                    data: TypeInfoData::Struct {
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
                    },
                })
            },
            AggregateKind::Enum | AggregateKind::EnumFlags => {
                let underlying = definition
                    .underlying
                    .ok_or_else(|| TypeInfoError::MissingAggregate(name.clone()))?;
                let (names, values) = generation.enum_member_values(&definition, &name, false)?;
                let internal_type = self.generate(generation, underlying, depth + 1)?;
                // Only canonical source incompleteness publishes this bit.
                let status_flags = generation.flags(FlagSchema::EnumStatus, &[(
                    !definition.source_complete,
                    "INCOMPLETE",
                )])?;
                Ok(Description {
                    kind: if kind == AggregateKind::Enum {
                        TypeInfoKind::Enum
                    } else {
                        TypeInfoKind::EnumFlags
                    },
                    name: reflected_name,
                    notes: definition.notes.clone(),
                    data: TypeInfoData::Enum {
                        names,
                        values,
                        internal_type,
                        status_flags,
                        // Enum descriptors leave COMPLETE clear.
                        enum_type_flags: generation.flags(FlagSchema::EnumType, &[
                            (kind == AggregateKind::EnumFlags, "FLAGS"),
                            (definition.specified, "SPECIFIED"),
                        ])?,
                    },
                })
            },
            AggregateKind::Interface => Err(TypeInfoError::UnsupportedType(format!(
                "interface {name} has no runtime Type_Info layout"
            ))),
        }
    }
}

#[cfg(test)]
mod associated_constant_storage_tests {
    use jai_parse::NumberKind;
    use num_bigint::BigInt;

    use super::*;
    use crate::{FloatBits, FloatLiteral};

    #[test]
    fn descriptor_and_constant_storage_share_child_layouts() {
        let owner = crate::SemanticStoreOwner::new();
        let mut construction = owner.construction();
        let element = construction.intern_type(Type::Primitive(PrimitiveType::S64));
        let array = construction.intern_type(Type::FixedArray { element, length: 4 });
        let mut generation = Generation {
            construction: &mut construction,
            target: &TargetSpec::linux_x86_64(),
            layouts: LayoutStore::new(),
            selected_inputs: &Default::default(),
            applications: &Default::default(),
            used_inputs: BTreeMap::new(),
            active_records: Vec::new(),
            active_generic_parameters: Vec::new(),
            bindings: BTreeMap::new(),
        };
        assert_eq!(type_layout(&mut generation, array).unwrap().size, 32);
        assert_eq!(generation.layout(element).unwrap().size, 8);
        assert_eq!(generation.layouts.compute_visits, 2);
    }

    #[test]
    fn untyped_integer_origins_materialize_default_s64_values() {
        jai_base::run_on_compiler_stack(|| {
            let owner = crate::SemanticStoreOwner::new();
            let mut construction = owner.construction();
            let target = TargetSpec::linux_x86_64();
            let source_type = construction.intern_type(Type::UntypedInteger);
            let s64 = construction.intern_type(Type::Primitive(PrimitiveType::S64));

            for (value, origin, expected) in [
                (
                    BigInt::from(-37),
                    ConstantOrigin::Untyped,
                    BigInt::from(-37),
                ),
                (
                    (BigInt::from(1) << 63) - 1,
                    ConstantOrigin::Untyped,
                    (BigInt::from(1) << 63) - 1,
                ),
                (
                    BigInt::from(1) << 63,
                    ConstantOrigin::UntypedRadixInteger,
                    -(BigInt::from(1) << 63),
                ),
                (
                    BigInt::from(u64::MAX),
                    ConstantOrigin::UntypedBitwiseComplement,
                    BigInt::from(-1),
                ),
            ] {
                let projection = TypeInfoStore::project_associated_constant_storage(
                    &mut construction,
                    source_type,
                    &ConstantValue::Integer(value),
                    Some(origin),
                    &target,
                )
                .unwrap();
                assert_eq!(projection.ty, s64);
                assert_eq!(projection.value, ConstantValue::Integer(expected));
            }

            assert_eq!(
                TypeInfoStore::project_associated_constant_storage(
                    &mut construction,
                    source_type,
                    &ConstantValue::Integer(BigInt::from(1) << 63),
                    Some(ConstantOrigin::Untyped),
                    &target,
                ),
                Err(ConstantStorageProjectionError::ValueDoesNotFit),
                "decimal 2^63 must not be reclassified as a radix bit pattern",
            );
            assert_eq!(
                TypeInfoStore::project_associated_constant_storage(
                    &mut construction,
                    source_type,
                    &ConstantValue::Integer(BigInt::from(37)),
                    None,
                    &target,
                ),
                Err(ConstantStorageProjectionError::MissingOrigin),
                "missing source origin is not inferred from the integer bits",
            );
            assert_eq!(
                TypeInfoStore::project_associated_constant_storage(
                    &mut construction,
                    source_type,
                    &ConstantValue::Float(FloatLiteral {
                        lexeme: "1.0".into(),
                        kind: NumberKind::DecimalFloat,
                    }),
                    Some(ConstantOrigin::Untyped),
                    &target,
                ),
                Err(ConstantStorageProjectionError::UnsupportedSourceValue),
                "an untyped source/value kind mismatch is a distinct refusal",
            );
        });
    }

    #[test]
    fn untyped_float_uses_target_width_and_null_uses_typed_void_pointer() {
        jai_base::run_on_compiler_stack(|| {
            let owner = crate::SemanticStoreOwner::new();
            let mut construction = owner.construction();
            let target = TargetSpec::linux_x86_64();
            let float_source = construction.intern_type(Type::UntypedFloat);
            let float = ConstantValue::Float(FloatLiteral {
                lexeme: "1.1".into(),
                kind: NumberKind::DecimalFloat,
            });
            let projection = TypeInfoStore::project_associated_constant_storage(
                &mut construction,
                float_source,
                &float,
                Some(ConstantOrigin::Untyped),
                &target,
            )
            .unwrap();
            assert_eq!(
                construction.type_record(projection.ty).as_deref(),
                Some(&Type::Primitive(target.float_primitive())),
            );
            let ConstantValue::Float(value) = projection.value else {
                panic!("target float materialization");
            };
            assert_eq!(
                value.bit_pattern(),
                Ok(Some(FloatBits::F32(0x3F8C_CCCD))),
                "the target float is rounded once to IEEE binary32",
            );

            let null_type = construction.intern_type(Type::Null);
            let null = TypeInfoStore::project_associated_constant_storage(
                &mut construction,
                null_type,
                &ConstantValue::Null,
                None,
                &target,
            )
            .unwrap();
            let Type::Pointer { pointee, typed } =
                construction.type_record(null.ty).unwrap().as_ref().clone()
            else {
                panic!("null default type is a pointer");
            };
            assert!(typed);
            assert_eq!(
                construction.type_record(pointee).as_deref(),
                Some(&Type::Primitive(PrimitiveType::Void)),
            );
            assert_eq!(null.value, ConstantValue::Null);
        });
    }

    #[test]
    fn typed_and_nominal_constants_keep_their_source_type_and_value() {
        jai_base::run_on_compiler_stack(|| {
            let owner = crate::SemanticStoreOwner::new();
            let mut construction = owner.construction();
            let target = TargetSpec::linux_x86_64();
            let s128 = construction.intern_type(Type::Primitive(PrimitiveType::S128));
            let wide = ConstantValue::Integer(BigInt::from(1) << 100);
            let typed = TypeInfoStore::project_associated_constant_storage(
                &mut construction,
                s128,
                &wide,
                Some(ConstantOrigin::Typed),
                &target,
            )
            .unwrap();
            assert_eq!(typed.ty, s128);
            assert_eq!(typed.value, wide);

            let distinct = construction.intern_type(Type::Distinct {
                name: "Meters".into(),
                nominal_identity: crate::NominalDefinitionIdentity::fresh_private(),
                underlying: s128,
                variant_flags: 0,
            });
            let nominal_value = ConstantValue::Integer(BigInt::from(19));
            let nominal = TypeInfoStore::project_associated_constant_storage(
                &mut construction,
                distinct,
                &nominal_value,
                Some(ConstantOrigin::Typed),
                &target,
            )
            .unwrap();
            assert_eq!(nominal.ty, distinct);
            assert_eq!(nominal.value, nominal_value);

            let enum_type = construction.intern_type(Type::Aggregate {
                definition: crate::AggregateId(77),
                arguments: Vec::new(),
            });
            let enum_value = ConstantValue::Integer(BigInt::from(3));
            let enumeration = TypeInfoStore::project_associated_constant_storage(
                &mut construction,
                enum_type,
                &enum_value,
                Some(ConstantOrigin::Typed),
                &target,
            )
            .unwrap();
            assert_eq!(enumeration.ty, enum_type);
            assert_eq!(enumeration.value, enum_value);

            let f64_type = construction.intern_type(Type::Primitive(PrimitiveType::F64));
            let explicit_float = ConstantValue::Float(FloatLiteral {
                lexeme: "1.25".into(),
                kind: NumberKind::DecimalFloat,
            });
            let explicit_float_projection = TypeInfoStore::project_associated_constant_storage(
                &mut construction,
                f64_type,
                &explicit_float,
                Some(ConstantOrigin::Typed),
                &target,
            )
            .unwrap();
            assert_eq!(explicit_float_projection.ty, f64_type);
            assert_eq!(explicit_float_projection.value, explicit_float);
        });
    }
}

mod descriptions;
mod initialization;

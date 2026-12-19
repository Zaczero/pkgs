//! Aggregate instance lookup and source-owned type identity projections.

use std::collections::BTreeSet;

use jai_base::TextRange;

use super::{
    AggregateArgument, AggregateDef, AggregateId, AggregateInstanceKey, AggregateSourceId,
    AggregateStore,
};
use crate::{
    ConstId, ConstantInterner, ConstantValue, SemanticFingerprint, Substitution, SubstitutionKey,
    SubstitutionValue, Type, TypeId, TypeInterner,
};

/// Feed an exact local typed key into a lookup projection. The key itself remains
/// retained in the context and participates in full comparison after lookup.
fn hash_context_input(hash: &mut blake3::Hasher, value: &impl std::hash::Hash) {
    struct InputHasher<'a>(&'a mut blake3::Hasher);
    impl std::hash::Hasher for InputHasher<'_> {
        fn finish(&self) -> u64 {
            u64::from_le_bytes(self.0.finalize().as_bytes()[..8].try_into().unwrap())
        }
        fn write(&mut self, bytes: &[u8]) {
            self.0.update(bytes);
        }
    }
    std::hash::Hash::hash(value, &mut InputHasher(hash));
}

#[derive(Clone, Debug)]
pub struct CanonicalAggregateDefaultInputs {
    substitution: Substitution,
    parameter_types: Substitution,
    expected: Option<TypeId>,
    canonical: Vec<(SubstitutionKey, CanonicalSubstitutionValue)>,
    canonical_types: Vec<(SubstitutionKey, CanonicalSubstitutionValue)>,
    canonical_expected: Option<CanonicalSubstitutionValue>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CanonicalSubstitutionValue {
    Type {
        /// Equality is scoped to this canonical type store, not the digest.
        id: TypeId,
        projection: Vec<u8>,
    },
    Value(std::sync::Arc<crate::NormalizedValueKey>),
}

impl CanonicalAggregateDefaultInputs {
    pub fn substitution(&self) -> &Substitution {
        &self.substitution
    }

    pub fn expected(&self) -> Option<TypeId> {
        self.expected
    }

    pub fn parameter_types(&self) -> &Substitution {
        &self.parameter_types
    }
}

impl PartialEq for CanonicalAggregateDefaultInputs {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for CanonicalAggregateDefaultInputs {}

impl PartialOrd for CanonicalAggregateDefaultInputs {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CanonicalAggregateDefaultInputs {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (
            &self.canonical,
            &self.canonical_types,
            &self.canonical_expected,
        )
            .cmp(&(
                &other.canonical,
                &other.canonical_types,
                &other.canonical_expected,
            ))
    }
}

impl AggregateDef {
    /// Select a source-ordered argument's binder in this exact retained definition.
    /// This projection neither issues a binder nor selects a newer template.
    pub fn parameter_substitution_key(&self, ordinal: usize) -> Option<SubstitutionKey> {
        (ordinal < self.parameters.len())
            .then(|| aggregate_parameter_substitution_key(self, ordinal))
    }
    /// A source-owned nominal birth requires its real enclosing selection.
    /// Ownerless token provenance is presentation for a private definition,
    /// not an admitted lexical namespace.
    pub fn requires_source_context(&self) -> bool {
        self.source.is_some_and(|source| {
            !matches!(
                source.identity,
                crate::NominalDefinitionIdentity::Private(_)
            )
        })
    }
    /// Recover source-ordered arguments using this exact retained definition.
    /// No newer template or binder catalogue participates in the selection.
    pub fn arguments_from_substitution(
        &self,
        substitution: &Substitution,
    ) -> Option<Vec<AggregateArgument>> {
        if substitution.len() != self.parameters.len() {
            return None;
        }
        (0..self.parameters.len())
            .map(|ordinal| {
                Some(
                    match substitution.get(&aggregate_parameter_substitution_key(self, ordinal))? {
                        SubstitutionValue::Type(ty) => AggregateArgument::Type(ty),
                        SubstitutionValue::Value(value) => AggregateArgument::Value(value),
                    },
                )
            })
            .collect()
    }
}

impl AggregateStore {
    pub fn canonical_aggregate_default_inputs(
        &self,
        substitution: Substitution,
        parameter_types: Substitution,
        expected: Option<TypeId>,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<CanonicalAggregateDefaultInputs> {
        if substitution.len() != parameter_types.len()
            || substitution.iter().any(|entry| {
                !matches!(
                    parameter_types.get(&entry.key),
                    Some(SubstitutionValue::Type(_))
                )
            })
        {
            return None;
        }
        let canonical = self.canonical_substitution(&substitution, types, constants)?;
        let canonical_types = self.canonical_substitution(&parameter_types, types, constants)?;
        let canonical_expected = match expected {
            Some(ty) => Some(self.canonical_substitution_value(
                &SubstitutionValue::Type(ty),
                types,
                constants,
            )?),
            None => None,
        };
        Some(CanonicalAggregateDefaultInputs {
            substitution,
            parameter_types,
            expected,
            canonical,
            canonical_types,
            canonical_expected,
        })
    }

    pub fn parameter_substitution_key(
        &self,
        base: AggregateId,
        ordinal: usize,
    ) -> Option<SubstitutionKey> {
        let definition = self.get(self.template(base))?;
        definition.parameter_substitution_key(ordinal)
    }

    /// Recover source-ordered arguments from this template's exact binder keys.
    /// Missing, additional or foreign binders are not a complete application.
    pub fn arguments_from_substitution(
        &self,
        base: AggregateId,
        substitution: &Substitution,
    ) -> Option<Vec<AggregateArgument>> {
        self.get(self.template(base))?
            .arguments_from_substitution(substitution)
    }

    /// Compute the local lookup projection for a typed substitution.
    /// Complete normalized keys still participate in collision comparison.
    pub fn substitution_fingerprint(
        &self,
        substitution: &Substitution,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<SemanticFingerprint> {
        let canonical = self.canonical_substitution(substitution, types, constants)?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-aggregate-substitution-v1\0");
        for (key, value) in canonical {
            match key {
                SubstitutionKey::Generic(identity) => {
                    hasher.update(b"generic\0");
                    hasher.update(&identity.0);
                },
                SubstitutionKey::Baked { owner, ordinal } => {
                    hasher.update(b"baked\0");
                    hasher.update(&owner.0);
                    hasher.update(&ordinal.to_le_bytes());
                },
            }
            match value {
                CanonicalSubstitutionValue::Type { projection, .. } => {
                    hasher.update(b"type\0");
                    canonical_bytes(&mut hasher, &projection);
                },
                CanonicalSubstitutionValue::Value(value) => {
                    hasher.update(b"value\0");
                    hasher.update(&value.local_fingerprint().0);
                },
            }
        }
        Some(SemanticFingerprint(*hasher.finalize().as_bytes()))
    }

    pub(crate) fn context_fingerprint(
        &self,
        context: &super::AggregateConstructionContext,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<SemanticFingerprint> {
        use super::{AggregateEnclosingContext, CapturedAggregateOwner};

        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-aggregate-construction-context-v1\0");
        hasher.update(
            &self
                .substitution_fingerprint(context.own_arguments(), types, constants)?
                .0,
        );

        let callable = |identity: &super::CapturedProcedureIdentity| {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"jai-captured-logical-procedure-v1\0");
            hash_context_input(&mut hasher, &identity.definition);
            let Some(selected) = identity.selected.specialization.as_ref() else {
                hasher.update(b"unspecialized\0");
                return Some(*hasher.finalize().as_bytes());
            };
            hasher.update(b"specialized\0");
            hasher.update(
                &self
                    .substitution_fingerprint(&selected.substitution, types, constants)?
                    .0,
            );
            for part in &selected.specialization {
                match part.slot {
                    crate::ProcedureSpecializationSlot::Generic(ordinal) => {
                        hasher.update(b"generic\0");
                        hasher.update(&ordinal.to_le_bytes());
                    },
                    crate::ProcedureSpecializationSlot::Baked(ordinal) => {
                        hasher.update(b"baked\0");
                        hasher.update(&ordinal.to_le_bytes());
                    },
                }
                match &part.value {
                    crate::ProcedureSpecializationValue::Type(ty) => {
                        hasher.update(b"type\0");
                        canonical_bytes(
                            &mut hasher,
                            &canonical_type_identity(
                                self,
                                types,
                                constants,
                                *ty,
                                &mut BTreeSet::new(),
                            )?,
                        );
                    },
                    crate::ProcedureSpecializationValue::Value(value) => {
                        hasher.update(b"value\0");
                        hasher.update(&value.local_fingerprint().0);
                    },
                }
            }
            Some(*hasher.finalize().as_bytes())
        };

        match context.enclosing() {
            AggregateEnclosingContext::ContextFree => {
                hasher.update(b"context-free\0");
            },
            AggregateEnclosingContext::Source(context) => {
                hasher.update(b"source\0");
                hash_context_input(&mut hasher, &context.universe());
                hash_context_input(&mut hasher, &context.scope());
                hash_context_input(&mut hasher, context.definition());
                for owner in context.owners() {
                    match owner {
                        CapturedAggregateOwner::Module { bindings } => {
                            hasher.update(b"module\0");
                            hash_context_input(&mut hasher, bindings.key());
                        },
                        CapturedAggregateOwner::Code {
                            lexical_scope,
                            bindings,
                        } => {
                            hasher.update(b"code\0");
                            hash_context_input(&mut hasher, lexical_scope);
                            hash_context_input(&mut hasher, &bindings.values);
                            hash_context_input(&mut hasher, &bindings.declaration_types);
                        },
                        CapturedAggregateOwner::Procedure {
                            selected,
                            procedure_literals,
                        } => {
                            hasher.update(b"procedure\0");
                            canonical_bytes(&mut hasher, &callable(selected)?);
                            for (key, literal) in procedure_literals {
                                match key {
                                    SubstitutionKey::Generic(identity) => {
                                        hasher.update(b"generic\0");
                                        hasher.update(&identity.0);
                                    },
                                    SubstitutionKey::Baked { owner, ordinal } => {
                                        hasher.update(b"baked\0");
                                        hasher.update(&owner.0);
                                        hasher.update(&ordinal.to_le_bytes());
                                    },
                                }
                                canonical_bytes(&mut hasher, &callable(literal)?);
                            }
                        },
                        CapturedAggregateOwner::Aggregate {
                            definition,
                            context,
                            ..
                        } => {
                            hasher.update(b"aggregate\0");
                            hash_context_input(&mut hasher, definition);
                            hasher.update(&self.context_fingerprint(context, types, constants)?.0);
                        },
                    }
                }
            },
        }
        Some(SemanticFingerprint(*hasher.finalize().as_bytes()))
    }

    pub fn instance_key_for_context(
        &self,
        base: AggregateId,
        context: &super::AggregateConstructionContext,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<AggregateInstanceKey> {
        let selected;
        let context = if let Some(original) = self.get(base)?.constructor_context() {
            selected = original
                .clone()
                .with_own_arguments(context.own_arguments().clone());
            &selected
        } else {
            context
        };
        let definition = self.get(self.template(base))?;
        let substitution = context.own_arguments();
        if !source_context_matches(definition, context) {
            return None;
        }
        if definition.parameters.len() != substitution.len()
            || (definition.requires_source_context() && context.source_context().is_none())
            || definition
                .parameters
                .iter()
                .enumerate()
                .any(|(ordinal, parameter)| {
                    substitution
                        .get(&aggregate_parameter_substitution_key(definition, ordinal))
                        .is_none()
                        || parameter.name.is_empty()
                })
        {
            return None;
        }
        Some(AggregateInstanceKey {
            template: self.template_identity(definition),
            substitution: self.context_fingerprint(context, types, constants)?,
        })
    }

    /// Lookup projection for unbound own declarations and a selected enclosing
    /// context. It cannot be used as a complete concrete-application key.
    pub(crate) fn constructor_key_for_context(
        &self,
        base: AggregateId,
        context: &super::AggregateConstructionContext,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<AggregateInstanceKey> {
        let definition = self.get(self.template(base))?;
        if definition.parameters.is_empty()
            || !context.own_arguments().is_empty()
            || !source_context_matches(definition, context)
            || context.source_context().is_none()
        {
            return None;
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"jai-unapplied-aggregate-constructor-v1\0");
        hash.update(&self.context_fingerprint(context, types, constants)?.0);
        Some(AggregateInstanceKey {
            template: self.template_identity(definition),
            substitution: SemanticFingerprint(*hash.finalize().as_bytes()),
        })
    }
}

fn source_context_matches(
    definition: &AggregateDef,
    context: &super::AggregateConstructionContext,
) -> bool {
    if let Some(source) = context.source_context()
        && let Some(AggregateSourceId {
            identity: crate::NominalDefinitionIdentity::Source(birth),
            ..
        }) = definition.source
        && (source.scope() != birth.source_scope()
            || source.definition().declaration() != birth.declaration()
            || source.definition().source_owner() != birth.source_scope().source_owner()
            || source.definition().file() != birth.source_scope().file())
    {
        return false;
    }
    true
}

impl AggregateStore {
    /// Compare actual canonical type/value inputs after their index projection.
    ///
    /// Returns `None` when either substitution cannot be canonicalized.
    pub fn same_instance_substitution(
        &self,
        left: &Substitution,
        right: &Substitution,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<bool> {
        let left = self.canonical_substitution(left, types, constants)?;
        let right = self.canonical_substitution(right, types, constants)?;
        Some(left == right)
    }

    /// Compare own semantic arguments and the full qualified enclosing context.
    /// Record compatibility is checked separately at store admission.
    pub fn same_instance_context(
        &self,
        left: &super::AggregateConstructionContext,
        right: &super::AggregateConstructionContext,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<bool> {
        Some(
            self.same_instance_substitution(
                left.own_arguments(),
                right.own_arguments(),
                types,
                constants,
            )? && left.enclosing() == right.enclosing(),
        )
    }

    /// Retain the original semantic match's proof for joint admission with a
    /// new request. Matching semantic values alone do not replace its records.
    pub(crate) fn original_instance_context(
        &self,
        base: AggregateId,
        context: &super::AggregateConstructionContext,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<std::sync::Arc<super::AggregateConstructionContext>> {
        let key = self.instance_key_for_context(base, context, types, constants)?;
        let template = self.template(base);
        self.instances
            .get(&key)?
            .iter()
            .find(|record| {
                self.get(record.id).is_some_and(|definition| {
                    definition.template == Some(template)
                        && !matches!(
                            definition.instance_state(),
                            Some(super::AggregateInstanceState::Constructor(_))
                        )
                }) && self.same_instance_context(&record.context, context, types, constants)
                    == Some(true)
            })
            .map(|record| std::sync::Arc::clone(&record.context))
    }

    pub(super) fn template_source(&self, definition: &AggregateDef) -> AggregateSourceId {
        if let Some(source) = definition.source {
            return source;
        }
        AggregateSourceId::with_identity(
            definition.key.source_fingerprint,
            TextRange::new(0, 0),
            crate::NominalDefinitionIdentity::Private(definition.allocation_identity),
        )
    }

    pub(super) fn template_identity(&self, definition: &AggregateDef) -> SemanticFingerprint {
        let source = self.template_source(definition);
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-aggregate-template-revision-v1\0");
        hasher.update(&source.identity.local_identity_bytes());
        hasher.update(&definition.source_body_fingerprint);
        SemanticFingerprint(*hasher.finalize().as_bytes())
    }

    pub(super) fn instance_suffix(
        &self,
        substitution: &Substitution,
        definition: &AggregateDef,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<String> {
        definition
            .parameters
            .iter()
            .enumerate()
            .map(|(ordinal, _)| {
                let value =
                    substitution.get(&aggregate_parameter_substitution_key(definition, ordinal))?;
                match value {
                    SubstitutionValue::Type(ty) => {
                        let identity = canonical_type_identity(
                            self,
                            types,
                            constants,
                            ty,
                            &mut BTreeSet::new(),
                        )?;
                        Some(format!("t{}", jai_base::Hex::new(&identity)))
                    },
                    SubstitutionValue::Value(value) => {
                        // Internal instance names are not portable output identities.
                        let identity = value.identity().local_fingerprint();
                        Some(format!("v{}", jai_base::Hex::new(&identity.0)))
                    },
                }
            })
            .collect::<Option<Vec<_>>>()
            .map(|parts| parts.join(","))
    }

    fn canonical_substitution(
        &self,
        substitution: &Substitution,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<Vec<(SubstitutionKey, CanonicalSubstitutionValue)>> {
        substitution
            .iter()
            .map(|entry| {
                Some((
                    entry.key,
                    self.canonical_substitution_value(&entry.value, types, constants)?,
                ))
            })
            .collect()
    }

    fn canonical_substitution_value(
        &self,
        value: &SubstitutionValue,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<CanonicalSubstitutionValue> {
        match value {
            SubstitutionValue::Type(type_id) => {
                canonical_type_identity(self, types, constants, *type_id, &mut BTreeSet::new()).map(
                    |projection| CanonicalSubstitutionValue::Type {
                        id: *type_id,
                        projection,
                    },
                )
            },
            // A value that represents a type denotes that type, whichever way
            // the binding was admitted, so both share one instance identity.
            SubstitutionValue::Value(value) => match value.representation() {
                crate::SubstitutionRepresentation::Type(type_id) => {
                    canonical_type_identity(self, types, constants, type_id, &mut BTreeSet::new())
                        .map(|projection| CanonicalSubstitutionValue::Type {
                            id: type_id,
                            projection,
                        })
                },
                _ => Some(CanonicalSubstitutionValue::Value(std::sync::Arc::clone(
                    value.identity(),
                ))),
            },
        }
    }
}

pub(super) fn aggregate_parameter_substitution_key(
    definition: &AggregateDef,
    ordinal: usize,
) -> SubstitutionKey {
    if let Some(identity) = definition.parameters[ordinal].identity {
        return SubstitutionKey::Generic(identity);
    }
    let source = definition.source.unwrap_or_else(|| {
        AggregateSourceId::with_identity(
            definition.key.source_fingerprint,
            TextRange::new(0, 0),
            crate::NominalDefinitionIdentity::Private(definition.allocation_identity),
        )
    });
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-aggregate-parameter-v1\0");
    hasher.update(&source.identity.local_identity_bytes());
    hasher.update(&(ordinal as u32).to_le_bytes());
    SubstitutionKey::Generic(crate::GenericParameterId(*hasher.finalize().as_bytes()))
}

pub(super) fn instance_source(key: AggregateInstanceKey) -> AggregateSourceId {
    AggregateSourceId::with_identity(
        0,
        TextRange::new(0, 0),
        crate::NominalDefinitionIdentity::instantiation(key),
    )
}

fn canonical_bytes(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn canonical_type_identity(
    store: &AggregateStore,
    types: &TypeInterner,
    constants: &ConstantInterner,
    id: TypeId,
    visiting: &mut BTreeSet<TypeId>,
) -> Option<Vec<u8>> {
    if !visiting.insert(id) {
        return None;
    }
    let ty = types.get(id)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-aggregate-type-identity-v1\0");
    let result = match ty {
        Type::Error => {
            hasher.update(b"error");
            Some(())
        },
        Type::Null => {
            hasher.update(b"unknown");
            canonical_bytes(&mut hasher, b"null");
            hasher.update(&[0]);
            Some(())
        },
        Type::RecursiveAlias {
            declaration: crate::RecursivePointerAlias { identity, .. },
            ..
        } => {
            hasher.update(b"recursive-alias");
            canonical_bytes(
                &mut hasher,
                &crate::NominalDefinitionIdentity::Source(*identity).local_identity_bytes(),
            );
            Some(())
        },
        Type::Parameter { identity, .. } => {
            hasher.update(b"parameter");
            hasher.update(&identity.0);
            Some(())
        },
        Type::Unknown { name } => {
            hasher.update(b"unknown");
            canonical_bytes(&mut hasher, name.as_bytes());
            Some(())
        },
        Type::DependentMember(member) => {
            hasher.update(b"dependent-member");
            match member.base() {
                crate::DependentTypeMemberBase::Generic(generic) => {
                    hasher.update(&[0]);
                    hasher.update(&generic.0);
                },
                crate::DependentTypeMemberBase::Application(application) => {
                    hasher.update(&[1]);
                    let child =
                        canonical_type_identity(store, types, constants, *application, visiting)?;
                    canonical_bytes(&mut hasher, &child);
                },
            }
            canonical_bytes(&mut hasher, member.base_name().as_bytes());
            for name in member.members() {
                canonical_bytes(&mut hasher, name.as_bytes());
            }
            Some(())
        },
        Type::UntypedInteger => {
            hasher.update(b"untyped-integer");
            Some(())
        },
        Type::UntypedFloat => {
            hasher.update(b"untyped-float");
            Some(())
        },
        Type::Primitive(primitive) => {
            hasher.update(b"primitive");
            hasher.update(&[*primitive as u8]);
            Some(())
        },
        Type::Pointer { pointee, typed } => {
            hasher.update(b"pointer");
            hasher.update(&[*typed as u8]);
            let child = canonical_type_identity(store, types, constants, *pointee, visiting)?;
            canonical_bytes(&mut hasher, &child);
            Some(())
        },
        Type::FixedArray { element, length } => {
            hasher.update(b"fixed-array");
            hasher.update(&length.to_le_bytes());
            let child = canonical_type_identity(store, types, constants, *element, visiting)?;
            canonical_bytes(&mut hasher, &child);
            Some(())
        },
        Type::FixedArraySymbolic {
            element,
            length,
            generic,
            extent,
        } => {
            hasher.update(b"fixed-array-symbolic");
            canonical_bytes(&mut hasher, length.as_bytes());
            hasher.update(&[generic.is_some() as u8]);
            if let Some(generic) = generic {
                hasher.update(&generic.0);
            }
            extent.feed_canonical_fingerprint(&mut hasher, constants);
            let child = canonical_type_identity(store, types, constants, *element, visiting)?;
            canonical_bytes(&mut hasher, &child);
            Some(())
        },
        Type::ArrayView { element } => {
            hasher.update(b"array-view");
            let child = canonical_type_identity(store, types, constants, *element, visiting)?;
            canonical_bytes(&mut hasher, &child);
            Some(())
        },
        Type::ResizableArray { element } => {
            hasher.update(b"resizable-array");
            let child = canonical_type_identity(store, types, constants, *element, visiting)?;
            canonical_bytes(&mut hasher, &child);
            Some(())
        },
        Type::Aggregate {
            definition,
            arguments,
        } => {
            hasher.update(b"aggregate");
            let definition = store.get(*definition)?;
            hasher.update(&store.template_identity(definition).0);
            hasher.update(&(arguments.len() as u64).to_le_bytes());
            for argument in arguments {
                match argument {
                    AggregateArgument::Type(type_id) => {
                        hasher.update(b"type");
                        let child =
                            canonical_type_identity(store, types, constants, *type_id, visiting)?;
                        canonical_bytes(&mut hasher, &child);
                    },
                    AggregateArgument::TypePack(elements) => {
                        hasher.update(b"type-pack");
                        hasher.update(&(elements.len() as u64).to_le_bytes());
                        for &ty in elements {
                            let child =
                                canonical_type_identity(store, types, constants, ty, visiting)?;
                            canonical_bytes(&mut hasher, &child);
                        }
                    },
                    AggregateArgument::Value(value) => {
                        hasher.update(b"normalized-value");
                        canonical_bytes(&mut hasher, &value.identity().local_fingerprint().0);
                    },
                    AggregateArgument::Unfilled { identity, ordinal } => {
                        hasher.update(b"unfilled");
                        hasher.update(&identity.0);
                        hasher.update(&ordinal.to_le_bytes());
                    },
                    AggregateArgument::Constant(value) => {
                        hasher.update(b"constant");
                        let child = canonical_constant_value_identity(
                            store,
                            types,
                            constants,
                            value,
                            &mut BTreeSet::new(),
                        )?;
                        canonical_bytes(&mut hasher, &child);
                    },
                }
            }
            Some(())
        },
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
        } => {
            hasher.update(b"procedure");
            hasher.update(&[
                *calling_convention as u8,
                directives.identity_flags(*context),
            ]);
            hasher.update(
                &variadic_parameter
                    .map(|index| index as u64)
                    .unwrap_or(u64::MAX)
                    .to_le_bytes(),
            );
            hasher.update(&(parameters.len() as u64).to_le_bytes());
            for parameter in parameters {
                hasher.update(&[
                    parameter.name.is_some() as u8,
                    parameter.has_default() as u8,
                    parameter.using as u8,
                    parameter.policy as u8,
                ]);
                if let Some(name) = &parameter.name {
                    canonical_bytes(&mut hasher, name.as_bytes());
                }
                if let Some(source) = parameter.default_source {
                    canonical_bytes(&mut hasher, &source.persistent_identity_bytes()?);
                }
                let child =
                    canonical_type_identity(store, types, constants, parameter.ty, visiting)?;
                canonical_bytes(&mut hasher, &child);
            }
            hasher.update(&(returns.len() as u64).to_le_bytes());
            for (index, return_type) in returns.iter().enumerate() {
                let name = return_names.get(index).and_then(Option::as_ref);
                hasher.update(&[
                    name.is_some() as u8,
                    must_returns.get(index).copied().unwrap_or(false) as u8,
                ]);
                if let Some(name) = name {
                    canonical_bytes(&mut hasher, name.as_bytes());
                }
                let child =
                    canonical_type_identity(store, types, constants, *return_type, visiting)?;
                canonical_bytes(&mut hasher, &child);
            }
            for parameter in generic_parameters {
                canonical_bytes(&mut hasher, parameter.name.as_bytes());
                hasher.update(&[
                    parameter.compile_time as u8,
                    parameter.identity.is_some() as u8,
                    match parameter.default {
                        crate::GenericParameterDefault::Absent => 0,
                        crate::GenericParameterDefault::Pending => 1,
                        crate::GenericParameterDefault::Value(_) => 2,
                        crate::GenericParameterDefault::NormalizedValue(_) => 3,
                    },
                ]);
                if let Some(identity) = parameter.identity {
                    hasher.update(&identity.0);
                }
                if let Some(type_id) = parameter.ty {
                    let child =
                        canonical_type_identity(store, types, constants, type_id, visiting)?;
                    canonical_bytes(&mut hasher, &child);
                }
                match &parameter.restriction {
                    Some(crate::GenericRestriction::Subtype { name }) => {
                        hasher.update(b"subtype-restriction");
                        canonical_bytes(&mut hasher, name.as_bytes());
                    },
                    Some(crate::GenericRestriction::Interface { name }) => {
                        hasher.update(b"interface-restriction");
                        canonical_bytes(&mut hasher, name.as_bytes());
                    },
                    Some(crate::GenericRestriction::AnonymousStruct { name }) => {
                        hasher.update(b"anonymous-struct-restriction");
                        canonical_bytes(&mut hasher, name.as_bytes());
                    },
                    Some(crate::GenericRestriction::TypeSet {
                        name,
                        types: allowed,
                    }) => {
                        hasher.update(b"type-set-restriction");
                        canonical_bytes(&mut hasher, name.as_bytes());
                        hasher.update(&(allowed.len() as u64).to_le_bytes());
                        for type_id in allowed {
                            let child = canonical_type_identity(
                                store, types, constants, *type_id, visiting,
                            )?;
                            canonical_bytes(&mut hasher, &child);
                        }
                    },
                    None => {
                        hasher.update(b"no-restriction");
                    },
                }
                if let crate::GenericParameterDefault::Value(default) = &parameter.default {
                    let child =
                        canonical_type_identity(store, types, constants, default.ty, visiting)?;
                    canonical_bytes(&mut hasher, &child);
                    hasher.update(b"default-constant");
                    let child = canonical_constant_value_identity(
                        store,
                        types,
                        constants,
                        constants.get(default.value)?,
                        &mut BTreeSet::new(),
                    )?;
                    canonical_bytes(&mut hasher, &child);
                }
                if let crate::GenericParameterDefault::NormalizedValue(value) = &parameter.default {
                    hasher.update(b"normalized-default");
                    hasher.update(&value.identity().local_fingerprint().0);
                }
            }
            for specialization in specialization_key {
                hasher.update(&[match specialization.slot {
                    crate::ProcedureSpecializationSlot::Generic(_) => 0,
                    crate::ProcedureSpecializationSlot::Baked(_) => 1,
                }]);
                let slot = match specialization.slot {
                    crate::ProcedureSpecializationSlot::Generic(slot)
                    | crate::ProcedureSpecializationSlot::Baked(slot) => slot,
                };
                hasher.update(&slot.to_le_bytes());
                match &specialization.value {
                    crate::ProcedureSpecializationValue::Type(ty) => {
                        hasher.update(b"type");
                        let identity =
                            canonical_type_identity(store, types, constants, *ty, visiting)?;
                        canonical_bytes(&mut hasher, &identity);
                    },
                    crate::ProcedureSpecializationValue::Value(value) => {
                        hasher.update(b"normalized-value");
                        hasher.update(&value.local_fingerprint().0);
                    },
                }
            }
            Some(())
        },
        Type::Distinct {
            nominal_identity,
            underlying,
            variant_flags,
            ..
        } => {
            hasher.update(b"distinct");
            canonical_bytes(&mut hasher, &nominal_identity.local_identity_bytes());
            hasher.update(&variant_flags.to_le_bytes());
            let child = canonical_type_identity(store, types, constants, *underlying, visiting)?;
            canonical_bytes(&mut hasher, &child);
            Some(())
        },
    };
    visiting.remove(&id);
    result.map(|()| hasher.finalize().as_bytes().to_vec())
}

fn canonical_constant_identity(
    store: &AggregateStore,
    types: &TypeInterner,
    constants: &ConstantInterner,
    id: ConstId,
    visiting: &mut BTreeSet<ConstId>,
) -> Option<Vec<u8>> {
    if !visiting.insert(id) {
        return None;
    }
    let result = constants.get(id).and_then(|value| {
        canonical_constant_value_identity(store, types, constants, value, visiting)
    });
    visiting.remove(&id);
    result
}

fn canonical_constant_value_identity(
    store: &AggregateStore,
    types: &TypeInterner,
    constants: &ConstantInterner,
    value: &ConstantValue,
    visiting: &mut BTreeSet<ConstId>,
) -> Option<Vec<u8>> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-aggregate-constant-identity-v1\0");
    let result = match value {
        ConstantValue::Error => {
            hasher.update(b"error");
            Some(())
        },

        ConstantValue::Bool(value) => {
            hasher.update(b"bool");
            hasher.update(&[*value as u8]);
            Some(())
        },
        ConstantValue::Integer(value) => {
            hasher.update(b"integer");
            canonical_bytes(&mut hasher, &value.to_signed_bytes_le());
            Some(())
        },
        ConstantValue::Float(value) => {
            hasher.update(b"float");
            canonical_bytes(&mut hasher, &value.value_identity()?);
            Some(())
        },
        ConstantValue::String(value) => {
            hasher.update(b"string");
            canonical_bytes(&mut hasher, value);
            Some(())
        },
        ConstantValue::Character(value) => {
            hasher.update(b"character");
            hasher.update(&value.to_le_bytes());
            Some(())
        },
        ConstantValue::Null => {
            hasher.update(b"null");
            Some(())
        },
        ConstantValue::Type(type_id) => {
            hasher.update(b"type");
            let child =
                canonical_type_identity(store, types, constants, *type_id, &mut BTreeSet::new())?;
            canonical_bytes(&mut hasher, &child);
            Some(())
        },
        ConstantValue::DataPointer { target, addend } => {
            hasher.update(b"data-pointer");
            canonical_bytes(&mut hasher, target.as_bytes());
            canonical_bytes(&mut hasher, &addend.as_bigint().to_signed_bytes_le());
            Some(())
        },
        ConstantValue::AbsolutePointer { ty, address } => {
            hasher.update(b"absolute-pointer");
            let ty = canonical_type_identity(store, types, constants, *ty, &mut BTreeSet::new())?;
            canonical_bytes(&mut hasher, &ty);
            canonical_bytes(&mut hasher, &address.to_signed_bytes_le());
            Some(())
        },
        ConstantValue::Any { witness, payload } => {
            hasher.update(b"any");
            let witness =
                canonical_type_identity(store, types, constants, *witness, &mut BTreeSet::new())?;
            let payload = canonical_constant_identity(store, types, constants, *payload, visiting)?;
            canonical_bytes(&mut hasher, &witness);
            canonical_bytes(&mut hasher, &payload);
            Some(())
        },
        ConstantValue::Procedure {
            symbol,
            ty,
            callable,
        } => {
            hasher.update(b"procedure");
            canonical_bytes(&mut hasher, symbol.as_bytes());
            let ty = canonical_type_identity(store, types, constants, *ty, &mut BTreeSet::new())?;
            canonical_bytes(&mut hasher, &ty);
            let identity = callable.stable_fingerprint_bytes(
                |type_id| {
                    canonical_type_identity(store, types, constants, type_id, &mut BTreeSet::new())
                },
                |_| None,
            )?;
            canonical_bytes(&mut hasher, &identity);
            Some(())
        },
        ConstantValue::ProcedureAddress {
            symbol,
            ty,
            callable,
            callable_signature,
        } => {
            hasher.update(b"procedure-address");
            canonical_bytes(&mut hasher, symbol.as_bytes());
            let ty = canonical_type_identity(store, types, constants, *ty, &mut BTreeSet::new())?;
            canonical_bytes(&mut hasher, &ty);
            if let Some(signature) = callable_signature {
                hasher.update(&[1]);
                let signature = canonical_type_identity(
                    store,
                    types,
                    constants,
                    *signature,
                    &mut BTreeSet::new(),
                )?;
                canonical_bytes(&mut hasher, &signature);
            } else {
                hasher.update(&[0]);
            }
            let identity = callable.stable_fingerprint_bytes(
                |type_id| {
                    canonical_type_identity(store, types, constants, type_id, &mut BTreeSet::new())
                },
                |_| None,
            )?;
            canonical_bytes(&mut hasher, &identity);
            Some(())
        },
        ConstantValue::ArrayDescriptor {
            ty,
            data,
            count,
            capacity,
        } => {
            hasher.update(b"array-descriptor");
            let ty = canonical_type_identity(store, types, constants, *ty, &mut BTreeSet::new())?;
            let data = canonical_constant_identity(store, types, constants, *data, visiting)?;
            canonical_bytes(&mut hasher, &ty);
            canonical_bytes(&mut hasher, &data);
            canonical_bytes(&mut hasher, &count.to_signed_bytes_le());
            if let Some(capacity) = capacity {
                hasher.update(&[1]);
                canonical_bytes(&mut hasher, &capacity.to_signed_bytes_le());
            } else {
                hasher.update(&[0]);
            }
            Some(())
        },
        ConstantValue::Storage { ty, storage } => {
            hasher.update(b"storage");
            let ty = canonical_type_identity(store, types, constants, *ty, &mut BTreeSet::new())?;
            canonical_bytes(&mut hasher, &ty);
            hasher.update(&(storage.pieces().len() as u64).to_le_bytes());
            for piece in storage.pieces() {
                hasher.update(&piece.destination().to_le_bytes());
                canonical_bytes(
                    &mut hasher,
                    &canonical_type_identity(
                        store,
                        types,
                        constants,
                        piece.source_type(),
                        &mut BTreeSet::new(),
                    )?,
                );
                canonical_bytes(
                    &mut hasher,
                    &canonical_constant_identity(
                        store,
                        types,
                        constants,
                        piece.source(),
                        visiting,
                    )?,
                );
                hasher.update(&piece.source_offset().to_le_bytes());
                hasher.update(&piece.size().to_le_bytes());
            }
            Some(())
        },
        ConstantValue::Aggregate { ty, fields } => {
            hasher.update(b"aggregate");
            let ty = canonical_type_identity(store, types, constants, *ty, &mut BTreeSet::new())?;
            canonical_bytes(&mut hasher, &ty);
            hasher.update(&(fields.len() as u64).to_le_bytes());
            for (name, child) in fields {
                if let Some(name) = name {
                    hasher.update(&[1]);
                    canonical_bytes(&mut hasher, name.as_bytes());
                } else {
                    hasher.update(&[0]);
                }
                let child = canonical_constant_identity(store, types, constants, *child, visiting)?;
                canonical_bytes(&mut hasher, &child);
            }
            Some(())
        },
        ConstantValue::ArrayStorage {
            ty,
            fields,
            trailing_bytes,
        } => {
            hasher.update(b"array-storage");
            let ty = canonical_type_identity(store, types, constants, *ty, &mut BTreeSet::new())?;
            canonical_bytes(&mut hasher, &ty);
            hasher.update(&(fields.len() as u64).to_le_bytes());
            for (name, child) in fields {
                if let Some(name) = name {
                    hasher.update(&[1]);
                    canonical_bytes(&mut hasher, name.as_bytes());
                } else {
                    hasher.update(&[0]);
                }
                let child = canonical_constant_identity(store, types, constants, *child, visiting)?;
                canonical_bytes(&mut hasher, &child);
            }
            canonical_bytes(&mut hasher, trailing_bytes);
            Some(())
        },
        ConstantValue::TypeInfo { .. }
        | ConstantValue::Code { .. }
        | ConstantValue::CodeNode { .. } => None,
    };
    result.map(|()| hasher.finalize().as_bytes().to_vec())
}

#[cfg(test)]
mod default_input_tests {
    use super::*;

    #[test]
    fn default_input_identity_retains_semantic_values_when_interner_slots_are_reused() {
        let aggregates = AggregateStore::default();
        let mut types = TypeInterner::default();
        let constants = ConstantInterner::default();
        let element = types.intern(Type::Primitive(crate::PrimitiveType::S32));
        let checkpoint = types.len();
        let selected = types.intern(Type::FixedArray {
            element,
            length: 13,
        });
        let key =
            SubstitutionKey::Generic(crate::generic_parameter_identity([37; 32], &[], 0, "T"));
        let values = Substitution::new(vec![crate::SubstitutionEntry {
            key,
            value: SubstitutionValue::Type(selected),
        }])
        .unwrap();
        let parameter_types = Substitution::new(vec![crate::SubstitutionEntry {
            key,
            value: SubstitutionValue::Type(element),
        }])
        .unwrap();
        let original = aggregates
            .canonical_aggregate_default_inputs(
                values.clone(),
                parameter_types.clone(),
                Some(element),
                &types,
                &constants,
            )
            .unwrap();
        let same = aggregates
            .canonical_aggregate_default_inputs(
                values.clone(),
                parameter_types.clone(),
                Some(element),
                &types,
                &constants,
            )
            .unwrap();
        assert_eq!(original, same);
        types.truncate(checkpoint);
        assert_eq!(
            types.intern(Type::FixedArray {
                element,
                length: 29
            }),
            selected
        );
        let replacement = aggregates
            .canonical_aggregate_default_inputs(
                values,
                parameter_types,
                Some(element),
                &types,
                &constants,
            )
            .unwrap();
        assert_eq!(original.substitution(), replacement.substitution());
        assert_ne!(original, replacement);
    }
}

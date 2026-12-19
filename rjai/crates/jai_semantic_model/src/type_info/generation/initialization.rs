use super::*;

impl Generation<'_, '_> {
    /// The bits of Preload's flags enum `flags` for each named member whose
    /// condition holds. Flag values are whatever Preload declares; a record
    /// with no flag set never needs the declaration, and one that sets a flag
    /// without it is an error rather than a silently cleared bit.
    pub(super) fn flags(
        &mut self,
        flags: FlagSchema,
        set: &[(bool, &str)],
    ) -> Result<u64, TypeInfoError> {
        set.iter()
            .filter(|(present, _)| *present)
            .try_fold(0, |bits, (_, member)| Ok(bits | self.flag(flags, member)?))
    }

    fn flag(&mut self, flags: FlagSchema, member: &str) -> Result<u64, TypeInfoError> {
        let (owner_name, nested) = flags.declaration();
        let display = || match nested {
            Some(nested) => format!("{owner_name}.{nested}"),
            None => owner_name.to_owned(),
        };
        let missing = || TypeInfoError::MissingEnumValue(format!("{}.{member}", display()));
        let schema = |nested| TypeInfoError::MissingFlagSchema {
            declaration: owner_name,
            nested,
        };
        let definition = if let Some(nested_name) = nested {
            let owner = self
                .construction
                .find_canonical_aggregate(AggregateKind::Struct, owner_name)
                .ok_or_else(|| schema(None))?;
            let aggregate = self
                .construction
                .finalized_aggregate_record(owner)
                .ok_or_else(|| schema(None))?;
            let source_member = aggregate
                .associated_declaration_record_named(nested_name)
                .map_err(|error| TypeInfoError::UnsupportedType(error.to_string()))?;
            let instance = aggregate
                .instance_state()
                .map(crate::AggregateInstanceState::key);
            let selected = if let Some(source_member) = source_member {
                self.selected_associated_type(&aggregate, source_member, instance)?
            } else {
                None
            };
            let type_id = match selected {
                Some(type_id) => Some(type_id),
                None => self.construction.associated_type_member(owner, nested_name),
            };
            type_id.and_then(
                |type_id| match self.construction.type_record(type_id).as_deref() {
                    Some(Type::Aggregate { definition, .. }) => {
                        self.construction.finalized_aggregate_record(*definition)
                    },
                    _ => None,
                },
            )
        } else {
            self.construction
                .find_canonical_aggregate(AggregateKind::EnumFlags, owner_name)
                .and_then(|id| self.construction.finalized_aggregate_record(id))
        }
        .ok_or_else(|| schema(nested))?;
        match definition
            .enum_member_value(member)
            .ok()
            .flatten()
            .and_then(|value| self.construction.constant_record(value))
        {
            Some(value) => match value.as_ref() {
                ConstantValue::Integer(value) => u64::try_from(value).map_err(|_| missing()),
                _ => Err(missing()),
            },
            None => Err(missing()),
        }
    }

    pub(super) fn aggregate_textual_flags(
        &mut self,
        definition: &AggregateDef,
    ) -> Result<u64, TypeInfoError> {
        let kind = definition.key.kind;
        self.flags(FlagSchema::StructTextual, &[
            // FOREIGN follows an explicit foreign declaration fact only.
            (definition.foreign, "FOREIGN"),
            (kind == AggregateKind::Union, "UNION"),
            (definition.union_tag.is_some(), "UNION_IS_TAGGED"),
            (definition.no_padding, "NO_PADDING"),
            (definition.type_info_policy.none, "TYPE_INFO_NONE"),
            (
                definition.type_info_policy.no_size_complaint,
                "TYPE_INFO_NO_SIZE_COMPLAINT",
            ),
            (
                definition.type_info_policy.procedures_are_void_pointers,
                "TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS",
            ),
        ])
    }

    pub(super) fn all_members_uninitialized(
        &mut self,
        definition: &AggregateDef,
        layout: &Layout,
        source_type: TypeId,
    ) -> Result<bool, TypeInfoError> {
        let mut active = BTreeSet::from([source_type]);
        Ok(!self.aggregate_initialization_writes(definition, layout, &mut active, 0)?)
    }

    pub(super) fn aggregate_initialization_writes(
        &mut self,
        definition: &AggregateDef,
        layout: &Layout,
        active: &mut BTreeSet<TypeId>,
        depth: usize,
    ) -> Result<bool, TypeInfoError> {
        let fields = definition
            .field_records()
            .map_err(|error| TypeInfoError::UnsupportedType(error.to_string()))?;
        for member in fields.iter() {
            let name = member.name();
            let Some(field_layout) = layout.field_for_member(member) else {
                return Err(TypeInfoError::UnsupportedType(format!(
                    "aggregate member `{}` has no initialization layout",
                    name
                )));
            };
            let declared_default = member.has_declared_default();
            let per_instance = member.initialization_pending();
            let explicit_no_init = member.is_explicit_no_init();
            if matches!(field_layout.role, LayoutFieldRole::OverlayAlias { .. })
                && member.is_implicit_default()
            {
                continue;
            }
            let Some(field_layout) = self.layouts.get(field_layout.layout) else {
                return Err(TypeInfoError::UnsupportedType(format!(
                    "aggregate member `{}` has no stored initialization layout",
                    name
                )));
            };
            if field_layout.size == 0 || explicit_no_init {
                continue;
            }
            if declared_default {
                return Ok(true);
            }
            if per_instance {
                return Err(TypeInfoError::UnsupportedType(format!(
                    "aggregate member `{name}` has a pending default-initialization plan"
                )));
            }
            let member_type = member.ty().ok_or_else(|| {
                TypeInfoError::UnsupportedType(format!(
                    "aggregate member `{name}` has a pending type"
                ))
            })?;
            if self.type_default_initialization_writes(member_type, active, depth + 1)? {
                return Ok(true);
            }
        }
        if let Some(tag) = &definition.union_tag
            && self.type_default_initialization_writes(tag.ty, active, depth + 1)?
        {
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn type_default_initialization_writes(
        &mut self,
        type_id: TypeId,
        active: &mut BTreeSet<TypeId>,
        depth: usize,
    ) -> Result<bool, TypeInfoError> {
        if depth > crate::MAX_TYPE_NESTING {
            return Err(TypeInfoError::UnsupportedType(
                "default-initialization plan exceeds the type nesting limit".into(),
            ));
        }
        if !active.insert(type_id) {
            return Err(TypeInfoError::UnsupportedType(format!(
                "recursive default-initialization plan for {type_id:?}"
            )));
        }
        let result = (|| {
            let layout = type_layout(self, type_id)?;
            if layout.size == 0 {
                return Ok(false);
            }
            let ty = self
                .construction
                .type_record(type_id)
                .map(|ty| (*ty).clone())
                .ok_or(TypeInfoError::MissingType(type_id))?;
            match ty {
                Type::Aggregate { definition, .. } => {
                    let definition = self
                        .construction
                        .finalized_aggregate_record(definition)
                        .ok_or_else(|| {
                            TypeInfoError::MissingAggregate(format!("definition {}", definition.0))
                        })?;
                    match definition.key.kind {
                        AggregateKind::Struct | AggregateKind::Union => self
                            .aggregate_initialization_writes(
                                &definition,
                                &layout,
                                active,
                                depth + 1,
                            ),
                        AggregateKind::Enum | AggregateKind::EnumFlags => Ok(true),
                        AggregateKind::Interface => Err(TypeInfoError::UnsupportedType(format!(
                            "interface {} has no default-initialization layout",
                            definition.key.qualified_name
                        ))),
                    }
                },
                Type::Distinct { underlying, .. } => {
                    self.type_default_initialization_writes(underlying, active, depth + 1)
                },
                Type::FixedArray { element, length } => {
                    if length == 0 {
                        Ok(false)
                    } else {
                        self.type_default_initialization_writes(element, active, depth + 1)
                    }
                },
                Type::FixedArraySymbolic { .. } => Err(TypeInfoError::UnsupportedType(
                    "symbolic array has no concrete default-initialization plan".into(),
                )),
                _ => Ok(true),
            }
        })();
        active.remove(&type_id);
        result
    }
}

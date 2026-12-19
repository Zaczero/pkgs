use super::*;

#[derive(Clone, Debug, Default)]
pub(crate) struct AggregateFinalizationInputs {
    pub(crate) types: BTreeMap<TypeId, Arc<Type>>,
    pub(crate) constants: BTreeMap<crate::ConstId, Arc<ConstantValue>>,
    pub(crate) aggregates: BTreeMap<AggregateId, Arc<super::super::AggregateDef>>,
    pub(crate) structural_content: BTreeMap<AggregateId, crate::PublishedSourceMembers>,
    pub(crate) nominal: BTreeMap<AggregateId, NominalAggregateInput>,
    pub(crate) provisional_aggregates: BTreeSet<AggregateId>,
}

#[derive(Clone, Debug)]
pub(crate) enum NominalAggregateInput {
    Source(Arc<super::super::AggregateDef>),
    Other {
        key: super::super::AggregateKey,
        source: Option<super::super::AggregateSourceId>,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum SelectedAggregateRecord {
    Shape(Box<crate::SelectedMemberShape>),
    Content(crate::PublishedSourceMembers),
    Image(Arc<super::super::AggregateDef>),
    Pinned(Arc<super::super::AggregateDef>),
    Provisional(Arc<super::super::AggregateDef>),
}

#[derive(Clone, Copy)]
enum SelectedContentAuthority {
    Current,
    Legacy,
    Retained,
}

impl SelectedAggregateRecord {
    pub(crate) fn definition(&self) -> &Arc<super::super::AggregateDef> {
        match self {
            Self::Shape(shape) => shape.definition(),
            Self::Content(publication) => publication.definition(),
            Self::Image(definition) | Self::Pinned(definition) | Self::Provisional(definition) => {
                definition
            },
        }
    }
}

impl NominalAggregateInput {
    fn from_record(record: &Arc<super::super::AggregateDef>) -> Self {
        if record.source.is_some()
            && record.instance_state().is_none()
            && record.parameters.is_empty()
            && matches!(
                record.key.kind,
                super::super::AggregateKind::Struct | super::super::AggregateKind::Union
            )
        {
            Self::Source(Arc::clone(record))
        } else {
            Self::Other {
                key: record.key.clone(),
                source: record.source,
            }
        }
    }

    pub(crate) fn key(&self) -> &super::super::AggregateKey {
        match self {
            Self::Source(record) => &record.key,
            Self::Other { key, .. } => key,
        }
    }

    pub(crate) fn source(&self) -> Option<super::super::AggregateSourceId> {
        match self {
            Self::Source(record) => record.source,
            Self::Other { source, .. } => *source,
        }
    }

    pub(crate) fn identity(
        &self,
    ) -> (
        super::super::AggregateKey,
        Option<super::super::AggregateSourceId>,
    ) {
        (self.key().clone(), self.source())
    }

    pub(crate) fn matches_record(&self, record: &Arc<super::super::AggregateDef>) -> bool {
        *self == Self::from_record(record)
    }

    pub(crate) fn source_definition(&self) -> Option<&Arc<super::super::AggregateDef>> {
        match self {
            Self::Source(record) => Some(record),
            Self::Other { .. } => None,
        }
    }
}

impl PartialEq for NominalAggregateInput {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
            && self.source() == other.source()
            && match (self, other) {
                (Self::Source(left), Self::Source(right)) => {
                    left.source_body_fingerprint == right.source_body_fingerprint
                },
                (Self::Other { .. }, Self::Other { .. }) => true,
                _ => false,
            }
    }
}

impl Eq for NominalAggregateInput {}

#[derive(Clone, Copy)]
enum InputRoot {
    Type(TypeId),
    StructuralType(TypeId),
    NominalType(TypeId),
    Constant(crate::ConstId),
    NominalConstant(crate::ConstId),
    Aggregate(AggregateId),
    StructuralAggregate(AggregateId),
}

impl AggregateFinalizationInputs {
    pub(crate) fn same_records(&self, other: &Self) -> bool {
        self.nominal == other.nominal
            && self.provisional_aggregates == other.provisional_aggregates
            && self.structural_content.len() == other.structural_content.len()
            && self.structural_content.iter().all(|(id, content)| {
                other
                    .structural_content
                    .get(id)
                    .is_some_and(|other| other.same_publication(content))
            })
            && self.types.len() == other.types.len()
            && self.types.iter().all(|(id, record)| {
                other
                    .types
                    .get(id)
                    .is_some_and(|other| Arc::ptr_eq(record, other))
            })
            && self.constants.len() == other.constants.len()
            && self.constants.iter().all(|(id, record)| {
                other
                    .constants
                    .get(id)
                    .is_some_and(|other| Arc::ptr_eq(record, other))
            })
            && self.aggregates.len() == other.aggregates.len()
            && self.aggregates.iter().all(|(id, record)| {
                other
                    .aggregates
                    .get(id)
                    .is_some_and(|other| Arc::ptr_eq(record, other))
            })
    }

    pub(crate) fn capture(
        builder: &AggregateInstanceBuilder,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<Self, AggregateFinalizationInputReason> {
        let mut pending = Vec::new();
        // A Type argument names a nominal; it need not have members yet. A
        // field actually storing that Type by value is a separate content root.
        fn add_substitution_roots(substitution: &Substitution, pending: &mut Vec<InputRoot>) {
            for entry in substitution.iter() {
                pending.extend(entry.value.local_types().map(InputRoot::NominalType));
                pending.extend(entry.value.constant().map(InputRoot::Constant));
            }
        }
        add_substitution_roots(builder.own_arguments(), &mut pending);
        for receipt in builder.context.selected_inputs() {
            // The defining capture keeps value records and their nominal
            // identities alive. Seeing a Type in that capture (including the
            // unapplied constructor) does not require its member content.
            // Checked definition and substitution roots above/below still
            // demand their actual content, as do explicit full-record reads.
            pending.extend(receipt.type_ids().map(InputRoot::NominalType));
            pending.extend(receipt.constant_ids().map(InputRoot::NominalConstant));
            pending.extend(receipt.aggregate_ids().map(InputRoot::Aggregate));
        }
        if let Some(context) = builder.context.source_context() {
            for owner in context.owners() {
                match owner {
                    super::super::CapturedAggregateOwner::Procedure {
                        selected,
                        procedure_literals,
                    } => {
                        if let Some(specialization) = &selected.selected.specialization {
                            add_substitution_roots(&specialization.substitution, &mut pending);
                        }
                        for literal in procedure_literals.values() {
                            if let Some(specialization) = &literal.selected.specialization {
                                add_substitution_roots(&specialization.substitution, &mut pending);
                            }
                        }
                    },
                    super::super::CapturedAggregateOwner::Aggregate { context, .. } => {
                        add_substitution_roots(context.own_arguments(), &mut pending);
                    },
                    super::super::CapturedAggregateOwner::Module { bindings } => {
                        for input in bindings.converted_inputs() {
                            pending.extend(input.value().local_types().map(InputRoot::Type));
                            pending.extend(input.value().constant().map(InputRoot::Constant));
                        }
                    },
                    super::super::CapturedAggregateOwner::Code { bindings, .. } => {
                        pending.extend(
                            bindings
                                .declaration_types
                                .values()
                                .copied()
                                .map(InputRoot::Type),
                        );
                        for value in bindings.values.values() {
                            match value {
                                SubstitutionValue::Type(ty) => pending.push(InputRoot::Type(*ty)),
                                SubstitutionValue::Value(value) => {
                                    pending.extend(value.local_types().map(InputRoot::Type));
                                    pending.extend(value.constant().map(InputRoot::Constant));
                                },
                            }
                        }
                    },
                }
            }
        }
        Self::capture_records(
            &builder.definition,
            pending,
            &BTreeMap::new(),
            store,
            types,
            constants,
        )
    }

    pub(crate) fn capture_definition(
        definition: &super::super::AggregateDef,
        selected_aggregates: &BTreeMap<AggregateId, SelectedAggregateRecord>,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<Self, AggregateFinalizationInputReason> {
        Self::capture_records(
            definition,
            Vec::new(),
            selected_aggregates,
            store,
            types,
            constants,
        )
    }

    pub(crate) fn capture_source_definition(
        definition: &super::super::AggregateDef,
        selected_aggregates: &BTreeMap<AggregateId, SelectedAggregateRecord>,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
        structural: &BTreeSet<AggregateId>,
    ) -> Result<Self, AggregateFinalizationInputReason> {
        let mut pending = Vec::new();
        definition_roots(
            definition,
            &mut pending,
            constants,
            InputRoot::StructuralType,
        )?;
        Self::capture_roots(
            definition.id,
            pending,
            selected_aggregates,
            store,
            types,
            constants,
            structural,
        )
    }

    pub(crate) fn capture_member_type(
        definition: &super::super::AggregateDef,
        member: crate::AggregateMemberId,
        selected_aggregates: &BTreeMap<AggregateId, SelectedAggregateRecord>,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<Self, AggregateFinalizationInputReason> {
        let member = definition
            .field_member_by_identity(member)
            .ok()
            .flatten()
            .ok_or(AggregateFinalizationInputReason::MissingMemberType)?;
        let mut pending = Vec::new();
        pending.extend(member.ty().map(InputRoot::NominalType));
        Self::capture_roots(
            definition.id,
            pending,
            selected_aggregates,
            store,
            types,
            constants,
            &BTreeSet::new(),
        )
    }

    fn capture_records(
        definition: &super::super::AggregateDef,
        mut pending: Vec<InputRoot>,
        selected_aggregates: &BTreeMap<AggregateId, SelectedAggregateRecord>,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<Self, AggregateFinalizationInputReason> {
        definition_roots(definition, &mut pending, constants, InputRoot::Type)?;
        Self::capture_roots(
            definition.id,
            pending,
            selected_aggregates,
            store,
            types,
            constants,
            &BTreeSet::new(),
        )
    }

    fn capture_roots(
        aggregate_root: AggregateId,
        mut pending: Vec<InputRoot>,
        selected_aggregates: &BTreeMap<AggregateId, SelectedAggregateRecord>,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
        structural: &BTreeSet<AggregateId>,
    ) -> Result<Self, AggregateFinalizationInputReason> {
        let mut inputs = Self::default();
        let mut content_types = std::collections::BTreeSet::new();
        let mut structural_types = BTreeSet::new();
        let mut content_constants = std::collections::BTreeSet::new();
        while let Some(root) = pending.pop() {
            match root {
                InputRoot::Type(id)
                | InputRoot::StructuralType(id)
                | InputRoot::NominalType(id) => {
                    let content = matches!(root, InputRoot::Type(_));
                    let structural_type = matches!(root, InputRoot::StructuralType(_));
                    if if content {
                        !content_types.insert(id)
                    } else if structural_type {
                        content_types.contains(&id) || !structural_types.insert(id)
                    } else {
                        inputs.types.contains_key(&id)
                    } {
                        continue;
                    }
                    let child_type: fn(TypeId) -> InputRoot = if content {
                        InputRoot::Type
                    } else if structural_type {
                        InputRoot::StructuralType
                    } else {
                        InputRoot::NominalType
                    };
                    // Symbolic extents and actual value arguments remain
                    // value dependencies even on a declared-field path.
                    let value_inputs = content || structural_type;
                    let argument_type = if value_inputs {
                        InputRoot::Type
                    } else {
                        InputRoot::NominalType
                    };
                    let child_constant: fn(crate::ConstId) -> InputRoot = if value_inputs {
                        InputRoot::Constant
                    } else {
                        InputRoot::NominalConstant
                    };
                    let record = types
                        .get_shared(id)
                        .ok_or(AggregateFinalizationInputReason::InvalidMemberType)?;
                    pending.extend(record.embedded_storage_type().map(child_type));
                    match record.as_ref() {
                        Type::Pointer { pointee, .. }
                        | Type::ArrayView { element: pointee }
                        | Type::ResizableArray { element: pointee } => {
                            pending.push(InputRoot::NominalType(*pointee));
                        },
                        Type::FixedArray { .. } | Type::Distinct { .. } => {},
                        Type::FixedArraySymbolic { extent, .. } => {
                            constant_expression_roots(extent, &mut pending, value_inputs);
                        },
                        Type::Procedure {
                            parameters,
                            returns,
                            generic_parameters,
                            ..
                        } => {
                            // A stored procedure value contains no parameter or result
                            // storage. Its signature needs the types, not their current
                            // members. Call ABI and reflection select those separately.
                            pending.extend(
                                parameters
                                    .iter()
                                    .map(|parameter| InputRoot::NominalType(parameter.ty)),
                            );
                            pending.extend(returns.iter().copied().map(InputRoot::NominalType));
                            for parameter in generic_parameters {
                                pending.extend(parameter.ty.map(InputRoot::NominalType));
                                if let Some(crate::GenericRestriction::TypeSet { types, .. }) =
                                    &parameter.restriction
                                {
                                    pending
                                        .extend(types.iter().copied().map(InputRoot::NominalType));
                                }
                                if let crate::GenericParameterDefault::Value(default) =
                                    parameter.default
                                {
                                    pending.push(InputRoot::NominalType(default.ty));
                                    pending.push(child_constant(default.value));
                                }
                            }
                        },
                        Type::Aggregate {
                            definition: aggregate_id,
                            arguments,
                        } => {
                            let aggregate = selected_aggregates
                                .get(aggregate_id)
                                .map(|selected| Arc::clone(selected.definition()))
                                .or_else(|| store.get(*aggregate_id).cloned())
                                .ok_or(
                                    AggregateFinalizationInputReason::MissingReferencedAggregate,
                                )?;
                            inputs.nominal.insert(
                                *aggregate_id,
                                NominalAggregateInput::from_record(&aggregate),
                            );
                            if *aggregate_id != aggregate_root {
                                if content {
                                    pending.push(InputRoot::Aggregate(*aggregate_id));
                                } else if structural_type {
                                    pending.push(InputRoot::StructuralAggregate(*aggregate_id));
                                }
                            }
                            for argument in arguments {
                                pending.extend(argument.local_types().map(argument_type));
                                if let AggregateArgument::Value(value) = argument {
                                    pending.extend(value.constant().map(InputRoot::Constant));
                                } else if let AggregateArgument::Constant(value) = argument {
                                    constant_roots(value, &mut pending, value_inputs);
                                }
                            }
                        },
                        Type::Error => {
                            return Err(AggregateFinalizationInputReason::ErrorMemberType);
                        },
                        Type::Null
                        | Type::RecursiveAlias { .. }
                        | Type::Parameter { .. }
                        | Type::Unknown { .. }
                        | Type::UntypedInteger
                        | Type::UntypedFloat
                        | Type::Primitive(_) => {},
                        Type::DependentMember(member) => {
                            if let crate::DependentTypeMemberBase::Application(application) =
                                member.base()
                            {
                                pending.push(child_type(*application));
                            }
                        },
                    }
                    inputs.types.insert(id, record);
                },
                InputRoot::Constant(id) | InputRoot::NominalConstant(id) => {
                    let content = matches!(root, InputRoot::Constant(_));
                    if inputs.constants.contains_key(&id)
                        && (!content || content_constants.contains(&id))
                    {
                        continue;
                    }
                    if content {
                        content_constants.insert(id);
                    }
                    let record = constants
                        .get_shared(id)
                        .ok_or(AggregateFinalizationInputReason::MissingConstant)?;
                    if matches!(record.as_ref(), ConstantValue::Error) {
                        return Err(AggregateFinalizationInputReason::UnresolvedConstant);
                    }
                    constant_roots(&record, &mut pending, content);
                    inputs.constants.insert(id, record);
                },
                InputRoot::Aggregate(id) | InputRoot::StructuralAggregate(id) => {
                    if inputs.aggregates.contains_key(&id) {
                        continue;
                    }
                    if matches!(root, InputRoot::StructuralAggregate(_))
                        && structural.contains(&id)
                        && let Some(SelectedAggregateRecord::Content(content)) =
                            selected_aggregates.get(&id)
                    {
                        inputs
                            .structural_content
                            .entry(id)
                            .or_insert_with(|| content.clone());
                        continue;
                    }
                    // A default/value that reaches the same id consumes the
                    // stronger record even if the declared type visited first.
                    inputs.structural_content.remove(&id);
                    let record = if let Some(selected) = selected_aggregates.get(&id) {
                        Arc::clone(selected.definition())
                    } else {
                        store
                            .get_finalized(id)
                            .filter(|record| {
                                record.instance_state().is_some() || record.source_complete
                            })
                            .cloned()
                            .ok_or(AggregateFinalizationInputReason::MissingReferencedAggregate)?
                    };
                    if record.instance_state().is_none() && !record.source_complete {
                        return Err(AggregateFinalizationInputReason::MissingReferencedAggregate);
                    }
                    if matches!(
                        selected_aggregates.get(&id),
                        Some(SelectedAggregateRecord::Provisional(_))
                    ) {
                        inputs.provisional_aggregates.insert(id);
                    }
                    definition_roots(&record, &mut pending, constants, InputRoot::Type)?;
                    inputs.aggregates.insert(id, record);
                },
            }
        }
        Ok(inputs)
    }

    pub(crate) fn authenticate(
        &self,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<(), AggregateFinalizationInputReason> {
        self.authenticate_with_selected_aggregates(store, types, constants, &BTreeMap::new())
    }

    pub(crate) fn authenticate_with_selected_aggregates(
        &self,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
        source_content: &BTreeMap<AggregateId, SelectedAggregateRecord>,
    ) -> Result<(), AggregateFinalizationInputReason> {
        self.authenticate_with_content_authority(
            store,
            types,
            constants,
            source_content,
            SelectedContentAuthority::Legacy,
        )
    }

    pub(crate) fn authenticate_current_source_content(
        &self,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
        source_content: &BTreeMap<AggregateId, SelectedAggregateRecord>,
    ) -> Result<(), AggregateFinalizationInputReason> {
        self.authenticate_with_content_authority(
            store,
            types,
            constants,
            source_content,
            SelectedContentAuthority::Current,
        )
    }

    pub(crate) fn authenticate_retained_source_content(
        &self,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
        source_content: &BTreeMap<AggregateId, SelectedAggregateRecord>,
    ) -> Result<(), AggregateFinalizationInputReason> {
        self.authenticate_with_content_authority(
            store,
            types,
            constants,
            source_content,
            SelectedContentAuthority::Retained,
        )
    }

    fn authenticate_with_content_authority(
        &self,
        store: &AggregateStore,
        types: &TypeInterner,
        constants: &ConstantInterner,
        source_content: &BTreeMap<AggregateId, SelectedAggregateRecord>,
        authority: SelectedContentAuthority,
    ) -> Result<(), AggregateFinalizationInputReason> {
        if !self.structural_content.is_empty() {
            let mut visiting = jai_base::HashSet::default();
            for (&id, content) in &self.structural_content {
                if !store.retains_structural_content(content, &mut visiting) {
                    return Err(AggregateFinalizationInputReason::SelectedAggregateChanged(
                        id,
                    ));
                }
            }
        }
        for (id, expected) in &self.types {
            if types.get(*id) != Some(expected.as_ref()) {
                return Err(AggregateFinalizationInputReason::SelectedTypeChanged);
            }
        }
        for (id, expected) in &self.constants {
            if constants.get(*id) != Some(expected.as_ref()) {
                return Err(AggregateFinalizationInputReason::SelectedConstantChanged);
            }
        }
        for (id, input) in &self.nominal {
            if store
                .get(*id)
                .is_none_or(|actual| NominalAggregateInput::from_record(actual) != *input)
            {
                return Err(AggregateFinalizationInputReason::MissingReferencedAggregate);
            }
        }
        for (id, expected) in &self.aggregates {
            if let Some(selected) = source_content.get(id) {
                let selected_definition = selected.definition();
                if self.provisional_aggregates.contains(id)
                    && Arc::ptr_eq(selected_definition, expected)
                {
                    continue;
                }
                let selected_matches = match (authority, selected) {
                    (
                        SelectedContentAuthority::Current,
                        SelectedAggregateRecord::Content(publication),
                    ) => store.source_content(*id).is_some_and(|current| {
                        current.same_publication(publication)
                            && (Arc::ptr_eq(selected_definition, expected)
                                || !expected.source_complete
                                    && publication.proves_aggregate_transition(expected))
                    }),
                    (_, SelectedAggregateRecord::Shape(_)) => {
                        Arc::ptr_eq(selected_definition, expected)
                    },
                    (SelectedContentAuthority::Current, SelectedAggregateRecord::Image(_))
                    | (SelectedContentAuthority::Current, SelectedAggregateRecord::Pinned(_)) => {
                        Arc::ptr_eq(selected_definition, expected)
                    },
                    (
                        SelectedContentAuthority::Current,
                        SelectedAggregateRecord::Provisional(_),
                    ) => false,
                    (
                        SelectedContentAuthority::Retained,
                        SelectedAggregateRecord::Content(publication),
                    ) => {
                        Arc::ptr_eq(selected_definition, expected)
                            || !expected.source_complete
                                && publication.proves_aggregate_transition(expected)
                    },
                    (
                        SelectedContentAuthority::Retained,
                        SelectedAggregateRecord::Image(_)
                        | SelectedAggregateRecord::Pinned(_)
                        | SelectedAggregateRecord::Provisional(_),
                    ) => Arc::ptr_eq(selected_definition, expected),
                    (
                        SelectedContentAuthority::Legacy,
                        SelectedAggregateRecord::Content(publication),
                    ) => {
                        Arc::ptr_eq(selected_definition, expected)
                            || !expected.source_complete
                                && publication.proves_aggregate_transition(expected.as_ref())
                    },
                    (
                        SelectedContentAuthority::Legacy,
                        SelectedAggregateRecord::Image(_)
                        | SelectedAggregateRecord::Pinned(_)
                        | SelectedAggregateRecord::Provisional(_),
                    ) => Arc::ptr_eq(selected_definition, expected),
                };
                if selected_matches {
                    continue;
                }
                return Err(AggregateFinalizationInputReason::SelectedAggregateChanged(
                    *id,
                ));
            }
            let Some(actual) = store.get(*id) else {
                return Err(AggregateFinalizationInputReason::SelectedAggregateChanged(
                    *id,
                ));
            };
            if !Arc::ptr_eq(actual, expected) {
                return Err(AggregateFinalizationInputReason::SelectedAggregateChanged(
                    *id,
                ));
            }
        }
        Ok(())
    }
}

fn definition_roots(
    definition: &super::super::AggregateDef,
    pending: &mut Vec<InputRoot>,
    constants: &ConstantInterner,
    field_type: fn(TypeId) -> InputRoot,
) -> Result<(), AggregateFinalizationInputReason> {
    pending.extend(definition.underlying.map(InputRoot::Type));
    for parameter in &definition.parameters {
        pending.extend(parameter.ty.map(InputRoot::Type));
        if let Some(default) = parameter.default.resolved() {
            pending.push(InputRoot::Type(default.ty));
            pending.push(InputRoot::Constant(default.value));
        }
        if let Some(crate::GenericRestriction::TypeSet { types, .. }) = &parameter.restriction {
            pending.extend(types.iter().copied().map(InputRoot::Type));
        }
    }
    if matches!(
        definition.key.kind,
        crate::AggregateKind::Struct | crate::AggregateKind::Union
    ) {
        let fields = definition
            .field_records()
            .map_err(|_| AggregateFinalizationInputReason::PendingMemberProduct)?;
        for member in fields.iter() {
            pending.extend(member.ty().map(field_type));
            pending.extend(member.union_tag().map(InputRoot::Constant));
            match member {
                crate::FieldMemberRef::Template(record) => {
                    if let crate::FieldInitializationSpec::DeclaredDefault(value) =
                        record.payload.initialization
                    {
                        pending.push(InputRoot::Constant(value));
                    }
                },
                crate::FieldMemberRef::Concrete(record) => {
                    if let crate::FieldInitialization::DeclaredDefault(value) =
                        record.payload.initialization
                    {
                        pending.push(InputRoot::Constant(value));
                    }
                },
            }
        }
    }
    let associated = definition
        .associated_declarations()
        .map_err(|_| AggregateFinalizationInputReason::PendingMemberProduct)?;
    for associated in associated {
        if let Some(ty) = associated.payload.ty.final_type() {
            pending.push(match associated.payload.value {
                crate::AggregateDeclarationValue::NonConstant => InputRoot::NominalType(ty),
                crate::AggregateDeclarationValue::Constant(_)
                | crate::AggregateDeclarationValue::AwaitingOwner
                | crate::AggregateDeclarationValue::OwnedConstant => InputRoot::Type(ty),
            });
        }
        if let crate::AggregateDeclarationValue::Constant(value) = associated.payload.value {
            pending.push(InputRoot::Constant(value));
        }
    }
    let requirements = definition
        .interface_requirements()
        .map_err(|_| AggregateFinalizationInputReason::PendingMemberProduct)?;
    for requirement in requirements {
        pending.push(InputRoot::Type(requirement.payload.ty));
    }
    if matches!(
        definition.key.kind,
        super::super::AggregateKind::Enum | super::super::AggregateKind::EnumFlags
    ) {
        let members = definition.enum_members().map_err(|error| match error {
            crate::MemberProductUnavailable::Pending => {
                AggregateFinalizationInputReason::PendingEnumMembers
            },
            crate::MemberProductUnavailable::WrongKind => {
                AggregateFinalizationInputReason::InvalidEnumMemberValue
            },
        })?;
        for member in members.members() {
            let value = member.payload.value;
            match constants.get(value) {
                Some(ConstantValue::Integer(_)) => pending.push(InputRoot::Constant(value)),
                None => return Err(AggregateFinalizationInputReason::MissingConstant),
                Some(_) => return Err(AggregateFinalizationInputReason::InvalidEnumMemberValue),
            }
        }
    }
    if let Some(tag) = &definition.union_tag {
        if tag.default == crate::UnionTagSpec::AwaitingOwner {
            return Err(AggregateFinalizationInputReason::UnresolvedConstant);
        }
        pending.push(InputRoot::Type(tag.ty));
        pending.extend(tag.default.constant().map(InputRoot::Constant));
    }
    Ok(())
}

fn constant_roots(value: &ConstantValue, pending: &mut Vec<InputRoot>, content: bool) {
    let child_type: fn(TypeId) -> InputRoot = if content {
        InputRoot::Type
    } else {
        InputRoot::NominalType
    };
    let child_constant: fn(crate::ConstId) -> InputRoot = if content {
        InputRoot::Constant
    } else {
        InputRoot::NominalConstant
    };
    pending.extend(value.child_constants().map(child_constant));
    match value {
        ConstantValue::Type(ty)
        | ConstantValue::AbsolutePointer { ty, .. }
        | ConstantValue::Procedure { ty, .. }
        | ConstantValue::ProcedureAddress { ty, .. }
        | ConstantValue::ArrayDescriptor { ty, .. }
        | ConstantValue::ArrayStorage { ty, .. }
        | ConstantValue::Storage { ty, .. }
        | ConstantValue::Aggregate { ty, .. } => pending.push(child_type(*ty)),
        ConstantValue::Any { witness, .. } => pending.push(child_type(*witness)),
        ConstantValue::Error
        | ConstantValue::Bool(_)
        | ConstantValue::Integer(_)
        | ConstantValue::Float(_)
        | ConstantValue::String(_)
        | ConstantValue::Character(_)
        | ConstantValue::Null
        | ConstantValue::TypeInfo { .. }
        | ConstantValue::Code { .. }
        | ConstantValue::CodeNode { .. }
        | ConstantValue::DataPointer { .. } => {},
    }
}

fn constant_expression_roots(
    expression: &crate::ConstantExpression,
    pending: &mut Vec<InputRoot>,
    content: bool,
) {
    let child_constant: fn(crate::ConstId) -> InputRoot = if content {
        InputRoot::Constant
    } else {
        InputRoot::NominalConstant
    };
    let mut expressions = vec![expression];
    while let Some(expression) = expressions.pop() {
        match expression.kind() {
            crate::ConstantExpressionKind::Resolved(id) => pending.push(child_constant(*id)),
            crate::ConstantExpressionKind::Member { base, .. }
            | crate::ConstantExpressionKind::Prefix { value: base, .. }
            | crate::ConstantExpressionKind::NumericCast { value: base, .. }
            | crate::ConstantExpressionKind::WrappedInteger { value: base, .. } => {
                expressions.push(base)
            },
            crate::ConstantExpressionKind::Infix { left, right, .. } => {
                expressions.push(left);
                expressions.push(right);
            },
            crate::ConstantExpressionKind::Conditional {
                condition,
                then,
                otherwise,
            } => {
                expressions.push(condition);
                expressions.push(then);
                expressions.push(otherwise);
            },
            crate::ConstantExpressionKind::Literal(_)
            | crate::ConstantExpressionKind::LiteralBytes(_)
            | crate::ConstantExpressionKind::Name(_)
            | crate::ConstantExpressionKind::RuntimeValue(_)
            | crate::ConstantExpressionKind::RequiresExecution(_)
            | crate::ConstantExpressionKind::Binder(_) => {},
        }
    }
}

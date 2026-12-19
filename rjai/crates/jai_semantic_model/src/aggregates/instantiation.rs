//! Construction of concrete aggregate instances from a template and a typed substitution.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::instance_identity::{aggregate_parameter_substitution_key, instance_source};
use super::store::AggregateInstanceRecord;
use super::{
    AggregateArgument, AggregateDef, AggregateId, AggregateInstanceKey, AggregateInstanceState,
    AggregateKey, AggregateMemberId, AggregateStore, CompletedMembers, FieldMemberRecordError,
    FieldSpec, ResolvedField,
};
use crate::{
    ConstantInterner, ConstantValue, Substitution, SubstitutionEntry, SubstitutionValue, Type,
    TypeId, TypeInterner,
};
mod inputs;
pub(crate) use inputs::{AggregateFinalizationInputs, SelectedAggregateRecord};

#[derive(Clone, Debug)]
pub struct AggregateInstanceBuilder {
    id: AggregateId,
    key: AggregateInstanceKey,
    definition: AggregateDef,
    context: Arc<super::AggregateConstructionContext>,
    expected_shell: Arc<AggregateDef>,
    expected_template: Arc<AggregateDef>,
    helper_records: InstanceHelperRecords,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct InstanceHelperRecords {
    pub(crate) types: BTreeMap<TypeId, Arc<Type>>,
    pub(crate) constants: BTreeMap<crate::ConstId, Arc<ConstantValue>>,
}

impl AggregateInstanceBuilder {
    /// Continue the exact constructing shell through an authenticated
    /// source-member milestone. Only the store's publication owner calls this
    /// while retaining the original writer claim and transaction.
    pub(crate) fn continue_member_shell(&mut self, shell: Arc<AggregateDef>) {
        debug_assert_eq!(shell.id, self.id);
        debug_assert_eq!(shell.instance_context(), Some(self.context.as_ref()));
        self.expected_shell = shell;
    }

    /// Transfer already-checked member meaning into this original builder.
    /// The source draft carries nominal state for Namespace/Shape observations;
    /// finalization owns the sole transition to a finalized concrete record.
    pub(crate) fn adopt_checked_source_members(
        &mut self,
        definition: &AggregateDef,
    ) -> Result<(), AggregateFinalizationInputReason> {
        if definition.id != self.id
            || definition.key != self.expected_shell.key
            || definition.template != self.expected_shell.template
            || definition.instance_context() != Some(self.context.as_ref())
            || definition.instance_state() != Some(AggregateInstanceState::Constructing(self.key))
        {
            return Err(AggregateFinalizationInputReason::BuilderIdentityChanged);
        }
        let mut checked = definition.clone();
        checked.instance = None;
        checked.source_complete = false;
        if matches!(
            checked.key.kind,
            super::AggregateKind::Struct | super::AggregateKind::Union
        ) {
            let template = checked
                .template_fields()
                .map_err(|_| AggregateFinalizationInputReason::PendingMemberProduct)?;
            let fields = super::members::resolve_template_fields(template)
                .map_err(|_| AggregateFinalizationInputReason::PendingMemberProduct)?;
            checked.set_resolved_fields(fields);
        }
        self.definition = checked;
        Ok(())
    }

    pub(crate) fn helper_records(&self) -> &InstanceHelperRecords {
        &self.helper_records
    }

    pub(crate) fn expected_shell(&self) -> &Arc<AggregateDef> {
        &self.expected_shell
    }

    pub fn id(&self) -> AggregateId {
        self.id
    }
    pub fn key(&self) -> AggregateInstanceKey {
        self.key
    }
    pub fn own_arguments(&self) -> &Substitution {
        self.context.own_arguments()
    }

    pub fn context(&self) -> &super::AggregateConstructionContext {
        &self.context
    }
    pub fn definition(&self) -> &AggregateDef {
        &self.definition
    }

    pub fn member(&self, identity: AggregateMemberId) -> Option<super::FieldMemberRef<'_>> {
        self.definition
            .field_member_by_identity(identity)
            .ok()
            .flatten()
    }

    pub fn member_mut(&mut self, identity: AggregateMemberId) -> Option<&mut FieldSpec> {
        let super::AggregateBodyMemberPublication::Complete(members) =
            &mut self.definition.body_members
        else {
            return None;
        };
        members.members.iter_mut().find_map(|member| match member {
            super::AggregateBodyMemberRecord::TemplateField(field)
                if field.identity == identity =>
            {
                Some(&mut field.payload)
            },
            _ => None,
        })
    }

    pub fn complete_member_default(
        &mut self,
        identity: AggregateMemberId,
        ty: TypeId,
        initialization: super::FieldInitializationSpec,
    ) -> bool {
        if !matches!(
            initialization,
            super::FieldInitializationSpec::DeclaredDefault(_)
                | super::FieldInitializationSpec::RetainedDefault(_)
        ) {
            return false;
        }
        let Some(field) = self.member_mut(identity) else {
            return false;
        };
        field.ty = super::FieldTypeSpec::Known(ty);
        field.initialization = initialization;
        true
    }

    pub(crate) fn owns_shell(&self, shell: &Arc<AggregateDef>) -> bool {
        Arc::ptr_eq(&self.expected_shell, shell)
    }

    pub(crate) fn owns_shell_in(&self, records: &crate::SemanticRecords<'_>) -> bool {
        records.aggregate_shell_matches(self.id, &self.expected_shell)
    }

    pub fn replace_field_members(&mut self, fields: CompletedMembers<FieldSpec>) {
        self.definition.set_template_fields(fields);
    }

    pub fn replace_enum_members(
        &mut self,
        members: super::super::EnumMemberPublication,
    ) -> Result<(), super::super::MemberProductUnavailable> {
        if !matches!(
            self.definition.key.kind,
            super::super::AggregateKind::Enum | super::super::AggregateKind::EnumFlags
        ) {
            return Err(super::super::MemberProductUnavailable::WrongKind);
        }
        self.definition.enum_members = members;
        Ok(())
    }

    pub fn complete_enum(
        &mut self,
        underlying: TypeId,
        members: super::super::EnumMemberPublication,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<(), super::AggregateInstanceError> {
        if !matches!(
            self.definition.key.kind,
            super::super::AggregateKind::Enum | super::super::AggregateKind::EnumFlags
        ) {
            return Err(super::AggregateInstanceError::InvalidInstance);
        }
        if !matches!(
            types.get(underlying),
            Some(Type::Primitive(
                crate::PrimitiveType::U8
                    | crate::PrimitiveType::U16
                    | crate::PrimitiveType::U32
                    | crate::PrimitiveType::U64
                    | crate::PrimitiveType::U128
                    | crate::PrimitiveType::S8
                    | crate::PrimitiveType::S16
                    | crate::PrimitiveType::S32
                    | crate::PrimitiveType::S64
                    | crate::PrimitiveType::S128
            ))
        ) {
            return Err(super::AggregateInstanceError::InvalidEnumBacking);
        }
        if let super::super::EnumMemberPublication::Complete(values) = &members
            && values.members().iter().any(|member| {
                !matches!(
                    constants.get(member.payload.value),
                    Some(ConstantValue::Integer(_))
                )
            })
        {
            return Err(super::AggregateInstanceError::InvalidEnumValue);
        }
        self.definition.underlying = Some(underlying);
        self.definition.enum_members = members;
        Ok(())
    }

    pub fn complete_fields(&mut self, fields: CompletedMembers<ResolvedField>) {
        self.definition.set_resolved_fields(fields);
    }

    /// Install already-checked source-ordered fields and associated declarations.
    ///
    /// The source owner supplies their actual member correspondence. This changes
    /// only content; finalization still authenticates the reserved nominal,
    /// context, template and selected type/constant records.
    pub fn complete_body_members(&mut self, members: super::AggregateBodyMembers) {
        self.definition.set_body_members(members);
    }

    pub fn complete_fields_from_template(&mut self) -> Result<(), FieldMemberRecordError> {
        let fields = self
            .definition
            .template_fields()
            .map_err(|_| FieldMemberRecordError::PendingMemberProduct)?;
        let resolved = super::members::resolve_template_fields(fields)?;
        self.definition.set_resolved_fields(resolved);
        Ok(())
    }

    pub fn set_associated_value(
        &mut self,
        identity: AggregateMemberId,
        ty: TypeId,
        value: crate::ConstId,
    ) -> bool {
        let Some(declaration) = self.definition.associated_declaration_payload_mut(identity) else {
            return false;
        };
        if declaration.value == super::AggregateDeclarationValue::NonConstant {
            return false;
        }
        declaration.ty = crate::AggregateDeclarationType::Final(ty);
        declaration.value = super::AggregateDeclarationValue::Constant(value);
        true
    }
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) enum AggregateInstanceRequest {
    Reused(AggregateId),
    Constructing(AggregateId),
    Build(Box<AggregateInstanceBuilder>),
}

pub enum AggregateNominalRequest {
    Reused(NominalReceipt),
    Constructing(NominalReceipt),
    Reserved(Box<AggregateInstanceReservation>),
}

/// The source producer associated with one canonical concrete definition.
///
/// This carries no checking or execution authority. Its source owner retains
/// the actual producer; nominal receipts preserve the association across uses.
#[derive(Clone, Debug)]
pub struct AggregateProducerIdentity {
    owner: crate::SemanticStoreOwnerId,
    unit: jai_base::UnitId,
    identity: Arc<()>,
}

impl AggregateProducerIdentity {
    /// Issue at the source owner's new concrete-definition producer boundary.
    pub fn new(owner: crate::SemanticStoreOwnerId, unit: jai_base::UnitId) -> Self {
        Self {
            owner,
            unit,
            identity: Arc::new(()),
        }
    }

    pub fn unit(&self) -> jai_base::UnitId {
        self.unit
    }

    pub fn owner_id(&self) -> crate::SemanticStoreOwnerId {
        self.owner
    }

    pub fn same(&self, other: &Self) -> bool {
        self.owner == other.owner
            && self.unit == other.unit
            && Arc::ptr_eq(&self.identity, &other.identity)
    }
}

/// A canonical instance's retained producer route, including terminal failure.
/// Unlike a nominal receipt, this grants no record or content admission.
#[derive(Clone, Debug)]
pub struct AggregateProducerSelection {
    instance: AggregateId,
    key: AggregateInstanceKey,
    producer: AggregateProducerIdentity,
}

impl AggregateProducerSelection {
    pub fn instance(&self) -> AggregateId {
        self.instance
    }
    pub fn key(&self) -> AggregateInstanceKey {
        self.key
    }
    pub fn producer(&self) -> &AggregateProducerIdentity {
        &self.producer
    }
}

/// Proof of the nominal identity reserved by an aggregate store.
///
/// The identity cannot be changed by a recipient.
///
/// ```compile_fail,E0616
/// use jai_semantic_model::{AggregateId, NominalReceipt};
/// fn change_identity(mut receipt: NominalReceipt) {
///     receipt.id = AggregateId(0);
/// }
/// ```
#[derive(Clone, Debug)]
pub struct NominalReceipt {
    issuer: crate::SemanticStoreOwnerId,
    id: AggregateId,
    key: AggregateInstanceKey,
    shell: Arc<AggregateDef>,
    template: Arc<AggregateDef>,
    producer: Option<AggregateProducerIdentity>,
}

impl NominalReceipt {
    /// Store that issued this nominal and its producer association.
    pub fn owner_id(&self) -> crate::SemanticStoreOwnerId {
        self.issuer
    }

    pub(crate) fn issuer(&self) -> crate::SemanticStoreOwnerId {
        self.issuer
    }
    pub(crate) fn matches(&self, record: &AggregateDef, template: &AggregateDef) -> bool {
        record.id == self.id
            && record.template == Some(self.template.id)
            && record.key == self.shell.key
            && template.key == self.template.key
            && matches!(record.instance_state(),
                Some(AggregateInstanceState::Constructing(key)
                    | AggregateInstanceState::Finalized(key)
                    | AggregateInstanceState::Failed(key)) if key == self.key)
    }

    pub fn id(&self) -> AggregateId {
        self.id
    }
    pub fn key(&self) -> AggregateInstanceKey {
        self.key
    }
    /// Original source producer, when this nominal was admitted by one.
    pub fn producer(&self) -> Option<&AggregateProducerIdentity> {
        self.producer.as_ref()
    }

    /// The same source-producer association without nominal admission authority.
    pub fn producer_selection(&self) -> Option<AggregateProducerSelection> {
        Some(AggregateProducerSelection {
            instance: self.id,
            key: self.key,
            producer: self.producer.clone()?,
        })
    }

    /// The original own arguments and enclosing selection of this nominal.
    pub fn context(&self) -> &super::AggregateConstructionContext {
        self.shell
            .instance
            .as_ref()
            .expect("issued instance nominal")
            .context()
    }
    pub(crate) fn shell(&self) -> &Arc<AggregateDef> {
        &self.shell
    }
    pub(crate) fn template(&self) -> &Arc<AggregateDef> {
        &self.template
    }
}

#[derive(Debug)]
pub struct AggregateInstanceReservation {
    issuer: crate::SemanticStoreOwnerId,
    id: AggregateId,
    key: AggregateInstanceKey,
    context: Arc<super::AggregateConstructionContext>,
    shell: Arc<AggregateDef>,
    template: Arc<AggregateDef>,
}

impl AggregateInstanceReservation {
    pub(crate) fn template(&self) -> &AggregateDef {
        &self.template
    }

    /// Seed the source-member writer from this reservation's exact template.
    /// The member recipes are inputs to checking, not proof of concrete Shape
    /// or Content. A pending template membership stays pending.
    pub(crate) fn member_writer_seed(&self) -> AggregateDef {
        let mut definition = (*self.shell).clone();
        if matches!(
            self.template.key.kind,
            super::AggregateKind::Struct | super::AggregateKind::Union
        ) {
            definition.body_members = self.template.body_members.clone();
            // Preserve the checked absence of interface requirements. A
            // reservation's default Pending does not mean an empty product.
            if self
                .template
                .interface_requirements()
                .is_ok_and(|requirements| requirements.members().is_empty())
            {
                definition.interface_requirements = self.template.interface_requirements.clone();
            }
            if let super::AggregateBodyMemberPublication::Complete(body) =
                &mut definition.body_members
            {
                for record in &mut body.members {
                    if let super::AggregateBodyMemberRecord::TemplateField(field) = record
                        && matches!(field.source, super::AggregateMemberSourceSite::Source(_))
                        && matches!(field.payload.ty, super::FieldTypeSpec::Known(_))
                    {
                        // The source recipe's template type is not a checked
                        // type for this particular binding. The original
                        // field Header supplies the concrete answer.
                        field.payload.ty = super::FieldTypeSpec::AwaitingOwner;
                    }
                }
            }
            return definition;
        }
        if !matches!(
            self.template.key.kind,
            super::AggregateKind::Enum | super::AggregateKind::EnumFlags
        ) {
            return definition;
        }
        definition.underlying = self.template.underlying;
        definition.specified = self.template.specified;
        definition.type_info_policy = self.template.type_info_policy;
        definition.lexically_local = self.template.lexically_local;
        definition.foreign = self.template.foreign;
        definition.notes = self.template.notes.clone();
        definition.body_members = self.template.body_members.clone();
        definition.interface_requirements = self.template.interface_requirements.clone();
        definition
    }

    /// Transfer this reserved nominal to completion from already-checked products.
    ///
    /// Unlike recipe preparation, this does not evaluate template member inputs.
    /// The source owner must install its checked content before finalization;
    /// incomplete content is refused with the original builder returned intact.
    pub fn begin_member_completion(self) -> Box<AggregateInstanceBuilder> {
        let mut definition = (*self.template).clone();
        definition.id = self.id;
        definition.key = self.shell.key.clone();
        definition.source = self.shell.source;
        definition.template = Some(self.template.id);
        definition.parameters.clear();
        definition.variadic = false;
        definition.source_complete = false;
        definition.instance = None;
        if self.context.source_context().is_some()
            && matches!(
                definition.key.kind,
                super::AggregateKind::Enum | super::AggregateKind::EnumFlags
            )
        {
            definition.underlying = None;
            definition.enum_members = super::EnumMemberPublication::Pending;
        }
        Box::new(AggregateInstanceBuilder {
            id: self.id,
            key: self.key,
            context: self.context,
            expected_shell: self.shell,
            expected_template: self.template,
            definition,
            helper_records: Default::default(),
        })
    }

    pub fn receipt(&self) -> NominalReceipt {
        NominalReceipt {
            issuer: self.issuer,
            id: self.id,
            key: self.key,
            shell: Arc::clone(&self.shell),
            template: Arc::clone(&self.template),
            producer: None,
        }
    }
    pub(crate) fn shell(&self) -> &Arc<AggregateDef> {
        &self.shell
    }

    pub fn id(&self) -> AggregateId {
        self.id
    }

    pub fn key(&self) -> AggregateInstanceKey {
        self.key
    }

    pub fn context(&self) -> &super::AggregateConstructionContext {
        &self.context
    }

    pub fn own_arguments(&self) -> &Substitution {
        self.context.own_arguments()
    }
}

#[cfg(test)]
#[test]
fn nominal_receipt_rejects_forged_instance_key() {
    let owner = crate::SemanticStoreOwner::new();
    let input = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let reservation = crate::source::store_owner::tests::reserve_nominal_fixture(&owner, "Key");
    let mut receipt = reservation.receipt();
    receipt.key.substitution.0[0] ^= 1;
    assert_eq!(
        input.admit_nominal(&receipt),
        Err(crate::SemanticInputError::ChangedAggregate(
            reservation.id()
        ))
    );
    assert!(
        input
            .records()
            .aggregate_identity(reservation.id())
            .is_none()
    );
    assert_eq!(input.admit_nominal(&reservation.receipt()), Ok(()));
}

/// Why an aggregate builder or its prepared publication was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AggregateFinalizationInputReason {
    #[error("semantic store owner is busy")]
    OwnerBusy,
    #[error("semantic store owner is poisoned")]
    OwnerPoisoned,
    #[error("constructing aggregate shell is missing")]
    MissingShell,
    #[error("aggregate shell is not the requested construction")]
    WrongState,
    #[error("aggregate construction shell was replaced")]
    ChangedShell,
    #[error("aggregate construction record is missing")]
    MissingInstanceRecord,
    #[error("aggregate construction record is ambiguous")]
    DuplicateInstanceRecord,
    #[error("aggregate instance substitution changed")]
    SubstitutionChanged,
    #[error("aggregate instance substitution is invalid")]
    InvalidSubstitution,
    /// An argument still names a generic placeholder or other unresolved
    /// type, so the application denotes a pattern rather than an instance.
    #[error("aggregate argument {} is not yet resolved", ordinal + 1)]
    UnresolvedArgument { ordinal: usize },
    #[error("aggregate value argument {} requires its original normalized input", ordinal + 1)]
    UnpreparedValueArgument { ordinal: usize },
    #[error("aggregate builder identity changed")]
    BuilderIdentityChanged,
    #[error("aggregate instance has a member without a type")]
    MissingMemberType,
    #[error("aggregate instance has an invalid member type")]
    InvalidMemberType,
    #[error("aggregate instance has a member with an error type")]
    ErrorMemberType,
    #[error("aggregate enum members have not completed")]
    PendingEnumMembers,
    #[error("aggregate enum member has a non-integer value")]
    InvalidEnumMemberValue,
    #[error("a selected aggregate input type changed")]
    SelectedTypeChanged,
    #[error("a selected aggregate input constant changed")]
    SelectedConstantChanged,
    #[error("a selected aggregate nominal identity is missing or changed")]
    MissingReferencedAggregate,
    #[error("an aggregate input constant is missing")]
    MissingConstant,
    #[error("an aggregate input constant has not completed")]
    UnresolvedConstant,
    #[error("aggregate instance field product is incomplete")]
    PendingMemberProduct,
    #[error("aggregate instance field records are invalid")]
    InvalidMemberRecords,
    #[error("the selected aggregate template header changed")]
    TemplateChanged,
    #[error("selected checking inputs belong to a different owner")]
    WrongInputOwner,
    #[error("selected checking inputs do not belong to live analysis")]
    InvalidInputReceipt,
    #[error("a selected aggregate input changed")]
    SelectedAggregateChanged(AggregateId),
}

/// A refused input remains owned by the caller and can be repaired or retried.
#[derive(Debug)]
pub struct AggregateFinalizationInputRefusal {
    pub input: Box<AggregateInstanceBuilder>,
    pub reason: AggregateFinalizationInputReason,
    pub(crate) selected_authentication: Option<Box<crate::AggregateSelectedInputRefusal>>,
}

impl AggregateFinalizationInputRefusal {
    pub fn take_selected_authentication(&mut self) -> Option<crate::AggregateSelectedInputRefusal> {
        self.selected_authentication.take().map(|refusal| *refusal)
    }
}

/// The displaced constructing shell, retained until after publication guards end.
pub struct AggregateFinalizationReceipt {
    id: AggregateId,
    _retired_definition: Arc<AggregateDef>,
}

impl AggregateFinalizationReceipt {
    /// The aggregate definition published by this finalization.
    pub fn aggregate_id(&self) -> AggregateId {
        self.id
    }
}

pub(crate) struct PreparedAggregateDefinition {
    builder: Box<AggregateInstanceBuilder>,
    inputs: Arc<AggregateFinalizationInputs>,
    definition: Arc<AggregateDef>,
}

impl PreparedAggregateDefinition {
    pub(crate) fn context(&self) -> &super::AggregateConstructionContext {
        self.builder.context()
    }

    pub(crate) fn inputs_shared(&self) -> &Arc<AggregateFinalizationInputs> {
        &self.inputs
    }

    pub(crate) fn aggregate_id(&self) -> AggregateId {
        self.builder.id
    }

    pub(crate) fn definition(&self) -> &Arc<AggregateDef> {
        &self.definition
    }

    pub(crate) fn into_builder(self) -> Box<AggregateInstanceBuilder> {
        self.builder
    }
}

pub(crate) struct AggregateFinalizationPlan {
    id: AggregateId,
    definition_index: usize,
    store_revision: u64,
    finalizations: u64,
}

pub(crate) struct AggregateFinalizationCommit {
    id: AggregateId,
    definition_index: usize,
    store_revision: u64,
    finalizations: u64,
    definition: Arc<AggregateDef>,
}

impl AggregateFinalizationPlan {
    pub(crate) fn into_commit(self, definition: Arc<AggregateDef>) -> AggregateFinalizationCommit {
        AggregateFinalizationCommit {
            id: self.id,
            definition_index: self.definition_index,
            store_revision: self.store_revision,
            finalizations: self.finalizations,
            definition,
        }
    }
}

impl AggregateStore {
    pub(crate) fn nominal_receipt(
        &self,
        id: AggregateId,
        key: AggregateInstanceKey,
        issuer: crate::SemanticStoreOwnerId,
    ) -> Option<NominalReceipt> {
        let shell = self.get(id)?;
        if !matches!(shell.instance_state(),
            Some(AggregateInstanceState::Constructing(actual) | AggregateInstanceState::Finalized(actual))
                if actual == key)
        {
            return None;
        }
        let mut matching = self
            .instances
            .get(&key)?
            .iter()
            .filter(|record| record.id == id);
        let producer = matching.next()?.producer.clone();
        if matching.next().is_some() {
            return None;
        }
        Some(NominalReceipt {
            issuer,
            id,
            key,
            shell: Arc::clone(shell),
            template: Arc::clone(self.get(shell.template?)?),
            producer,
        })
    }

    pub(crate) fn bind_nominal_producer(
        &mut self,
        id: AggregateId,
        key: AggregateInstanceKey,
        producer: &AggregateProducerIdentity,
    ) -> Option<AggregateProducerIdentity> {
        let record = self
            .instances
            .get_mut(&key)?
            .iter_mut()
            .find(|row| row.id == id)?;
        Some(
            record
                .producer
                .get_or_insert_with(|| producer.clone())
                .clone(),
        )
    }

    pub(crate) fn producer_selection(&self, id: AggregateId) -> Option<AggregateProducerSelection> {
        let key = match self.get(id)?.instance_state()? {
            AggregateInstanceState::Constructor(_) => return None,
            AggregateInstanceState::Constructing(key)
            | AggregateInstanceState::Finalized(key)
            | AggregateInstanceState::Failed(key) => key,
        };
        let entry = self
            .instances
            .get(&key)?
            .iter()
            .find(|entry| entry.id == id)?;
        Some(AggregateProducerSelection {
            instance: id,
            key,
            producer: entry.producer.clone()?,
        })
    }

    /// Build the typed substitution represented by source aggregate arguments.
    /// The argument vector remains a presentation/remapping input; instance
    /// identity is derived from the returned values instead of its spelling.
    pub fn substitution_from_arguments(
        &self,
        base: AggregateId,
        arguments: &[AggregateArgument],
        types: &TypeInterner,
    ) -> Result<Substitution, AggregateFinalizationInputReason> {
        if let Some(ordinal) = arguments
            .iter()
            .position(|argument| matches!(argument, AggregateArgument::Constant(_)))
        {
            return Err(AggregateFinalizationInputReason::UnpreparedValueArgument { ordinal });
        }
        if let Some(ordinal) = arguments
            .iter()
            .position(|argument| !aggregate_argument_is_ready(argument, types))
        {
            return Err(AggregateFinalizationInputReason::UnresolvedArgument { ordinal });
        }
        let definition = self
            .get(self.template(base))
            .ok_or(AggregateFinalizationInputReason::MissingShell)?;
        if definition.parameters.len() != arguments.len() || definition.parameters.is_empty() {
            return Err(AggregateFinalizationInputReason::InvalidSubstitution);
        }
        let entries = arguments
            .iter()
            .enumerate()
            .map(|(ordinal, argument)| {
                let value = match argument {
                    AggregateArgument::Type(type_id) => SubstitutionValue::Type(*type_id),
                    AggregateArgument::Value(value) => SubstitutionValue::Value(value.clone()),
                    AggregateArgument::Constant(_) => {
                        return Err(AggregateFinalizationInputReason::UnpreparedValueArgument {
                            ordinal,
                        });
                    },
                    AggregateArgument::TypePack(_) | AggregateArgument::Unfilled { .. } => {
                        return Err(AggregateFinalizationInputReason::InvalidSubstitution);
                    },
                };
                Ok(SubstitutionEntry {
                    key: aggregate_parameter_substitution_key(definition, ordinal),
                    value,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Substitution::new(entries)
            .map_err(|_| AggregateFinalizationInputReason::InvalidSubstitution)
    }

    /// Compute a concrete aggregate's identity before a builder is allocated.
    /// Lookup for genuinely source-less templates. Source-backed callers must
    /// provide the actual complete context to `instance_key_for_context`.
    pub fn context_free_instance_key(
        &self,
        base: AggregateId,
        substitution: &Substitution,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<AggregateInstanceKey> {
        let definition = self.get(self.template(base))?;
        if definition.requires_source_context()
            || definition.parameters.is_empty()
            || definition.parameters.len() != substitution.len()
            || definition
                .parameters
                .iter()
                .enumerate()
                .any(|(ordinal, parameter)| {
                    parameter.name.is_empty()
                        || substitution
                            .get(&aggregate_parameter_substitution_key(definition, ordinal))
                            .is_none()
                })
        {
            return None;
        }
        self.instance_key_for_context(
            base,
            &super::AggregateConstructionContext::context_free(substitution.clone()),
            types,
            constants,
        )
    }

    /// Read a live canonical instance's original context from its definition.
    /// Detached definitions retain their own context after index retirement.
    pub fn instance_context(
        &self,
        instance: AggregateId,
    ) -> Option<&super::AggregateConstructionContext> {
        let definition = self.get(instance)?;
        match definition.instance_state()? {
            AggregateInstanceState::Constructor(_)
            | AggregateInstanceState::Constructing(_)
            | AggregateInstanceState::Finalized(_) => definition.instance_context(),
            AggregateInstanceState::Failed(_) => None,
        }
    }

    /// Allocate the recursive shell and build all ordinary semantic fields in
    /// an off-store builder. A recursive request observes `Constructing`, while
    /// only the caller that owns `Build` may publish the final definition.
    /// Whether a source template has published complete member content and
    /// every member type is resolved. The context-free `instantiate`
    /// convenience path cannot complete a source-backed header shell.
    #[cfg(test)]
    pub(crate) fn template_members_resolved(
        &self,
        template: AggregateId,
        types: &TypeInterner,
    ) -> bool {
        self.get(self.template(template)).is_none_or(|definition| {
            definition.source.is_none_or(|_| definition.source_complete)
                && (!matches!(
                    definition.key.kind,
                    super::AggregateKind::Struct | super::AggregateKind::Union
                ) || definition.field_records().is_ok_and(|fields| {
                    fields.iter().all(|member| {
                        member.ty().is_some_and(|ty| {
                            !type_contains_unresolved_member_type(types, ty, &mut BTreeSet::new())
                        })
                    })
                }))
        })
    }

    pub(crate) fn reserve_instance_with_context(
        &mut self,
        issuer: crate::SemanticStoreOwnerId,
        base: AggregateId,
        arguments: &[AggregateArgument],
        context: super::AggregateConstructionContext,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<AggregateNominalRequest> {
        let context = self.application_context(base, context);
        self.counters.requests = self.counters.requests.saturating_add(1);
        if !arguments
            .iter()
            .all(|argument| aggregate_argument_is_ready(argument, types))
        {
            return None;
        }
        let base = self.template(base);
        let definition = self.get(base)?.clone();
        if definition.parameters.len() != arguments.len()
            || (definition.requires_source_context() && context.source_context().is_none())
        {
            return None;
        }
        let substitution = context.own_arguments();
        if substitution.len() != definition.parameters.len()
            || definition
                .parameters
                .iter()
                .enumerate()
                .any(|(ordinal, parameter)| {
                    substitution
                        .get(&aggregate_parameter_substitution_key(&definition, ordinal))
                        .is_none()
                        || parameter.name.is_empty()
                })
        {
            return None;
        }
        let context = Arc::new(context);
        let instance_key = self.instance_key_for_context(base, &context, types, constants)?;
        if let Some(records) = self.instances.get(&instance_key)
            && let Some(record) = records.iter().find(|record| {
                self.get(record.id).is_some_and(|nominal| {
                    nominal.template == Some(base)
                        && !matches!(
                            nominal.instance_state(),
                            Some(AggregateInstanceState::Constructor(_))
                        )
                }) && self.same_instance_context(&record.context, &context, types, constants)
                    == Some(true)
            })
        {
            if !record.context.compatible_capture_metadata(&context) {
                return None;
            }
            let id = record.id;
            return match self.state(id) {
                Some(AggregateInstanceState::Finalized(_)) => {
                    self.counters.reuses = self.counters.reuses.saturating_add(1);
                    Some(AggregateNominalRequest::Reused(self.nominal_receipt(
                        id,
                        instance_key,
                        issuer,
                    )?))
                },
                Some(AggregateInstanceState::Constructing(_)) => {
                    self.counters.reuses = self.counters.reuses.saturating_add(1);
                    Some(AggregateNominalRequest::Constructing(
                        self.nominal_receipt(id, instance_key, issuer)?,
                    ))
                },
                _ => None,
            };
        }

        let suffix = if context.own_arguments().is_empty() {
            format!(
                "source-{}",
                jai_base::Hex::new(&instance_key.substitution.0)
            )
        } else {
            self.instance_suffix(context.own_arguments(), &definition, types, constants)?
        };
        let id = self.allocate(AggregateKey {
            kind: definition.key.kind,
            qualified_name: format!("{}<{}>", definition.key.qualified_name, suffix),
            source_fingerprint: definition.key.source_fingerprint,
        });
        let instance_source = instance_source(instance_key);
        self.set_source(id, instance_source)
            .expect("newly allocated instance accepts its source");
        let shell_mutated = if let Some(shell) = self
            .definitions
            .get_mut(id.0 as usize)
            .map(std::sync::Arc::make_mut)
        {
            shell.template = Some(base);
            if matches!(
                shell.key.kind,
                super::AggregateKind::Enum | super::AggregateKind::EnumFlags
            ) {
                // Writer validation treats the body fingerprint as nominal
                // provenance. Issue it on the shell, before a writer opens.
                shell.source_body_fingerprint = definition.source_body_fingerprint;
            }
            shell.instance = Some(super::AggregateInstanceMetadata::constructing(
                instance_key,
                Arc::clone(&context),
            ));
            true
        } else {
            false
        };
        if shell_mutated {
            self.bump_revision();
        }
        self.instances
            .entry(instance_key)
            .or_default()
            .push(AggregateInstanceRecord {
                context: context.clone(),
                id,
                producer: None,
            });
        self.counters.shells = self.counters.shells.saturating_add(1);
        self.counters.builds = self.counters.builds.saturating_add(1);

        Some(AggregateNominalRequest::Reserved(Box::new(
            AggregateInstanceReservation {
                issuer,
                id,
                key: instance_key,
                context,
                shell: self.get(id)?.clone(),
                template: definition,
            },
        )))
    }

    #[cfg(test)]
    pub(crate) fn begin_instance_with_substitution(
        &mut self,
        base: AggregateId,
        arguments: &[AggregateArgument],
        substitution: &Substitution,
        types: &mut TypeInterner,
        constants: &mut ConstantInterner,
    ) -> Option<AggregateInstanceRequest> {
        crate::source::store_owner::with_fixture_stores(self, types, constants, |owner| match owner
            .reserve_instance_with_context(
                base,
                arguments,
                super::AggregateConstructionContext::context_free(substitution.clone()),
            )? {
            AggregateNominalRequest::Reused(receipt) => {
                Some(AggregateInstanceRequest::Reused(receipt.id()))
            },
            AggregateNominalRequest::Constructing(receipt) => {
                Some(AggregateInstanceRequest::Constructing(receipt.id()))
            },
            AggregateNominalRequest::Reserved(reservation) => Some(
                AggregateInstanceRequest::Build(reservation.begin_member_completion()),
            ),
        })
    }

    /// Publish one fully built instance without consuming a rejected builder.
    #[cfg(test)]
    pub(crate) fn finalize_instance(
        &mut self,
        builder: Box<AggregateInstanceBuilder>,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<AggregateId, AggregateFinalizationInputRefusal> {
        match self.validate_owned_instance_builder(&builder, types, constants) {
            Ok(()) => {},
            Err(reason) => {
                return Err(AggregateFinalizationInputRefusal {
                    input: builder,
                    reason,
                    selected_authentication: None,
                });
            },
        }
        let inputs = match AggregateFinalizationInputs::capture(&builder, self, types, constants) {
            Ok(inputs) => inputs,
            Err(reason) => {
                return Err(AggregateFinalizationInputRefusal {
                    input: builder,
                    reason,
                    selected_authentication: None,
                });
            },
        };
        let plan = self.finalization_plan(builder.id());
        let prepared = Self::prepare_instance_definition(builder, inputs);
        let commit = plan.into_commit(Arc::clone(&prepared.definition));
        let receipt = self.apply_instance_finalization(commit);
        let id = receipt.aggregate_id();
        drop(receipt);
        drop(prepared);
        Ok(id)
    }

    pub(crate) fn validate_owned_instance_builder(
        &self,
        builder: &AggregateInstanceBuilder,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<(), AggregateFinalizationInputReason> {
        let record = self.validate_instance_builder_inner(builder, types)?;
        if !self
            .same_instance_context(&record.context, &builder.context, types, constants)
            .ok_or(AggregateFinalizationInputReason::InvalidSubstitution)?
        {
            return Err(AggregateFinalizationInputReason::SubstitutionChanged);
        }
        Ok(())
    }

    fn validate_instance_builder_inner(
        &self,
        builder: &AggregateInstanceBuilder,
        types: &TypeInterner,
    ) -> Result<&AggregateInstanceRecord, AggregateFinalizationInputReason> {
        let record =
            self.validate_instance_identity(builder.id, builder.key, &builder.expected_shell)?;
        if self
            .get(builder.expected_template.id)
            .is_none_or(|current| current.as_ref() != builder.expected_template.as_ref())
        {
            return Err(AggregateFinalizationInputReason::TemplateChanged);
        }
        if record.context != builder.context {
            return Err(AggregateFinalizationInputReason::SubstitutionChanged);
        }
        if builder.definition.id != builder.id
            || builder.definition.key != builder.expected_shell.key
            || builder.definition.template != builder.expected_shell.template
            || builder.definition.instance_state().is_some()
            || builder.definition.source_complete
            || builder.expected_shell.source_complete
        {
            return Err(AggregateFinalizationInputReason::BuilderIdentityChanged);
        }
        if matches!(
            builder.definition.key.kind,
            super::AggregateKind::Struct | super::AggregateKind::Union
        ) {
            let fields = builder
                .definition
                .resolved_fields()
                .map_err(|_| AggregateFinalizationInputReason::PendingMemberProduct)?;
            for member in fields {
                let ty = member.payload.ty;
                if types.get(ty).is_none() {
                    return Err(AggregateFinalizationInputReason::InvalidMemberType);
                }
                if type_contains_unresolved_member_type(types, ty, &mut BTreeSet::new()) {
                    return Err(AggregateFinalizationInputReason::ErrorMemberType);
                }
            }
        }
        Ok(record)
    }

    pub(crate) fn prepare_instance_definition(
        builder: Box<AggregateInstanceBuilder>,
        inputs: AggregateFinalizationInputs,
    ) -> PreparedAggregateDefinition {
        let inputs = Arc::new(inputs);
        let mut definition = builder.definition.clone();
        definition.source_complete = true;
        definition.instance = Some(
            builder
                .expected_shell
                .instance
                .as_ref()
                .expect("a reserved instance retains its original context")
                .finalized(Arc::clone(&inputs)),
        );
        definition.id = builder.id;
        PreparedAggregateDefinition {
            builder,
            inputs,
            definition: Arc::new(definition),
        }
    }

    pub(crate) fn plan_prepared_instance_finalization(
        &self,
        prepared: &PreparedAggregateDefinition,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<AggregateFinalizationPlan, AggregateFinalizationInputReason> {
        prepared.inputs.authenticate(self, types, constants)?;
        let builder = &prepared.builder;
        let record =
            self.validate_instance_identity(builder.id, builder.key, &builder.expected_shell)?;
        let template = builder.expected_template.id;
        if self
            .get(template)
            .is_none_or(|current| current.as_ref() != builder.expected_template.as_ref())
        {
            return Err(AggregateFinalizationInputReason::TemplateChanged);
        }
        if !self
            .same_instance_context(&record.context, &builder.context, types, constants)
            .ok_or(AggregateFinalizationInputReason::InvalidSubstitution)?
        {
            return Err(AggregateFinalizationInputReason::SubstitutionChanged);
        }
        Ok(self.finalization_plan(builder.id))
    }

    fn validate_instance_identity(
        &self,
        id: AggregateId,
        key: AggregateInstanceKey,
        expected_shell: &Arc<AggregateDef>,
    ) -> Result<&AggregateInstanceRecord, AggregateFinalizationInputReason> {
        let shell = self
            .definitions
            .get(id.0 as usize)
            .ok_or(AggregateFinalizationInputReason::MissingShell)?;
        if shell.id != id
            || shell.instance_state() != Some(AggregateInstanceState::Constructing(key))
        {
            return Err(AggregateFinalizationInputReason::WrongState);
        }
        if !Arc::ptr_eq(shell, expected_shell) {
            return Err(AggregateFinalizationInputReason::ChangedShell);
        }
        let records = self
            .instances
            .get(&key)
            .ok_or(AggregateFinalizationInputReason::MissingInstanceRecord)?;
        let mut matching = records.iter().filter(|record| record.id == id);
        let record = matching
            .next()
            .ok_or(AggregateFinalizationInputReason::MissingInstanceRecord)?;
        if matching.next().is_some() {
            return Err(AggregateFinalizationInputReason::DuplicateInstanceRecord);
        }
        Ok(record)
    }

    fn finalization_plan(&self, id: AggregateId) -> AggregateFinalizationPlan {
        let definition_index = id.0 as usize;
        AggregateFinalizationPlan {
            id,
            definition_index,
            store_revision: jai_base::next_revision(),
            finalizations: self.counters.finalizations.saturating_add(1),
        }
    }

    /// Detach the slot path while the exclusive owner is still in preflight.
    /// A retained snapshot must not turn a finalization commit into an allocation.
    pub(crate) fn reserve_finalization_slot(&mut self, commit: &AggregateFinalizationCommit) {
        self.definitions
            .get_mut(commit.definition_index)
            .expect("validated finalization slot");
    }

    pub(crate) fn apply_instance_finalization(
        &mut self,
        commit: AggregateFinalizationCommit,
    ) -> AggregateFinalizationReceipt {
        let AggregateFinalizationCommit {
            id,
            definition_index,
            store_revision: next_revision,
            finalizations: next_finalizations,
            definition: replacement,
        } = commit;
        let Self {
            definitions,
            revision,
            counters,
            ..
        } = self;
        let definition = &mut definitions[definition_index];
        let finalizations = &mut counters.finalizations;

        *revision = next_revision;
        *finalizations = next_finalizations;
        let retired = std::mem::replace(definition, replacement);
        AggregateFinalizationReceipt {
            id,
            _retired_definition: retired,
        }
    }

    /// Remove a failed request from the instance index and retain an inert
    /// tombstone so a stale recursive handle cannot become a source definition.
    pub fn abort_instance(&mut self, id: AggregateId) -> bool {
        let Some(AggregateInstanceState::Constructing(key)) = self.state(id) else {
            return false;
        };
        if let Some(records) = self.instances.get_mut(&key) {
            records.retain(|record| record.id != id);
            if records.is_empty() {
                self.instances.remove(&key);
            }
        }
        if let Some(source) = self.get(id).and_then(|definition| definition.source) {
            self.unindex_source(source.identity, id);
        }
        if let Some(definition) = self
            .definitions
            .get_mut(id.0 as usize)
            .map(std::sync::Arc::make_mut)
        {
            definition.source = None;
            definition.instance = Some(
                definition
                    .instance
                    .as_ref()
                    .expect("a constructing instance retains its original context")
                    .failed(),
            );
            self.bump_revision();
        }
        self.counters.failed = self.counters.failed.saturating_add(1);
        true
    }

    /// Materialize one concrete type-argument instantiation without structured
    /// insertion. Sema uses the builder API when insertion must participate in
    /// the same finalization transaction.
    #[cfg(test)]
    pub(crate) fn instantiate(
        &mut self,
        base: AggregateId,
        arguments: &[AggregateArgument],
        types: &mut TypeInterner,
        constants: &mut ConstantInterner,
        complete: impl FnOnce(&mut AggregateInstanceBuilder, &mut TypeInterner, &mut ConstantInterner),
    ) -> Option<AggregateId> {
        let base = self.template(base);
        let definition = self.get(base)?.clone();
        if definition.parameters.is_empty() {
            return arguments.is_empty().then_some(base);
        }
        if !self.template_members_resolved(base, types) {
            return None;
        }
        let substitution = self
            .substitution_from_arguments(base, arguments, types)
            .ok()?;
        match self.begin_instance_with_substitution(
            base,
            arguments,
            &substitution,
            types,
            constants,
        )? {
            AggregateInstanceRequest::Reused(id) | AggregateInstanceRequest::Constructing(id) => {
                Some(id)
            },
            AggregateInstanceRequest::Build(mut builder) => {
                complete(&mut builder, types, constants);
                if matches!(
                    builder.definition().key.kind,
                    super::AggregateKind::Struct | super::AggregateKind::Union
                ) && builder.complete_fields_from_template().is_err()
                {
                    self.abort_instance(builder.id());
                    return None;
                }
                match self.finalize_instance(builder, types, constants) {
                    Ok(instance) => Some(instance),
                    Err(refusal) => {
                        self.abort_instance(refusal.input.id());
                        None
                    },
                }
            },
        }
    }
}

#[cfg(test)]
mod tests;

fn type_contains_unresolved_member_type(
    types: &TypeInterner,
    id: TypeId,
    visiting: &mut BTreeSet<TypeId>,
) -> bool {
    if !visiting.insert(id) {
        return false;
    }
    match types.get(id) {
        None | Some(Type::Error | Type::Unknown { .. }) => true,
        Some(
            Type::Pointer { pointee: inner, .. }
            | Type::FixedArray { element: inner, .. }
            | Type::FixedArraySymbolic { element: inner, .. }
            | Type::ArrayView { element: inner }
            | Type::ResizableArray { element: inner }
            | Type::Distinct {
                underlying: inner, ..
            },
        ) => type_contains_unresolved_member_type(types, *inner, visiting),
        Some(Type::Procedure {
            parameters,
            returns,
            ..
        }) => {
            let (parameters, returns) = (parameters.clone(), returns.clone());
            parameters.iter().any(|parameter| {
                type_contains_unresolved_member_type(types, parameter.ty, visiting)
            }) || returns
                .iter()
                .any(|result| type_contains_unresolved_member_type(types, *result, visiting))
        },
        Some(Type::Aggregate { arguments, .. }) => arguments.iter().any(|argument| {
            matches!(argument, AggregateArgument::TypePack(_))
                || matches!(
                    argument,
                    AggregateArgument::Type(inner)
                        | AggregateArgument::Constant(ConstantValue::AbsolutePointer {
                            ty: inner,
                            ..
                        }) if type_contains_unresolved_member_type(types, *inner, visiting)
                )
        }),
        _ => false,
    }
}

fn aggregate_argument_is_ready(argument: &AggregateArgument, types: &TypeInterner) -> bool {
    enum Pending<'a> {
        Argument(&'a AggregateArgument),
        Type(TypeId),
    }

    let mut pending = vec![Pending::Argument(argument)];
    let mut visited = BTreeSet::new();
    while let Some(next) = pending.pop() {
        match next {
            Pending::Argument(AggregateArgument::Type(ty)) => pending.push(Pending::Type(*ty)),
            Pending::Argument(AggregateArgument::Value(value)) => {
                pending.push(Pending::Type(value.identity().ty));
                if let crate::SubstitutionRepresentation::Type(ty) = value.representation() {
                    pending.push(Pending::Type(ty));
                }
            },
            Pending::Argument(
                AggregateArgument::TypePack(_) | AggregateArgument::Unfilled { .. },
            ) => return false,
            Pending::Argument(AggregateArgument::Constant(ConstantValue::AbsolutePointer {
                ty,
                ..
            })) => pending.push(Pending::Type(*ty)),
            Pending::Argument(AggregateArgument::Constant(value)) => {
                if matches!(
                    value,
                    ConstantValue::Error
                        | ConstantValue::TypeInfo { .. }
                        | ConstantValue::Code { .. }
                        | ConstantValue::CodeNode { .. }
                ) {
                    return false;
                }
            },
            Pending::Type(id) => {
                if !visited.insert(id) {
                    continue;
                }
                match types.get(id) {
                    Some(
                        Type::Parameter { .. }
                        | Type::Unknown { .. }
                        | Type::DependentMember(_)
                        | Type::UntypedInteger
                        | Type::UntypedFloat
                        | Type::FixedArraySymbolic { .. }
                        | Type::Error,
                    )
                    | None => return false,
                    Some(Type::Pointer { pointee, .. })
                    | Some(Type::FixedArray {
                        element: pointee, ..
                    })
                    | Some(Type::ArrayView { element: pointee })
                    | Some(Type::ResizableArray { element: pointee })
                    | Some(Type::Distinct {
                        underlying: pointee,
                        ..
                    }) => pending.push(Pending::Type(*pointee)),
                    Some(Type::Procedure {
                        parameters,
                        returns,
                        generic_parameters,
                        ..
                    }) => {
                        if !generic_parameters.is_empty() {
                            return false;
                        }
                        pending.extend(
                            parameters
                                .iter()
                                .map(|parameter| Pending::Type(parameter.ty)),
                        );
                        pending.extend(returns.iter().copied().map(Pending::Type));
                    },
                    Some(Type::Aggregate { arguments, .. }) => {
                        pending.extend(arguments.iter().map(Pending::Argument));
                    },
                    Some(Type::RecursiveAlias { .. } | Type::Null | Type::Primitive(_)) => {},
                }
            },
        }
    }
    true
}

#[cfg(test)]
impl AggregateInstanceBuilder {
    pub(crate) fn set_checked_test_field(&mut self, field: &str, ty: TypeId) {
        self.definition
            .update_test_field(field, |f| f.ty = crate::FieldTypeSpec::Known(ty));
    }
}

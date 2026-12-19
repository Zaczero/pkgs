use std::sync::{Arc, TryLockError};

use super::{SemanticStoreOwner, StoreState, StoreStateGuard};
use crate::{
    AggregateFinalizationCommit, AggregateFinalizationInputReason,
    AggregateFinalizationInputRefusal, AggregateFinalizationReceipt, AggregateInstanceBuilder,
};

/// An immutable final definition bound to its actual owner and selected input records.
pub struct PreparedAggregateFinalization {
    owner: super::SemanticStoreOwnerId,
    definition: crate::PreparedAggregateDefinition,
    selected: super::SemanticInputReceipt,
}

impl PreparedAggregateFinalization {
    /// Revalidate this same prepared finalizer inside a companion source-member
    /// transaction. This is the ordinary finalizer's admission mechanism,
    /// without acquiring another store lock.
    pub(super) fn plan_in(
        &self,
        state: &StoreState,
        owner: &SemanticStoreOwner,
    ) -> Result<AggregateFinalizationCommit, AggregateFinalizeRefusal> {
        if self.owner != owner.owner_id() {
            return Err(AggregateFinalizeRefusal::WrongOwner);
        }
        for receipt in
            std::iter::once(&self.selected).chain(self.definition.context().selected_inputs())
        {
            if let Err(error) =
                super::authenticate_selected_records(state, owner.owner_id(), receipt)
            {
                return Err(
                    match AggregateSelectedInputRefusal::capture(owner, receipt, error) {
                        Ok(refusal) => AggregateFinalizeRefusal::SelectedInput(Box::new(refusal)),
                        Err(reason) => AggregateFinalizeRefusal::InputChanged(reason),
                    },
                );
            }
        }
        let plan = state
            .stores
            .aggregates
            .plan_prepared_instance_finalization(
                &self.definition,
                &state.stores.types,
                &state.stores.constants,
            )
            .map_err(AggregateFinalizeRefusal::InputChanged)?;
        Ok(plan.into_commit(Arc::clone(self.definition.definition())))
    }

    /// The aggregate id that will be published if admission succeeds.
    pub fn aggregate_id(&self) -> crate::AggregateId {
        self.definition.aggregate_id()
    }

    /// The immutable selected definition that this finalization will publish.
    pub fn definition(&self) -> &Arc<crate::AggregateDef> {
        self.definition.definition()
    }

    pub(super) fn member_inputs(&self) -> Arc<crate::aggregates::AggregateFinalizationInputs> {
        Arc::clone(self.definition.inputs_shared())
    }

    /// Recover the original checked builder after refused publication.
    pub fn into_builder(self) -> Box<AggregateInstanceBuilder> {
        self.definition.into_builder()
    }
}

/// Why an owner-bound aggregate publication could not be admitted.
#[derive(Clone, Debug, thiserror::Error)]
pub enum AggregateFinalizeRefusal {
    #[error("semantic store owner is busy")]
    OwnerBusy,
    #[error("semantic store owner is poisoned")]
    OwnerPoisoned,
    #[error("prepared aggregate belongs to a different semantic store owner")]
    WrongOwner,
    #[error("aggregate finalization input changed: {0}")]
    InputChanged(AggregateFinalizationInputReason),
    #[error("selected aggregate input refused: {:?}", .0.error())]
    SelectedInput(Box<AggregateSelectedInputRefusal>),
}

/// An actual selected-record authentication rejection, retaining its original authority.
#[derive(Clone)]
pub struct AggregateSelectedInputRefusal {
    owner: SemanticStoreOwner,
    selected: super::SemanticInputReceipt,
    error: super::SemanticInputError,
}

impl AggregateSelectedInputRefusal {
    fn capture(
        owner: &SemanticStoreOwner,
        selected: &super::SemanticInputReceipt,
        error: super::SemanticInputError,
    ) -> Result<Self, AggregateFinalizationInputReason> {
        use super::SemanticInputError;
        match error {
            SemanticInputError::MissingType(_)
            | SemanticInputError::ChangedType(_)
            | SemanticInputError::MissingConstant(_)
            | SemanticInputError::ChangedConstant(_)
            | SemanticInputError::MissingAggregate(_)
            | SemanticInputError::ChangedAggregate(_)
            | SemanticInputError::ChangedAggregateIdentity(_)
            | SemanticInputError::MemberProductUnavailable { .. } => Ok(Self {
                owner: owner.clone(),
                selected: selected.clone(),
                error,
            }),
            error => Err(selected_input_reason(error)),
        }
    }

    pub fn owner_id(&self) -> super::SemanticStoreOwnerId {
        self.owner.owner_id()
    }

    pub fn selected_inputs(&self) -> &super::SemanticInputReceipt {
        &self.selected
    }

    pub fn error(&self) -> &super::SemanticInputError {
        &self.error
    }
}

impl std::fmt::Debug for AggregateSelectedInputRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AggregateSelectedInputRefusal")
            .field("owner", &self.owner_id())
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

/// A validated publication holding the owner lock until it is applied or dropped.
pub struct AdmittedAggregateFinalization<'o, 'p> {
    guard: StoreStateGuard<'o>,
    owner: super::SemanticStoreOwnerId,
    _prepared: &'p mut PreparedAggregateFinalization,
    commit: AggregateFinalizationCommit,
    owner_revision: u64,
}

/// A published definition whose owner remains locked for companion publication.
pub struct AppliedAggregateFinalization<'owner> {
    // Field order releases the owner before destroying the retired definition.
    guard: StoreStateGuard<'owner>,
    receipt: AggregateFinalizationReceipt,
    members: PublishedAggregateMembers,
}

#[derive(Clone, Debug)]
pub struct PublishedAggregateMembers {
    pub(super) owner: super::SemanticStoreOwnerId,
    pub(super) definition: Arc<crate::AggregateDef>,
    pub(super) inputs: Arc<crate::aggregates::AggregateFinalizationInputs>,
}

impl PublishedAggregateMembers {
    pub fn aggregate_id(&self) -> crate::AggregateId {
        self.definition.id
    }

    /// The original construction context of this exact published instance.
    pub fn instance_context(&self) -> Option<&crate::AggregateConstructionContext> {
        self.definition.instance_context()
    }
}

impl AppliedAggregateFinalization<'_> {
    pub fn members(&self) -> PublishedAggregateMembers {
        self.members.clone()
    }

    pub fn release(self) -> AggregateFinalizationReceipt {
        let Self { guard, receipt, .. } = self;
        drop(guard);
        receipt
    }
}

impl<'owner> AdmittedAggregateFinalization<'owner, '_> {
    /// Publish the prepared definition while retaining its owner for companion writes.
    pub fn apply(self) -> AppliedAggregateFinalization<'owner> {
        let Self {
            mut guard,
            owner,
            _prepared: prepared,
            commit,
            owner_revision,
        } = self;
        let members = PublishedAggregateMembers {
            owner,
            definition: Arc::clone(prepared.definition.definition()),
            inputs: Arc::clone(prepared.definition.inputs_shared()),
        };
        let StoreState {
            revision, stores, ..
        } = &mut *guard;
        let crate::SemanticSourceStores { aggregates, .. } = stores;
        let receipt = aggregates.apply_instance_finalization(commit);
        *revision = owner_revision;
        AppliedAggregateFinalization {
            guard,
            receipt,
            members,
        }
    }
}

impl SemanticStoreOwner {
    /// Select a finalized instance through its actual issued nominal receipt.
    ///
    /// The result shares the original publication's input closure. It never
    /// re-captures dependencies from newer global records. A constructing
    /// instance has a nominal identity but no available member product yet.
    pub fn select_instance_members(
        &self,
        receipt: &crate::NominalReceipt,
    ) -> Result<PublishedAggregateMembers, super::SemanticInputError> {
        use super::SemanticInputError as Error;
        if receipt.issuer() != self.owner_id() {
            return Err(Error::NominalIssuerMismatch);
        }
        let state = self.state.stores.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::BorrowUnavailable,
            TryLockError::Poisoned(_) => Error::Poisoned,
        })?;
        let id = receipt.id();
        let definition = state
            .stores
            .aggregates
            .get(id)
            .ok_or(Error::MissingAggregate(id))?;
        let template = state
            .stores
            .aggregates
            .get(receipt.template().id)
            .ok_or(Error::MissingAggregate(receipt.template().id))?;
        if !receipt.matches(definition, template) {
            return Err(Error::ChangedAggregateIdentity(id));
        }
        if definition.instance_state()
            != Some(crate::AggregateInstanceState::Finalized(receipt.key()))
        {
            return Err(Error::MemberProductUnavailable {
                aggregate: id,
                error: crate::MemberProductUnavailable::Pending,
            });
        }
        let inputs = definition
            .instance_finalization_inputs()
            .ok_or(Error::ChangedAggregate(id))?;
        Ok(PublishedAggregateMembers {
            owner: self.owner_id(),
            definition: Arc::clone(definition),
            inputs: Arc::clone(inputs),
        })
    }

    /// Validate a builder without consuming it on refusal, then prepare its final definition.
    pub fn prepare_instance_finalization(
        &self,
        builder: Box<AggregateInstanceBuilder>,
        selected: &super::SemanticInputReceipt,
    ) -> Result<PreparedAggregateFinalization, AggregateFinalizationInputRefusal> {
        let state = match self.state.stores.try_lock() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => {
                return Err(AggregateFinalizationInputRefusal {
                    input: builder,
                    reason: AggregateFinalizationInputReason::OwnerBusy,
                    selected_authentication: None,
                });
            },
            Err(TryLockError::Poisoned(_)) => {
                return Err(AggregateFinalizationInputRefusal {
                    input: builder,
                    reason: AggregateFinalizationInputReason::OwnerPoisoned,
                    selected_authentication: None,
                });
            },
        };
        let owner = self.owner_id();
        if let Err(error) = super::authenticate_selected_records(&state, owner, selected) {
            let reason = selected_input_reason(error.clone());
            let selected_authentication =
                AggregateSelectedInputRefusal::capture(self, selected, error)
                    .ok()
                    .map(Box::new);
            return Err(AggregateFinalizationInputRefusal {
                input: builder,
                reason,
                selected_authentication,
            });
        }
        let context_refusal = builder
            .context()
            .selected_inputs()
            .into_iter()
            .find_map(|receipt| {
                super::authenticate_selected_records(&state, owner, receipt)
                    .err()
                    .map(|error| (receipt.clone(), error))
            });
        if let Some((receipt, error)) = context_refusal {
            let reason = selected_input_reason(error.clone());
            let selected_authentication =
                AggregateSelectedInputRefusal::capture(self, &receipt, error)
                    .ok()
                    .map(Box::new);
            return Err(AggregateFinalizationInputRefusal {
                input: builder,
                reason,
                selected_authentication,
            });
        }
        if let Err(reason) = state.stores.aggregates.validate_owned_instance_builder(
            &builder,
            &state.stores.types,
            &state.stores.constants,
        ) {
            return Err(AggregateFinalizationInputRefusal {
                input: builder,
                reason,
                selected_authentication: None,
            });
        }
        if let Err(error) =
            super::publication::validate_live_metadata(builder.definition(), &state.stores)
        {
            return Err(AggregateFinalizationInputRefusal {
                input: builder,
                reason: selected_input_reason(error),
                selected_authentication: None,
            });
        }
        let inputs = match crate::aggregates::AggregateFinalizationInputs::capture(
            &builder,
            &state.stores.aggregates,
            &state.stores.types,
            &state.stores.constants,
        ) {
            Ok(inputs) => inputs,
            Err(reason) => {
                return Err(AggregateFinalizationInputRefusal {
                    input: builder,
                    reason,
                    selected_authentication: None,
                });
            },
        };
        drop(state);

        let definition = crate::AggregateStore::prepare_instance_definition(builder, inputs);
        Ok(PreparedAggregateFinalization {
            owner,
            definition,
            selected: selected.clone(),
        })
    }

    /// Revalidate an owner-bound preparation and reserve its allocation-free publication.
    pub fn admit_instance_finalization<'o, 'p>(
        &'o self,
        prepared: &'p mut PreparedAggregateFinalization,
    ) -> Result<AdmittedAggregateFinalization<'o, 'p>, AggregateFinalizeRefusal> {
        let mut guard = match self.state.stores.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => {
                return Err(AggregateFinalizeRefusal::OwnerBusy);
            },
            Err(TryLockError::Poisoned(_)) => {
                return Err(AggregateFinalizeRefusal::OwnerPoisoned);
            },
        };
        let owner = self.owner_id();
        let commit = prepared.plan_in(&guard, self)?;
        guard.stores.aggregates.reserve_finalization_slot(&commit);
        let owner_revision = jai_base::next_revision();
        Ok(AdmittedAggregateFinalization {
            guard,
            owner,
            _prepared: prepared,
            commit,
            owner_revision,
        })
    }
}

fn selected_input_reason(error: super::SemanticInputError) -> AggregateFinalizationInputReason {
    match error {
        super::SemanticInputError::BorrowUnavailable => AggregateFinalizationInputReason::OwnerBusy,
        super::SemanticInputError::Poisoned => AggregateFinalizationInputReason::OwnerPoisoned,
        super::SemanticInputError::DifferentOwner
        | super::SemanticInputError::NominalIssuerMismatch => {
            AggregateFinalizationInputReason::WrongInputOwner
        },
        super::SemanticInputError::MissingType(_) => {
            AggregateFinalizationInputReason::InvalidMemberType
        },
        super::SemanticInputError::ChangedType(_) => {
            AggregateFinalizationInputReason::SelectedTypeChanged
        },
        super::SemanticInputError::MissingConstant(_) => {
            AggregateFinalizationInputReason::MissingConstant
        },
        super::SemanticInputError::ChangedConstant(_) => {
            AggregateFinalizationInputReason::SelectedConstantChanged
        },
        super::SemanticInputError::MissingAggregate(id)
        | super::SemanticInputError::ChangedAggregate(id) => {
            AggregateFinalizationInputReason::SelectedAggregateChanged(id)
        },
        super::SemanticInputError::ChangedAggregateIdentity(_) => {
            AggregateFinalizationInputReason::MissingReferencedAggregate
        },
        super::SemanticInputError::MemberProductUnavailable { .. } => {
            AggregateFinalizationInputReason::PendingMemberProduct
        },
        super::SemanticInputError::DescriptorRecord(error) => match error {
            crate::DescriptorRecordError::PendingHeader(_)
            | crate::DescriptorRecordError::PendingMember(_) => {
                AggregateFinalizationInputReason::PendingMemberProduct
            },
            crate::DescriptorRecordError::MissingHeader(_) => {
                AggregateFinalizationInputReason::MissingReferencedAggregate
            },
            crate::DescriptorRecordError::MissingType(_)
            | crate::DescriptorRecordError::InvalidField(_)
            | crate::DescriptorRecordError::InvalidAnyLayout
            | crate::DescriptorRecordError::Layout(_) => {
                AggregateFinalizationInputReason::InvalidMemberType
            },
        },
        super::SemanticInputError::DifferentImage
        | super::SemanticInputError::UnselectedMemberAccess(_)
        | super::SemanticInputError::ImageBackedReceipt
        | super::SemanticInputError::NotImageConstruction => {
            AggregateFinalizationInputReason::InvalidInputReceipt
        },
    }
}

impl AggregateFinalizationInputRefusal {
    pub fn aggregate_id(&self) -> crate::AggregateId {
        self.input.id()
    }
}

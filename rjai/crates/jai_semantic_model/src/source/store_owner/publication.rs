use super::*;

#[track_caller]
pub(super) fn validate_completed_edit(
    base: &AggregateDef,
    definition: &AggregateDef,
) -> Result<(), AggregateWriteError> {
    if (base.source_complete || base.instance_state().is_some()) && base != definition {
        return Err(AggregateWriteError::Internal {
            aggregate: base.id,
            writer: std::panic::Location::caller(),
        });
    }
    Ok(())
}

#[track_caller]
pub(super) fn validate_completed_publication(
    base: &Arc<AggregateDef>,
    definition: &Arc<AggregateDef>,
) -> Result<(), AggregateWriteError> {
    if (base.source_complete || base.instance_state().is_some()) && !Arc::ptr_eq(base, definition) {
        return Err(AggregateWriteError::Internal {
            aggregate: base.id,
            writer: std::panic::Location::caller(),
        });
    }
    Ok(())
}

pub(super) fn authenticate_receipt(
    state: &StoreState,
    owner: SemanticStoreOwnerId,
    receipt: &SemanticInputReceipt,
) -> Result<(), SemanticInputError> {
    if receipt.image_revision.is_some() {
        return Err(if owner != receipt.owner {
            SemanticInputError::DifferentOwner
        } else {
            SemanticInputError::ImageBackedReceipt
        });
    }
    authenticate_selected_records(state, owner, receipt)
}

/// A live definition cannot name detached values, including through a live
/// value record. A receipt can be empty even when the publication names
/// records. Walk only immutable value edges; readiness and aggregate contents
/// remain with their existing admission owners.
pub(super) fn validate_live_metadata(
    definition: &AggregateDef,
    stores: &SemanticSourceStores,
) -> Result<(), SemanticInputError> {
    let mut roots = Vec::new();
    definition.visit_metadata_inputs(|reference| roots.push(reference));
    roots.reverse();
    super::value_inputs::walk_value_record_closure(
        roots,
        |id| {
            if id.is_private() {
                return Err(SemanticInputError::MissingType(id));
            }
            Ok(stores.types.get(id))
        },
        |id| {
            if id.is_private() {
                return Err(SemanticInputError::MissingConstant(id));
            }
            Ok(stores.constants.get(id))
        },
    )
}

pub(in crate::source) fn map_input_error(error: SemanticInputError) -> AggregateWriteError {
    match error {
        SemanticInputError::BorrowUnavailable => AggregateWriteError::OwnerBusy,
        SemanticInputError::Poisoned => AggregateWriteError::OwnerPoisoned,
        SemanticInputError::DifferentOwner | SemanticInputError::NominalIssuerMismatch => {
            AggregateWriteError::DifferentOwner
        },
        SemanticInputError::DifferentImage
        | SemanticInputError::ImageBackedReceipt
        | SemanticInputError::NotImageConstruction => AggregateWriteError::ImageBackedInput,
        SemanticInputError::MissingType(id) | SemanticInputError::ChangedType(id) => {
            AggregateWriteError::ChangedType(id)
        },
        SemanticInputError::MissingConstant(id) | SemanticInputError::ChangedConstant(id) => {
            AggregateWriteError::ChangedConstant(id)
        },
        SemanticInputError::ChangedAggregateIdentity(id) => AggregateWriteError::Changed(id),
        SemanticInputError::MemberProductUnavailable { aggregate, .. } => {
            AggregateWriteError::Changed(aggregate)
        },
        SemanticInputError::DescriptorRecord(error) => AggregateWriteError::DescriptorRecord(error),
        SemanticInputError::MissingAggregate(id) => AggregateWriteError::Missing(id),
        SemanticInputError::ChangedAggregate(id)
        | SemanticInputError::UnselectedMemberAccess(id) => AggregateWriteError::Changed(id),
    }
}

impl AggregateWriteDraft {
    pub(super) fn is_concrete_member_writer(&self) -> bool {
        matches!(
            &self.member_authority,
            AggregateMemberAuthority::Concrete(_)
        )
    }

    pub fn id(&self) -> AggregateId {
        self.id
    }

    pub fn definition(&self) -> &AggregateDef {
        self.definition
            .as_ref()
            .expect("active aggregate draft owns its definition")
    }

    /// Retain the original record when construction has not changed its content.
    pub fn shared_definition(&self) -> Arc<AggregateDef> {
        if self.definition() == self.base.as_ref() {
            Arc::clone(&self.base)
        } else {
            Arc::new(self.definition().clone())
        }
    }

    pub fn definition_mut(&mut self) -> &mut AggregateDef {
        self.definition
            .as_mut()
            .expect("active aggregate draft owns its definition")
    }

    pub fn set_source(&mut self, source: crate::AggregateSourceId) {
        AggregateStore::rebase_definition_source(self.definition_mut(), source);
    }

    #[track_caller]
    pub fn prepare(
        mut self,
        mut inputs: SemanticInputReceipt,
    ) -> Result<PreparedAggregatePublication, AggregateWriteError> {
        if self.is_concrete_member_writer() {
            return Err(AggregateWriteError::InvalidIdentity(self.id));
        }
        if inputs.owner != self.owner.owner_id() {
            return Err(AggregateWriteError::DifferentOwner);
        }
        let definition = self
            .definition
            .as_ref()
            .expect("active aggregate draft owns its definition");
        validate_completed_edit(&self.base, definition)?;
        if definition.id != self.id || definition.key != self.base.key {
            return Err(AggregateWriteError::InvalidIdentity(self.id));
        }
        if let Some((_, record)) = inputs.aggregates.iter().find(|(id, _)| *id == self.id) {
            if !Arc::ptr_eq(record, &self.base) {
                return Err(AggregateWriteError::Changed(self.id));
            }
        } else {
            inputs.aggregates.push((self.id, Arc::clone(&self.base)));
            inputs.aggregates.sort_by_key(|(id, _)| *id);
        }
        let definition = self
            .definition
            .take()
            .expect("active aggregate draft owns its definition");
        let definition = if &definition == self.base.as_ref() {
            Arc::clone(&self.base)
        } else {
            Arc::new(definition)
        };
        self.active = false;
        Ok(PreparedAggregatePublication {
            owner: self.owner.clone(),
            id: self.id,
            claim: self.claim,
            base: Arc::clone(&self.base),
            definition,
            inputs,
            active: true,
        })
    }

    #[track_caller]
    pub fn publish(self, inputs: SemanticInputReceipt) -> Result<AggregateId, AggregateWriteError> {
        AggregateWriteBatch::new(vec![self.prepare(inputs)?])?
            .publish()
            .map_err(|refusal| refusal.reason)
            .map(|mut ids| ids.pop().expect("single-record publication returns one id"))
    }
}

impl std::ops::Deref for AggregateWriteDraft {
    type Target = AggregateDef;

    fn deref(&self) -> &Self::Target {
        self.definition()
    }
}

impl std::ops::DerefMut for AggregateWriteDraft {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.definition_mut()
    }
}

impl Drop for AggregateWriteDraft {
    fn drop(&mut self) {
        if self.active {
            // Abandonment retires only this still-held construction claim;
            // it never claims successful Content or changes a replacement owner.
            self.owner.release_aggregate_claim(
                self.id,
                self.claim,
                self.is_concrete_member_writer(),
            );
        }
    }
}

impl<T> std::fmt::Debug for AggregateWriteRefusal<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AggregateWriteRefusal")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for SemanticInputError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DescriptorRecord(_) => {
                formatter.write_str("the selected descriptor record is invalid")
            },
            Self::BorrowUnavailable => formatter.write_str("semantic inputs are already borrowed"),
            Self::Poisoned => formatter.write_str("semantic input storage is poisoned"),
            Self::NominalIssuerMismatch => {
                formatter.write_str("nominal input has a different issuer")
            },
            Self::DifferentOwner => formatter.write_str("semantic input belongs to another owner"),
            Self::DifferentImage => formatter.write_str("semantic input belongs to another image"),
            Self::ImageBackedReceipt => {
                formatter.write_str("image input cannot authorize a live write")
            },
            Self::NotImageConstruction => {
                formatter.write_str("operation requires an image construction")
            },
            Self::MissingType(_) => formatter.write_str("the selected type is missing"),
            Self::ChangedType(_) => formatter.write_str("the selected type changed"),
            Self::MissingConstant(_) => formatter.write_str("the selected constant is missing"),
            Self::ChangedConstant(_) => formatter.write_str("the selected constant changed"),
            Self::MissingAggregate(_) => formatter.write_str("the selected aggregate is missing"),
            Self::UnselectedMemberAccess(_) => formatter
                .write_str("this operation has not selected the aggregate's physical member view"),
            Self::ChangedAggregate(_) => formatter.write_str("the selected aggregate changed"),
            Self::ChangedAggregateIdentity(_) => {
                formatter.write_str("the selected aggregate's source identity changed")
            },
            Self::MemberProductUnavailable { error, .. } => formatter.write_str(match error {
                crate::MemberProductUnavailable::Pending => {
                    "the aggregate member product is pending"
                },
                crate::MemberProductUnavailable::WrongKind => {
                    "the aggregate member product does not apply to this aggregate kind"
                },
            }),
        }
    }
}

impl Drop for PreparedAggregatePublication {
    fn drop(&mut self) {
        if self.active {
            self.owner
                .release_aggregate_claim(self.id, self.claim, false);
        }
    }
}

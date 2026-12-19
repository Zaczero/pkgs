use super::*;

pub(super) struct AggregatePublicationPlan {
    owner: SemanticStoreOwnerId,
    observed_revision: u64,
    definitions: Vec<(AggregateId, Arc<AggregateDef>)>,
    index_updates: Vec<(crate::NominalDefinitionIdentity, Option<AggregateId>)>,
    ids: Vec<AggregateId>,
}

impl AggregatePublicationPlan {
    fn prepare(
        owner: &SemanticStoreOwner,
        publications: &[PreparedAggregatePublication],
    ) -> Result<Self, AggregateWriteError> {
        let mut identities = BTreeMap::new();
        let mut definitions = Vec::with_capacity(publications.len());
        let mut ids = Vec::with_capacity(publications.len());
        for publication in publications {
            for source in [publication.base.source, publication.definition.source]
                .into_iter()
                .flatten()
            {
                identities.insert(source.identity, None);
            }
            definitions.push((publication.id, Arc::clone(&publication.definition)));
            ids.push(publication.id);
        }
        let keys = identities.keys().copied().collect::<Vec<_>>();
        {
            let mut state = owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned");
            state.stores.aggregates.reserve_source_slots(&keys);
        }
        let (owner_id, observed_revision, count) = {
            let state = owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned");
            for (identity, holder) in &mut identities {
                *holder = state
                    .stores
                    .aggregates
                    .source_holder(identity)
                    .ok_or(AggregateWriteError::ChangedIndex)?;
            }
            (
                owner.owner_id(),
                state.stores.aggregates.revision(),
                state.stores.aggregates.len(),
            )
        };
        let records = owner.records();
        let mut previous_definitions = BTreeMap::<AggregateId, &Arc<AggregateDef>>::new();
        for publication in publications {
            let old = publication.base.source.map(|source| source.identity);
            let new = publication.definition.source.map(|source| source.identity);
            if let Some(old) = old.filter(|old| Some(*old) != new)
                && identities.get(&old) == Some(&Some(publication.id))
            {
                let mut holder = None;
                for index in 0..count {
                    let id = AggregateId(
                        u32::try_from(index).map_err(|_| AggregateWriteError::ChangedIndex)?,
                    );
                    if id == publication.id {
                        continue;
                    }
                    let record = match previous_definitions.get(&id) {
                        Some(record) => Arc::clone(record),
                        None => records
                            .aggregate_record(id)
                            .ok_or(AggregateWriteError::Missing(id))?,
                    };
                    if record.source.is_some_and(|source| source.identity == old) {
                        holder = Some(id);
                        break;
                    }
                }
                identities.insert(old, holder);
            }
            if let Some(new) = new {
                identities.insert(new, Some(publication.id));
            }
            previous_definitions.insert(publication.id, &publication.definition);
        }
        if owner
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned")
            .stores
            .aggregates
            .revision()
            != observed_revision
        {
            return Err(AggregateWriteError::ChangedIndex);
        }
        Ok(Self {
            owner: owner_id,
            observed_revision,
            definitions,
            index_updates: identities.into_iter().collect(),
            ids,
        })
    }
}

impl AggregateWriteBatch {
    pub(in crate::source) fn prepare_for_owner(
        owner: SemanticStoreOwner,
        publications: Vec<PreparedAggregatePublication>,
    ) -> Result<Self, AggregateWriteError> {
        let mut ids = BTreeMap::new();
        for publication in &publications {
            if !owner.same_owner(&publication.owner) {
                return Err(AggregateWriteError::DifferentOwner);
            }
            if ids.insert(publication.id, ()).is_some() {
                return Err(AggregateWriteError::Duplicate(publication.id));
            }
        }
        let plan = AggregatePublicationPlan::prepare(&owner, &publications)?;
        Ok(Self {
            owner,
            publications,
            plan,
        })
    }
}

pub(super) struct AggregateStoragePreflight<'owner> {
    write: Option<SemanticStoresWrite<'owner>>,
    batch: Option<AggregateWriteBatch>,
    candidate: Option<AggregateStore>,
}

/// Displaced records and preparation buffers, retired after releasing the writer.
pub(super) struct AggregateStorageRetired {
    _batch: AggregateWriteBatch,
    _previous: AggregateStore,
}

fn validate_batch(
    state: &StoreState,
    owner: SemanticStoreOwnerId,
    batch: &AggregateWriteBatch,
) -> Result<(), AggregateWriteError> {
    if owner != batch.plan.owner {
        return Err(AggregateWriteError::DifferentOwner);
    }
    for publication in &batch.publications {
        if owner != publication.inputs.owner {
            return Err(AggregateWriteError::DifferentOwner);
        }
        if state.aggregate_claims.get(&publication.id) != Some(&Some(publication.claim)) {
            return Err(AggregateWriteError::Busy(publication.id));
        }
        super::publication::validate_completed_publication(
            &publication.base,
            &publication.definition,
        )?;
        if publication.definition.id != publication.id
            || publication.definition.key != publication.base.key
        {
            return Err(AggregateWriteError::InvalidIdentity(publication.id));
        }
        let actual = state
            .stores
            .aggregates
            .get(publication.id)
            .ok_or(AggregateWriteError::Missing(publication.id))?;
        if !Arc::ptr_eq(actual, &publication.base) {
            return Err(AggregateWriteError::Changed(publication.id));
        }
        authenticate_receipt(state, owner, &publication.inputs).map_err(map_input_error)?;
        super::publication::validate_live_metadata(&publication.definition, &state.stores)
            .map_err(map_input_error)?;
    }
    if state.stores.aggregates.revision() != batch.plan.observed_revision
        || batch
            .plan
            .index_updates
            .iter()
            .any(|(identity, _)| state.stores.aggregates.source_holder(identity).is_none())
    {
        return Err(AggregateWriteError::ChangedIndex);
    }
    Ok(())
}

impl<'owner> SemanticStoresWrite<'owner> {
    #[expect(
        clippy::result_large_err,
        reason = "A refusal returns the exact unpublished batch so its owner can retry it without allocating."
    )]
    pub(super) fn preflight_aggregates(
        self,
        mut batch: AggregateWriteBatch,
    ) -> Result<AggregateStoragePreflight<'owner>, AggregateWriteRefusal<AggregateWriteBatch>> {
        let result = validate_batch(&self.0, self.1.owner, &batch);
        if let Err(error) = result {
            drop(self);
            return Err(AggregateWriteRefusal {
                input: batch,
                reason: error,
            });
        }
        // Build changed tree paths before companion publication. Installation
        // only swaps roots and returns the displaced payload to its retiree.
        let mut candidate = self.0.stores.aggregates.clone();
        candidate.install_reserved_definitions(
            &mut batch.plan.definitions,
            &batch.plan.index_updates,
            jai_base::next_revision(),
        );
        Ok(AggregateStoragePreflight {
            write: Some(self),
            batch: Some(batch),
            candidate: Some(candidate),
        })
    }
}

impl<'owner> AggregateStoragePreflight<'owner> {
    pub(super) fn install(
        mut self,
    ) -> (
        SemanticStoresWrite<'owner>,
        AggregateStorageRetired,
        Vec<AggregateId>,
    ) {
        let mut write = self.write.take().expect("preflight owns writer");
        let mut batch = self.batch.take().expect("preflight owns batch");
        let candidate = self
            .candidate
            .take()
            .expect("preflight owns prepared roots");
        let revision = candidate.revision();
        let previous = std::mem::replace(&mut write.0.stores.aggregates, candidate);
        for publication in &mut batch.publications {
            *write
                .0
                .aggregate_claims
                .get_mut(&publication.id)
                .expect("preflight authenticated claim slot") = None;
            publication.active = false;
        }
        write.0.revision = revision;
        let ids = std::mem::take(&mut batch.plan.ids);
        (
            write,
            AggregateStorageRetired {
                _batch: batch,
                _previous: previous,
            },
            ids,
        )
    }
}

impl Drop for AggregateStoragePreflight<'_> {
    fn drop(&mut self) {
        if let (Some(write), Some(batch)) = (&mut self.write, &mut self.batch) {
            for publication in &mut batch.publications {
                if let Some(claim) = write.0.aggregate_claims.get_mut(&publication.id)
                    && *claim == Some(publication.claim)
                {
                    *claim = None;
                }
                publication.active = false;
            }
        }
        drop(self.write.take());
        drop(self.batch.take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aggregate_publication_refuses_unreceipted_private_field_inputs() {
        let owner = SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
        let mut builder = owner.snapshot().builder();
        let private_type = builder.types.intern(Type::FixedArray {
            element: scalar,
            length: 17,
        });
        let private_constant = builder.constants.intern(ConstantValue::Integer(23.into()));
        let mut field = crate::test_support::default_field(scalar);
        field.initialization = crate::FieldInitializationSpec::DeclaredDefault(private_constant);
        for (field, expected) in [
            (
                crate::test_support::default_field(private_type),
                AggregateWriteError::ChangedType(private_type),
            ),
            (
                field,
                AggregateWriteError::ChangedConstant(private_constant),
            ),
        ] {
            let mut draft = owner
                .reserve_aggregate(AggregateKey {
                    kind: crate::AggregateKind::Struct,
                    qualified_name: "Private_Field_Input".into(),
                    source_fingerprint: 257,
                })
                .unwrap();
            let id = draft.id();
            let before = owner.current_aggregate(id).unwrap();
            draft
                .definition_mut()
                .publish_test_fields(vec![("field".into(), field, Vec::new())]);
            assert_eq!(
                draft.publish(owner.records().input_receipt()),
                Err(expected)
            );
            assert!(Arc::ptr_eq(&before, &owner.current_aggregate(id).unwrap()));
        }
    }

    #[test]
    fn aggregate_publication_fences_detached_types_in_live_value_graphs() {
        let owner = SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
        let type_type = owner.intern_type(Type::Primitive(crate::PrimitiveType::Type));
        let mut builder = owner.snapshot().builder();
        let private_type = builder.types.intern(Type::FixedArray {
            element: scalar,
            length: 17,
        });
        assert!(private_type.is_private());
        let pointer_type = |pointee| {
            owner.intern_type(Type::Pointer {
                pointee,
                typed: true,
            })
        };
        let field = crate::test_support::default_field;
        let type_default = |target| {
            let mut field = field(type_type);
            let value = owner.intern_constant(ConstantValue::Type(target));
            assert!(!value.is_private());
            field.initialization = crate::FieldInitializationSpec::DeclaredDefault(value);
            field
        };
        let pointer = pointer_type(private_type);
        assert!(!pointer.is_private());
        for (index, (field, refusal)) in [
            (
                field(pointer),
                Some(AggregateWriteError::ChangedType(private_type)),
            ),
            (
                type_default(pointer),
                Some(AggregateWriteError::ChangedType(private_type)),
            ),
            (type_default(pointer_type(scalar)), None),
        ]
        .into_iter()
        .enumerate()
        {
            let mut draft = owner
                .reserve_aggregate(AggregateKey {
                    kind: crate::AggregateKind::Struct,
                    qualified_name: "Pointee_In_Field".into(),
                    source_fingerprint: 258 + index as u64,
                })
                .unwrap();
            let id = draft.id();
            let before = owner.current_aggregate(id).unwrap();
            draft
                .definition_mut()
                .publish_test_fields(vec![("field".into(), field, Vec::new())]);
            assert_eq!(
                draft.publish(owner.records().input_receipt()),
                refusal.clone().map_or(Ok(id), Err)
            );
            assert_eq!(
                Arc::ptr_eq(&before, &owner.current_aggregate(id).unwrap()),
                refusal.is_some()
            );
        }
    }
}

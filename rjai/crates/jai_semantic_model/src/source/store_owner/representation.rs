use super::*;

/// An executable representation issued from selected, published source content.
/// The trusted ABI admission boundary chooses the declaration; projection never
/// resolves a presentation name.
#[derive(Clone, Debug)]
pub struct ExecutionRepresentationGrant {
    kind: ExecutionRecordKind,
    representation: TypeId,
    publication: PublishedSourceMembers,
    selected: SemanticInputReceipt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionRecordKind {
    Primitive(crate::PrimitiveType),
    Layout,
}

impl ExecutionRepresentationGrant {
    pub fn kind(&self) -> ExecutionRecordKind {
        self.kind
    }

    pub fn representation_type(&self) -> TypeId {
        self.representation
    }

    /// Admit this exact representation publication into a checking or execution construction.
    pub fn admit_into(
        &self,
        construction: &SemanticConstruction<'_>,
    ) -> Result<(), ExecutionProjectionError> {
        let mut inputs = self.selected.selected_values_only();
        // Content admission first reads this publication's nominal source.
        // Keep that prerequisite without importing other source reads or
        // historical content pins from the issuing operation.
        inputs.nominal_aggregates.extend(
            self.selected
                .nominal_aggregates
                .iter()
                .filter(|(id, ..)| *id == self.publication.aggregate_id())
                .cloned(),
        );
        construction.admit_selected_values(&inputs)?;
        let records = construction.record_scope()?;
        admit_representation_content(
            construction,
            &records,
            &self.publication,
            self.kind,
            self.representation,
        )
    }

    /// Select the exact issued representation in the consumer's recording scope.
    pub fn select_in(&self, records: &SemanticRecords<'_>) -> Result<(), ExecutionProjectionError> {
        if records.type_record(self.representation).is_none() {
            return Err(SemanticInputError::MissingType(self.representation).into());
        }
        match records.closed_source_content_read(self.publication.aggregate_id())? {
            Some(SourceContentRead::Ready(definition))
                if Arc::ptr_eq(&definition, self.publication.definition()) =>
            {
                Ok(())
            },
            Some(SourceContentRead::Ready(_)) => {
                Err(SemanticInputError::ChangedAggregate(self.publication.aggregate_id()).into())
            },
            _ => Err(pending_record(self.kind, self.representation)),
        }
    }

    /// The exact published source content that issued this grant.
    pub fn publication(&self) -> &PublishedSourceMembers {
        &self.publication
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionProjectionError {
    PendingRepresentation(crate::PrimitiveType),
    PendingLayout(TypeId),
    Input(SemanticInputError),
}

impl From<SemanticInputError> for ExecutionProjectionError {
    fn from(error: SemanticInputError) -> Self {
        Self::Input(error)
    }
}

impl SemanticConstructionImage {
    pub fn issue_published_execution_representation(
        &self,
        owner: &SemanticStoreOwner,
        kind: ExecutionRecordKind,
        representation: TypeId,
        publication: &PublishedSourceMembers,
    ) -> Result<ExecutionRepresentationGrant, ExecutionProjectionError> {
        if owner.owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner.into());
        }
        let mut selected = self.representation_prerequisites(representation, publication)?;
        // Issuance already has the producer's terminal publication. Do not
        // reselect the physical record from its pre-completion checking image.
        selected.source_members.insert(
            SourceReadKey::Content(publication.aggregate_id()),
            publication.committed_read(self.owner)?,
        );
        Ok(ExecutionRepresentationGrant {
            kind,
            representation,
            publication: publication.clone(),
            selected,
        })
    }

    pub fn issue_execution_representation(
        &self,
        kind: ExecutionRecordKind,
        representation: TypeId,
        selected: &SemanticInputReceipt,
    ) -> Result<ExecutionRepresentationGrant, ExecutionProjectionError> {
        self.authenticates(selected)?;
        let record = self
            .image_records()
            .type_record(representation)
            .ok_or(SemanticInputError::MissingType(representation))?;
        let Type::Aggregate { definition, .. } = record.as_ref() else {
            return Err(SemanticInputError::ChangedType(representation).into());
        };
        let Some(SourceRead::Content(content)) = selected
            .source_members
            .get(&SourceReadKey::Content(*definition))
        else {
            return Err(pending_record(kind, representation));
        };
        if !content.is_committed() {
            return Err(pending_record(kind, representation));
        }
        // Content admission first needs the representation's nominal source.
        // Retain that exact read from this issued image, independently of the
        // issuing operation's other selections.
        let prerequisites =
            self.representation_prerequisites(representation, content.publication())?;
        let mut selected = selected.clone();
        selected.merge_selected(&prerequisites)?;
        Ok(ExecutionRepresentationGrant {
            kind,
            representation,
            publication: content.publication().clone(),
            selected,
        })
    }

    fn representation_prerequisites(
        &self,
        representation: TypeId,
        publication: &PublishedSourceMembers,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        let records = self.image_records();
        let mut selected = records.selected_values([representation], [])?;
        let id = publication.aggregate_id();
        if !matches!(records.type_record(representation).as_deref(), Some(Type::Aggregate { definition, .. }) if *definition == id)
        {
            return Err(SemanticInputError::ChangedType(representation));
        }
        let (key, source) = records
            .aggregate_identity(id)
            .ok_or(SemanticInputError::MissingAggregate(id))?;
        if key != publication.definition().key || source != publication.definition().source {
            return Err(SemanticInputError::ChangedAggregateIdentity(id));
        }
        selected.nominal_aggregates.push((id, key, source));
        Ok(selected)
    }

    /// Executable Any requires the nominal representation chosen by
    /// Preload admission, including its published source content.
    pub fn project_execution_data(
        &self,
        owner: &SemanticStoreOwner,
        selected: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        representations: &[ExecutionRepresentationGrant],
    ) -> Result<SemanticDataProjection, ExecutionProjectionError> {
        self.project_imported_executable_data(
            owner,
            selected,
            types,
            constants,
            representations,
            None,
            None,
        )
    }

    /// Project a provider's executable using body records indexed for this one
    /// transfer. The receiver still owns and authenticates its own selection.
    pub fn project_imported_executable_data(
        &self,
        owner: &SemanticStoreOwner,
        selected: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        representations: &[ExecutionRepresentationGrant],
        bodies: Option<&SemanticImageRecords<'_>>,
        emitted_layouts: Option<&(
            std::collections::BTreeSet<TypeId>,
            std::collections::BTreeSet<TypeId>,
        )>,
    ) -> Result<SemanticDataProjection, ExecutionProjectionError> {
        self.authenticates(selected)?;
        let construction = self.fork_for_construction(owner)?;
        // The fork retains the frozen reads and helper backing. Only incoming
        // grants are fresh demands; replaying the checked receipt here would
        // select its historical dependencies as current a second time.
        let mut types = types.into_iter().collect::<Vec<_>>();
        let mut emitted_layouts = emitted_layouts.cloned();
        for grant in representations {
            if grant.kind == ExecutionRecordKind::Layout {
                types.push(grant.representation);
            }
            // Both an explicitly requested schema and a discovered primitive
            // representation are physical layout demands, not nominal values.
            if let Some((inline, _)) = &mut emitted_layouts {
                inline.insert(grant.representation);
            }
            grant.admit_into(&construction)?;
        }
        // Admission installs facets, but the fork's retained read scope still
        // owns the historical pins. Select each exact grant in that scope so
        // freezing records its authenticated Content transition.
        let records = construction.selected_record_scope()?;
        for grant in representations {
            grant.select_in(&records)?;
        }
        let closure_inputs = records.input_receipt();
        let image = construction.freeze_selected(&closure_inputs)?;
        let mut roots = selected.clone();
        // The closure receipt strips pins covered by an exact Content read.
        // Do not recreate them from a fallback checking view of that aggregate.
        // Content itself adds the physical projection root.
        roots.aggregates.retain(|(id, original)| {
            !closure_inputs
                .source_members
                .get(&SourceReadKey::Content(*id))
                .is_some_and(|content| content.supersedes_aggregate(*id, original))
        });
        // Publication admission can advance a selected source record. Project
        // its admitted output instead of replaying the historical input.
        for (id, record) in &mut roots.aggregates {
            *record = image
                .image_records()
                .aggregate_record(*id)
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
        }
        roots.source_members = closure_inputs.source_members;
        let mut projection = image.project_data_with_representation_edges(
            owner,
            &roots,
            types,
            constants,
            bodies,
            emitted_layouts,
            false,
            &|primitive| {
                representations
                    .iter()
                    .find(|grant| grant.kind == ExecutionRecordKind::Primitive(primitive))
                    .map(|grant| Some(grant.representation))
                    .ok_or(ExecutionProjectionError::PendingRepresentation(primitive))
            },
        )?;
        for grant in representations {
            if projection
                .records()
                .type_record(grant.representation)
                .is_some()
            {
                projection.bind_issued_representation(grant)?;
            }
        }
        Ok(projection)
    }
}

fn admit_representation_content(
    construction: &SemanticConstruction<'_>,
    records: &SemanticRecords<'_>,
    publication: &PublishedSourceMembers,
    kind: ExecutionRecordKind,
    representation: TypeId,
) -> Result<(), ExecutionProjectionError> {
    loop {
        match records.closed_source_content_read(publication.aggregate_id())? {
            Some(SourceContentRead::NamespacePending(pending)) => {
                construction
                    .prepare_source_namespace(records, &pending, publication.namespace())?
                    .commit();
            },
            Some(SourceContentRead::Pending(pending)) => {
                construction
                    .prepare_source_content(records, &pending, publication)?
                    .commit();
            },
            Some(SourceContentRead::Ready(definition)) => {
                if !Arc::ptr_eq(&definition, publication.definition()) {
                    return Err(
                        SemanticInputError::ChangedAggregate(publication.aggregate_id()).into(),
                    );
                }
                return Ok(());
            },
            None => return Err(pending_record(kind, representation)),
        }
    }
}

fn pending_record(kind: ExecutionRecordKind, representation: TypeId) -> ExecutionProjectionError {
    match kind {
        ExecutionRecordKind::Primitive(primitive) => {
            ExecutionProjectionError::PendingRepresentation(primitive)
        },
        ExecutionRecordKind::Layout => ExecutionProjectionError::PendingLayout(representation),
    }
}

#[cfg(test)]
mod tests;
